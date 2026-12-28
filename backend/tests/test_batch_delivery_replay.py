"""PostgreSQL receipts when managed deliveries recur at new Kafka positions."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import pytest
from sqlalchemy import event, select
from sqlalchemy.engine.interfaces import ExecuteStyle
from test_durable_processing import (
    COLLECTED_AT,
    RECEIVED_AT,
    _CaptureReady,
    _context,
    _coordinates,
    _payload,
    _service,
    clean_processing_data,
    processing_database,
    processing_database_url,
)

from app.models import (
    AgentDelivery,
    AvailabilityMarker,
    ParsedLog,
    ProcessedKafkaRecord,
    ProcessingError,
)
from app.repositories.protocols.processing import AgentDeliveryIdentity
from app.repositories.sqlalchemy.processing import SqlAlchemyProcessingRepository
from app.services.implementations.processing import ProcessingStorageError
from app.services.protocols.processing import ProcessingInput

__all__ = ["clean_processing_data", "processing_database", "processing_database_url"]


@pytest.mark.parametrize("mixed", [False, True])
def test_batch_looks_up_positions_and_delivery_ids_once(
    processing_database, clean_processing_data, mixed,
):
    connection, source, _ = _context(processing_database)
    agent = uuid4()
    errors = set(range(1, 64, 2)) if mixed else set()
    batch = tuple(ProcessingInput(
        _coordinates(connection, 0, offset),
        b"\xff" if offset in errors else _payload(f"ok {offset}"), RECEIVED_AT,
        delivery=AgentDeliveryIdentity(agent, source, uuid4()),
    ) for offset in range(64))
    expected_writes = [("logs.processed_kafka_records", 64), ("logs.agent_deliveries", 64)]
    if errors:
        expected_writes.append(("logs.processing_errors", len(errors)))
    count = len(batch) - len(errors)
    expected_writes.extend([("logs.parsed_logs", count), ("logs.availability_markers", count)])

    class CountingCapture(_CaptureReady):
        checks = 0

        def status(self):
            self.checks += 1
            return super().status()

    with processing_database.session_factory() as session:
        lookups = []
        inserts = []
        prefetches = []

        @event.listens_for(session, "do_orm_execute")
        def count_lookups(state):
            if state.is_select and state.bind_mapper is not None:
                model = state.bind_mapper.class_
                if model in (ProcessedKafkaRecord, AgentDelivery):
                    lookups.append(model)

        def count_inserts(connection, cursor, statement, parameters, context, executemany):
            if statement.lstrip().upper().startswith("SELECT") and "deduplication_key = ANY" in statement:
                assert not inserts
                prefetches.append(context.compiled_parameters[0])
            if statement.lstrip().upper().startswith("INSERT "):
                # One DBAPI executemany callback can hide N single-row writes.
                # Require the actual multi-VALUES path for every table.
                inserts.append((statement.split()[2], len(context.compiled_parameters),
                                context.execute_style))

        guard = CountingCapture()
        service = _service(session, capture_guard=guard)
        for replay in (False, True):
            lookups.clear()
            inserts.clear()
            prefetches.clear()
            event.listen(session.connection(), "before_cursor_execute", count_inserts)
            results = service.process_batch(source, batch)
            assert [r.outcome for r in results] == [
                "already_processed" if replay else "stored_failed" if index in errors
                else "stored_complete" for index in range(len(batch))
            ]
            assert lookups == [ProcessedKafkaRecord, AgentDelivery]
            assert guard.checks == count
            assert len(prefetches) == (0 if replay else 1)
            if not replay:
                warmed = prefetches[0]
            assert inserts == ([] if replay else [
                (table, size, ExecuteStyle.INSERTMANYVALUES) for table, size in expected_writes
            ])
        rows = {r.kafka_offset: r.id for r in session.scalars(select(ProcessedKafkaRecord))}
        assert set(rows) == set(range(64))
        assert warmed["deliveries"] == [rows[i] for i in range(64)]
        assert warmed["events"] == [rows[i] for i in range(64) if i not in errors]
        assert {r.delivery_id: r.processed_record_id for r in session.scalars(select(AgentDelivery))} == {
            item.delivery.delivery_id: rows[index] for index, item in enumerate(batch)
        }
        events = session.scalars(select(ParsedLog)).all()
        assert sorted(warmed["keys"]) == sorted(e.deduplication_key for e in events)
        assert {e.processed_record_id: e.raw for e in events} == {
            record: f"ok {offset}" for offset, record in rows.items() if offset not in errors
        }
        assert all(isinstance(e.ecs_data, dict) and isinstance(e.normalization_diagnostics, list)
                   and e.fluent_bit_collected_at == COLLECTED_AT and e.created_at for e in events)
        assert set(session.scalars(select(AvailabilityMarker.event_id).where(
            AvailabilityMarker.source_identity == source))) == {e.id for e in events}
        assert {r.processed_record_id: (r.raw_payload, r.fluent_bit_collected_at, r.diagnostics)
                for r in session.scalars(select(ProcessingError))} == {
            rows[offset]: (b"\xff", None, [{"code": "invalid_utf8"}]) for offset in errors
        }


def test_history_pairs_agent_source_and_delivery(processing_database, clean_processing_data):
    a, b, shared, other = (uuid4() for _ in range(4))
    first, source, _ = _context(processing_database)
    second, another, _ = _context(processing_database)
    with processing_database.session_factory() as session:
        service = _service(session)
        for connection, origin, agent, log in (
            (first, source, a, "ok one"), (second, another, b, "bad"),
        ):
            service.process_batch(origin, (ProcessingInput(
                _coordinates(connection), _payload(log), RECEIVED_AT,
                delivery=AgentDeliveryIdentity(agent, origin, shared),
            ),))
        repo = SqlAlchemyProcessingRepository(session)
        present = {(a, source, shared), (b, another, shared)}
        missing = {(b, source, shared), (a, another, shared), (a, source, other)}
        history = repo.find_batch_history(_coordinates(first), 1, present | missing)
        expected = {key: repo.find_delivery(AgentDeliveryIdentity(*key)) for key in present}
        assert {row[1] for row in expected.values()} == {"complete", "failed"}
        assert history.deliveries == expected | dict.fromkeys(missing)
        assert repo.find_batch_history(_coordinates(first), 1, missing).deliveries == dict.fromkeys(missing)


def test_fresh_batches_race_for_both_position_and_delivery(processing_database, clean_processing_data):
    connection, source, _ = _context(processing_database)
    agent = uuid4()
    a, shared, left, right, b = (
        AgentDeliveryIdentity(agent, source, uuid4(), r"C:\synthetic.log", offset)
        for offset in range(5)
    )
    barrier = Barrier(2)

    class ConcurrentWrites(SqlAlchemyProcessingRepository):
        def store_new_results(self, items):
            barrier.wait(timeout=10)  # Both history lookups saw no prior claims.
            return super().store_new_results(items)

    def item(offset, delivery, log="ok same"):
        return ProcessingInput(_coordinates(connection, 0, offset), _payload(log),
                               RECEIVED_AT, delivery=delivery)

    batches = (
        (item(0, a), item(1, shared), item(2, left)),
        (item(2, right), item(3, shared, "bad"), item(4, b)),
    )

    def process(batch):
        with processing_database.session_factory() as session:
            return _service(session, repository=ConcurrentWrites(session)).process_batch(source, batch)

    with ThreadPoolExecutor(max_workers=2) as executor:
        first, second = executor.map(process, batches)
    won_left = first[2].outcome == "stored_complete"
    assert [r.outcome for r in first + second] == ([
        "stored_complete", "stored_complete", "stored_complete",
        "already_processed", "already_processed", "stored_complete",
    ] if won_left else [
        "stored_complete", "already_processed", "already_processed",
        "stored_complete", "stored_failed", "stored_complete",
    ])
    with processing_database.session_factory() as session:
        rows = session.scalars(select(ProcessedKafkaRecord).order_by(
            ProcessedKafkaRecord.kafka_offset)).all()
        assert [row.kafka_offset for row in rows] == list(range(5))
        winner, duplicate = (rows[1], rows[3]) if won_left else (rows[3], rows[1])
        assert duplicate.duplicate_of_id == winner.id
        assert winner.result_status == duplicate.result_status == ("complete" if won_left else "failed")
        # A losing position consumes no ID, a losing delivery retains a receipt.
        assert {r.delivery_id: (r.processed_record_id, r.origin_offset)
                for r in session.scalars(select(AgentDelivery))} == {
            entry.delivery_id: (row.id, entry.origin_offset)
            for entry, row in ((a, rows[0]), (shared, winner),
                               (left if won_left else right, rows[2]), (b, rows[4]))
        }
        events = session.scalars(select(ParsedLog)).all()
        assert {e.processed_record_id for e in events} == {
            row.id for row in rows if row.duplicate_of_id is None and row.result_status == "complete"
        }
        assert session.scalars(select(ProcessingError.processed_record_id)).all() == (
            [] if won_left else [winner.id]
        )
        assert set(session.scalars(select(AvailabilityMarker.event_id).where(
            AvailabilityMarker.source_identity == source))) == {e.id for e in events}


def test_marker_write_failure_rolls_back_fresh_batch_before_retry(
    processing_database, clean_processing_data, caplog,
):
    connection, source, _ = _context(processing_database)
    agent = uuid4()
    batch = tuple(ProcessingInput(
        _coordinates(connection, 0, offset), _payload(log), RECEIVED_AT,
        delivery=AgentDeliveryIdentity(agent, source, uuid4()),
    ) for offset, log in enumerate(("ok one", "bad", "ok two")))
    with processing_database.session_factory() as session:
        interrupted = False

        @event.listens_for(session.connection(), "before_cursor_execute")
        def fail_marker(connection, cursor, statement, parameters, context, executemany):
            nonlocal interrupted
            if "INSERT INTO logs.availability_markers" in statement:
                interrupted = True
                raise RuntimeError("private_batch_parameters")

        service = _service(session)
        with pytest.raises(ProcessingStorageError, match="processing_result_not_committed") as failure:
            service.process_batch(source, batch)
        assert interrupted and failure.value.__suppress_context__ and failure.value.__cause__ is None
        assert "private_batch_parameters" not in caplog.text
        assert not session.in_transaction()
        for model in (ProcessedKafkaRecord, AgentDelivery, ParsedLog, ProcessingError):
            assert not session.scalars(select(model)).all()
        assert not session.scalars(select(AvailabilityMarker).where(
            AvailabilityMarker.source_identity == source)).all()
        assert [result.outcome for result in service.process_batch(source, batch)] == [
            "stored_complete", "stored_failed", "stored_complete",
        ]


def test_history_lookup_failure_rolls_back_before_retry(processing_database, clean_processing_data):
    connection, source, _ = _context(processing_database)

    class FailFirstRead(SqlAlchemyProcessingRepository):
        failed = False

        def find_batch_history(self, first, last_offset, deliveries):
            history = super().find_batch_history(first, last_offset, deliveries)
            if not self.failed:
                self.failed = True
                raise RuntimeError("interrupted history lookup")
            return history

    batch = (ProcessingInput(_coordinates(connection), _payload(), RECEIVED_AT),)
    with processing_database.session_factory() as session:
        service = _service(session, repository=FailFirstRead(session))
        with pytest.raises(ProcessingStorageError, match="processing_batch_history_unavailable"):
            service.process_batch(source, batch)
        assert not session.in_transaction()
        assert service.process_batch(source, batch)[0].outcome == "stored_complete"


def test_batch_delivery_and_coordinate_conflicts_preserve_first_result(
    processing_database, clean_processing_data,
):
    connection, source, _ = _context(processing_database)
    agent = uuid4()
    a, b, failed, fresh = (
        AgentDeliveryIdentity(agent, source, uuid4(), r"C:\synthetic.log", offset)
        for offset in (0, 8, 16, 24)
    )

    def item(offset, delivery, log="ok same"):
        return ProcessingInput(_coordinates(connection, 0, offset), _payload(log),
                               RECEIVED_AT, delivery=delivery)

    with processing_database.session_factory() as session:
        results = _service(session).process_batch(source, (
            item(0, a), item(1, a), item(2, b), item(3, failed, "bad"),
        ))
        assert [r.outcome for r in results] == [
            "stored_complete", "already_processed", "stored_complete", "stored_failed",
        ]
    with processing_database.session_factory() as session:
        # A previously occupied Kafka position must not consume a fresh ID.
        # For known IDs even a conflicting payload keeps the original outcome.
        results = _service(session).process_batch(source, (
            item(3, fresh), item(4, fresh, "ok fresh"), item(5, a, "bad"), item(6, failed),
        ))
        assert [r.outcome for r in results] == [
            "already_processed", "stored_complete", "already_processed", "already_processed",
        ]
    with processing_database.session_factory() as session:
        rows = session.scalars(select(ProcessedKafkaRecord).order_by(
            ProcessedKafkaRecord.kafka_offset)).all()
        assert [row.kafka_offset for row in rows] == list(range(7))
        assert [row.duplicate_of_id for row in rows] == [
            None, rows[0].id, None, None, None, rows[0].id, rows[3].id,
        ]
        assert [row.result_status for row in rows] == [
            "complete", "complete", "complete", "failed", "complete", "complete", "failed",
        ]
        assert {r.delivery_id: (r.processed_record_id, r.origin_offset, r.result_status)
                for r in session.scalars(select(AgentDelivery))} == {
            entry.delivery_id: (rows[i].id, entry.origin_offset, rows[i].result_status)
            for entry, i in ((a, 0), (b, 2), (failed, 3), (fresh, 4))
        }
        assert session.execute(select(ParsedLog.processed_record_id, ParsedLog.raw)
                               .order_by(ParsedLog.kafka_offset)).all() == [
            (rows[0].id, "ok same"), (rows[2].id, "ok same"), (rows[4].id, "ok fresh"),
        ]
        assert session.scalars(select(ProcessingError.processed_record_id)).all() == [rows[3].id]


def test_concurrent_batches_claim_one_delivery_across_partitions(
    processing_database, clean_processing_data,
):
    connection, source, _ = _context(processing_database)
    delivery = AgentDeliveryIdentity(uuid4(), source, uuid4())
    barrier = Barrier(2)

    class ConcurrentCapture(_CaptureReady):
        arrived = False

        def status(self):
            # Both sessions saw a previously unknown ID before either can write.
            if not self.arrived:
                self.arrived = True
                barrier.wait(timeout=10)
            return super().status()

    def process(partition):
        batch = tuple(ProcessingInput(
            _coordinates(connection, partition, offset), _payload(), RECEIVED_AT, delivery=delivery,
        ) for offset in (0, 1))
        with processing_database.session_factory() as session:
            return _service(session, capture_guard=ConcurrentCapture()).process_batch(source, batch)

    with ThreadPoolExecutor(max_workers=2) as executor:
        batches = list(executor.map(process, (0, 1)))
    assert sorted(result.outcome for batch in batches for result in batch) == [
        "already_processed", "already_processed", "already_processed", "stored_complete",
    ]
    with processing_database.session_factory() as session:
        event = session.scalars(select(ParsedLog)).one()
        receipt = session.scalars(select(AgentDelivery)).one()
        assert receipt.delivery_id == delivery.delivery_id
        assert receipt.processed_record_id == event.processed_record_id
        assert event.kafka_offset == 0
        assert batches[event.kafka_partition][0].processed_record_id == event.processed_record_id
        assert session.scalars(select(AvailabilityMarker.event_id).where(
            AvailabilityMarker.source_identity == source)).all() == [event.id]
        assert {(r.kafka_partition, r.kafka_offset): (r.duplicate_of_id, r.result_status)
                for r in session.scalars(select(ProcessedKafkaRecord))} == {
            (partition, offset): (
                None if (partition, offset) == (event.kafka_partition, 0)
                else event.processed_record_id, "complete",
            )
            for partition in (0, 1) for offset in (0, 1)
        }
