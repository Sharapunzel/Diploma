from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic, sleep
from uuid import UUID, uuid4

import pytest
from sqlalchemy import func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError, IntegrityError
from topic_history_plans import history_plan, plan_summary

from app.db import Database
from app.ecs import PackagedEcsCatalog
from app.kafka import (
    MAX_INGEST_RECORD_BYTES,
    ConfluentKafkaConsumer,
    KafkaAssignment,
    KafkaConnectionConfig,
    KafkaConsumerError,
    KafkaMessage,
    KafkaMetadata,
    KafkaPartition,
    KafkaRevocation,
    KafkaTopic,
)
from app.models import (
    KafkaConnection,
    KafkaOperationalEvent,
    Normalizer,
    ParsedLog,
    ProcessedKafkaRecord,
    ProcessingError,
    Source,
)
from app.normalization.engine import NormalizationEngine
from app.repositories.sqlalchemy import SqlAlchemyUnitOfWork
from app.repositories.sqlalchemy.administration import SqlAlchemyNormalizerRepository
from app.repositories.sqlalchemy.connections import (
    SqlAlchemyKafkaConnectionRepository,
    SqlAlchemySourceRepository,
)
from app.repositories.sqlalchemy.consumers import SqlAlchemyConsumerStateRepository
from app.schemas.connections import SourcePatch
from app.services.implementations.connections import SourceServiceImpl
from app.services.implementations.consumers import KafkaSourceSupervisor, _SourceWorker
from app.services.implementations.processing import (
    DurableProcessingServiceImpl,
    ProcessingStorageError,
)
from app.services.implementations.wal_guard import CaptureGuard, CaptureStatus

BACKEND_DIR = Path(__file__).resolve().parents[1]
RECEIVED_AT = datetime(2026, 3, 2, 12, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def stage1_consumer_capture_dependency(monkeypatch):
    """These consumer tests isolate Kafka behavior; WAL capture has its own gate."""
    monkeypatch.setattr(CaptureGuard, "status", lambda self: CaptureStatus(
        True, "ready", 0, 1024 * 1024 * 1024, "0/0", datetime.now(UTC),
    ))


def _run_alembic(url: str, *args: str) -> None:
    environment = {**os.environ, "DATABASE_URL": url}
    environment.pop("DATABASE_URL_FILE", None)
    subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=BACKEND_DIR,
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )


@pytest.fixture(scope="session")
def consumer_database_url() -> str:
    raw_url = os.getenv("TEST_DATABASE_URL")
    if not raw_url:
        pytest.fail("TEST_DATABASE_URL must point to a separate PostgreSQL test database")
    parsed = make_url(raw_url)
    if parsed.get_backend_name() != "postgresql" or parsed.database == "diploma_db":
        pytest.fail("Kafka consumer tests require a separate PostgreSQL database")
    return parsed.set(drivername="postgresql+psycopg").render_as_string(
        hide_password=False
    )


@pytest.fixture(scope="session")
def consumer_database(consumer_database_url):
    _run_alembic(consumer_database_url, "upgrade", "head")
    database = Database(consumer_database_url)
    yield database
    database.dispose()


def _clear(database: Database) -> None:
    with database.engine.begin() as connection:
        connection.execute(text("DELETE FROM logs.kafka_operational_events"))
        connection.execute(text("DELETE FROM logs.processing_errors"))
        connection.execute(text("DELETE FROM logs.parsed_logs"))
        connection.execute(text("DELETE FROM logs.processed_kafka_records"))
        connection.execute(text("DELETE FROM app.sources"))
        connection.execute(text("DELETE FROM app.kafka_connections"))
        connection.execute(text("DELETE FROM app.normalizers"))


@pytest.fixture
def clean_consumer_data(consumer_database):
    _clear(consumer_database)
    yield
    _clear(consumer_database)


def _rule() -> dict:
    return {
        "format_version": 1,
        "variants": [{
            "key": "plain",
            "priority": 1,
            "when": {"kind": "prefix", "value": "ok"},
            "blocks": [
                {
                    "key": "message",
                    "kind": "map_ecs",
                    "target": "message",
                    "source": {"ref": "log"},
                    "required": True,
                },
                {
                    "key": "event_time",
                    "kind": "map_ecs",
                    "target": "@timestamp",
                    "source": {"literal": "2026-03-02T11:59:00Z"},
                    "required": True,
                },
            ],
        }],
    }


def _source(database: Database, *, enabled: bool = True, topic: str = "events"):
    with database.session_factory() as session:
        connection = KafkaConnection(
            name=f"consumer-connection-{uuid4()}",
            bootstrap_servers=[f"broker-{uuid4()}:9092"],
        )
        normalizer = Normalizer(name=f"consumer-normalizer-{uuid4()}", rule=_rule())
        session.add_all([connection, normalizer])
        session.flush()
        source = Source(
            name=f"consumer-source-{uuid4()}",
            connection_id=connection.id,
            normalizer_id=normalizer.id,
            topic_name=topic,
            kafka_topic_identity="topic-id" if topic == "events" else "topic-disabled",
            is_enabled=enabled,
        )
        session.add(source)
        session.commit()
        return connection.id, source.id


class FakeMetadataClient:
    def metadata(self, config: KafkaConnectionConfig, timeout: float) -> KafkaMetadata:
        return KafkaMetadata(
            broker_count=1,
            topics=(KafkaTopic("events", 1, "topic-id"), KafkaTopic("disabled", 1, "topic-disabled")),
            latency_ms=1,
            cluster_identity=config.bootstrap_servers[0],
        )


class FixedMetadataClient:
    def __init__(self, identity: str | None) -> None:
        self.identity = identity

    def metadata(self, config: KafkaConnectionConfig, timeout: float) -> KafkaMetadata:
        return KafkaMetadata(
            broker_count=1,
            topics=(KafkaTopic("events", 1, self.identity),),
            latency_ms=1,
            cluster_identity=config.bootstrap_servers[0],
        )


class FakeConsumer:
    def __init__(
        self,
        events,
        *,
        committed=None,
        low=0,
        high=100,
        failed_commits=0,
        resume_events=(),
    ):
        self.events = list(events)
        self.committed_offsets = committed or {}
        self.low = low
        self.high = high
        self.failed_commits = failed_commits
        self.resume_events = list(resume_events)
        self.assigned: list[tuple[KafkaPartition, ...]] = []
        self.unassigned = 0
        self.commits: list[tuple[KafkaPartition, ...]] = []
        self.paused: list[tuple[KafkaPartition, ...]] = []
        self.resumed: list[tuple[KafkaPartition, ...]] = []
        self.seeks: list[KafkaPartition] = []
        self.closed = False
        self.subscribed = None
        self.lock = threading.Lock()

    def subscribe(self, topic: str) -> None:
        self.subscribed = topic

    def poll(self, timeout: float):
        with self.lock:
            if self.events:
                return self.events.pop(0)
        sleep(min(timeout, 0.01))
        return None

    def assign(self, partitions: tuple[KafkaPartition, ...]) -> None:
        self.assigned.append(partitions)

    def unassign(self) -> None:
        self.unassigned += 1

    def seek(self, partition: KafkaPartition) -> None:
        self.seeks.append(partition)

    def pause(self, partitions: tuple[KafkaPartition, ...]) -> None:
        self.paused.append(partitions)

    def resume(self, partitions: tuple[KafkaPartition, ...]) -> None:
        self.resumed.append(partitions)
        with self.lock:
            self.events.extend(self.resume_events)
            self.resume_events.clear()

    def committed(self, partitions: tuple[KafkaPartition, ...], timeout: float):
        return tuple(self.committed_offsets.get(item.partition) for item in partitions)

    def watermarks(self, topic: str, partition: int, timeout: float):
        return self.low, self.high

    def commit(self, offsets: tuple[KafkaPartition, ...], timeout: float) -> None:
        self.commits.append(offsets)
        if self.failed_commits:
            self.failed_commits -= 1
            from app.kafka import KafkaConsumerError

            raise KafkaConsumerError("unavailable")
        for item in offsets:
            self.committed_offsets[item.partition] = item.offset

    def close(self) -> None:
        self.closed = True


class FakeConsumerFactory:
    def __init__(self, consumer: FakeConsumer) -> None:
        self.consumer = consumer
        self.groups: list[str] = []

    def create(self, config: KafkaConnectionConfig, group_id: str) -> FakeConsumer:
        self.groups.append(group_id)
        return self.consumer


def _wait(predicate, timeout: float = 3) -> None:
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return
        sleep(0.02)
    raise AssertionError("condition was not reached")


def _supervisor(
    database: Database,
    consumer: FakeConsumer,
    metadata_client=None,
) -> KafkaSourceSupervisor:
    return KafkaSourceSupervisor(
        database.session_factory,
        NormalizationEngine(PackagedEcsCatalog.load()),
        metadata_client or FakeMetadataClient(),
        FakeConsumerFactory(consumer),
        metadata_timeout=1,
        poll_timeout=0.02,
        retry_delay=0.02,
        sync_interval=0.02,
    )


def test_consumer_commits_only_after_durable_outcomes_and_keeps_stream_moving(
    consumer_database, clean_consumer_data
):
    connection_id, source_id = _source(consumer_database)
    _source(consumer_database, enabled=False, topic="disabled")
    consumer = FakeConsumer([
        KafkaAssignment("events", (0,)),
        KafkaMessage("events", 0, 0, b'{"timestamp":"2026-03-02T11:59:00Z","log":"ok"}', RECEIVED_AT),
        KafkaMessage("events", 0, 1, b"\xff", RECEIVED_AT),
        KafkaMessage("events", 0, 2, None, RECEIVED_AT),
        KafkaMessage("events", 0, 3, b"", RECEIVED_AT),
    ])
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    try:
        _wait(lambda: len(consumer.commits) == 4)
    finally:
        supervisor.stop()
    assert consumer.subscribed == "events"
    assert consumer.assigned == [(KafkaPartition("events", 0, 0),)]
    assert [offsets[0].offset for offsets in consumer.commits] == [1, 2, 3, 4]
    with consumer_database.session_factory() as session:
        assert session.scalar(select(ParsedLog).where(ParsedLog.source_id == source_id)) is not None
        errors = list(session.scalars(select(ProcessingError).order_by(ProcessingError.kafka_offset)))
        assert [error.kafka_offset for error in errors] == [1, 2, 3]
        assert errors[1].diagnostics == [{"code": "null_payload"}]
        assert errors[1].raw_payload == b""
        assert session.scalar(
            select(ProcessedKafkaRecord).where(
                ProcessedKafkaRecord.connection_identity == connection_id,
                ProcessedKafkaRecord.kafka_offset == 3,
            )
        ) is not None


def test_commit_retry_uses_durable_already_processed_without_duplicate_rows(
    consumer_database, clean_consumer_data
):
    _, source_id = _source(consumer_database)
    message = KafkaMessage(
        "events",
        0,
        0,
        b'{"timestamp":"2026-03-02T11:59:00Z","log":"ok"}',
        RECEIVED_AT,
    )
    consumer = FakeConsumer([
        KafkaAssignment("events", (0,)),
        message,
    ], failed_commits=1, resume_events=[message])
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    try:
        _wait(lambda: len(consumer.commits) >= 2)
    finally:
        supervisor.stop()
    with consumer_database.session_factory() as session:
        assert len(list(session.scalars(select(ProcessedKafkaRecord)))) == 1
        assert len(list(session.scalars(select(ParsedLog).where(ParsedLog.source_id == source_id)))) == 1
    assert consumer.paused and consumer.resumed
    assert [offsets[0].offset for offsets in consumer.commits] == [1, 1]


def test_topic_recreated_during_processing_prevents_first_commit(
    consumer_database, clean_consumer_data, monkeypatch
):
    from app.services.implementations.processing import DurableProcessingServiceImpl

    _, source_id = _source(consumer_database)
    metadata = FixedMetadataClient("topic-id")
    original = DurableProcessingServiceImpl.process

    def switch_after_durable_write(self, *args, **kwargs):
        result = original(self, *args, **kwargs)
        metadata.identity = "replacement-topic-id"
        return result

    monkeypatch.setattr(DurableProcessingServiceImpl, "process", switch_after_durable_write)
    consumer = FakeConsumer([
        KafkaAssignment("events", (0,)),
        KafkaMessage(
            "events", 0, 0,
            b'{"timestamp":"2026-03-02T11:59:00Z","log":"ok"}', RECEIVED_AT,
        ),
    ])
    supervisor = _supervisor(consumer_database, consumer, metadata)
    supervisor.start()
    try:
        _wait(lambda: consumer.closed)
    finally:
        assert supervisor.stop()
    assert consumer.commits == []
    with consumer_database.session_factory() as session:
        assert session.get(Source, source_id).is_archived
        assert session.scalar(select(func.count()).select_from(ProcessedKafkaRecord)) == 1
        assert session.scalar(select(func.count()).select_from(KafkaOperationalEvent)) == 1


def test_topic_recreated_before_failed_commit_retry_prevents_second_commit(
    consumer_database, clean_consumer_data
):
    _, source_id = _source(consumer_database)
    metadata = FixedMetadataClient("topic-id")

    class SwitchingConsumer(FakeConsumer):
        def commit(self, offsets, timeout):
            try:
                super().commit(offsets, timeout)
            finally:
                metadata.identity = "replacement-topic-id"

    consumer = SwitchingConsumer([
        KafkaAssignment("events", (0,)),
        KafkaMessage(
            "events", 0, 0,
            b'{"timestamp":"2026-03-02T11:59:00Z","log":"ok"}', RECEIVED_AT,
        ),
    ], failed_commits=1)
    supervisor = _supervisor(consumer_database, consumer, metadata)
    supervisor.start()
    try:
        _wait(lambda: consumer.closed)
    finally:
        assert supervisor.stop()
    assert [item[0].offset for item in consumer.commits] == [1]
    assert consumer.committed_offsets.get(0) is None
    with consumer_database.session_factory() as session:
        assert session.get(Source, source_id).is_archived
        assert session.scalar(select(func.count()).select_from(ProcessedKafkaRecord)) == 1
        assert session.scalar(select(func.count()).select_from(KafkaOperationalEvent)) == 1


def test_metadata_outage_after_durable_write_delays_commit_without_duplicate(
    consumer_database, clean_consumer_data, monkeypatch
):
    from app.kafka import KafkaMetadataError
    from app.services.implementations.processing import DurableProcessingServiceImpl

    _, source_id = _source(consumer_database)

    class FlakyMetadata(FixedMetadataClient):
        fail_next = False
        failed = False

        def metadata(self, config, timeout):
            if self.fail_next:
                self.fail_next = False
                self.failed = True
                raise KafkaMetadataError("unavailable")
            return super().metadata(config, timeout)

    metadata = FlakyMetadata("topic-id")
    original = DurableProcessingServiceImpl.process

    def fail_metadata_after_write(self, *args, **kwargs):
        result = original(self, *args, **kwargs)
        metadata.fail_next = True
        return result

    monkeypatch.setattr(DurableProcessingServiceImpl, "process", fail_metadata_after_write)
    consumer = FakeConsumer([
        KafkaAssignment("events", (0,)),
        KafkaMessage(
            "events", 0, 0,
            b'{"timestamp":"2026-03-02T11:59:00Z","log":"ok"}', RECEIVED_AT,
        ),
    ])
    supervisor = _supervisor(consumer_database, consumer, metadata)
    supervisor.start()
    try:
        _wait(lambda: consumer.commits == [(KafkaPartition("events", 0, 1),)])
    finally:
        assert supervisor.stop()
    assert metadata.failed and consumer.paused and consumer.resumed
    with consumer_database.session_factory() as session:
        assert session.get(Source, source_id).is_enabled
        assert session.scalar(select(func.count()).select_from(ProcessedKafkaRecord)) == 1


def test_consumer_never_skips_unknown_position_with_history(
    consumer_database, clean_consumer_data
):
    connection_id, source_id = _source(consumer_database)
    with consumer_database.session_factory() as session:
        session.add(ProcessedKafkaRecord(
            connection_identity=connection_id,
            connection_id=connection_id,
            source_id=source_id,
            normalizer_id=None,
            kafka_topic="events",
            kafka_topic_identity="topic-id",
            kafka_partition=0,
            kafka_offset=0,
            result_status="failed",
            backend_received_at=RECEIVED_AT,
            backend_processed_at=RECEIVED_AT + timedelta(seconds=1),
        ))
        session.commit()
    consumer = FakeConsumer([KafkaAssignment("events", (0,))], committed={0: None})
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    try:
        _wait(lambda: consumer.closed)
    finally:
        supervisor.stop()
    assert consumer.assigned == []
    assert consumer.commits == []


def test_retention_gap_is_durable_before_assignment_and_other_partition_continues(
    consumer_database, clean_consumer_data
):
    connection_id, source_id = _source(consumer_database)
    payload = b'{"timestamp":"2026-03-02T11:59:00Z","log":"ok"}'

    class CheckedConsumer(FakeConsumer):
        def watermarks(self, topic, partition, timeout):
            return (4 if partition == 0 else 0), 20

        def assign(self, partitions):
            with consumer_database.session_factory() as session:
                gaps = list(session.scalars(select(KafkaOperationalEvent)))
            assert [(gap.offset_start, gap.offset_end) for gap in gaps] == [(2, 4)]
            super().assign(partitions)

    consumer = CheckedConsumer(
        [
            KafkaAssignment("events", (0, 1)),
            KafkaMessage("events", 0, 4, payload, RECEIVED_AT),
            KafkaMessage("events", 1, 0, payload, RECEIVED_AT),
        ],
        committed={0: 2, 1: 0},
    )
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    try:
        _wait(lambda: len(consumer.commits) == 2)
    finally:
        assert supervisor.stop()
    assert consumer.assigned == [
        (KafkaPartition("events", 0, 4), KafkaPartition("events", 1, 0))
    ]
    assert {offsets[0].offset for offsets in consumer.commits} == {1, 5}
    with consumer_database.session_factory() as session:
        gap = session.scalar(select(KafkaOperationalEvent))
        assert gap is not None
        assert (gap.source_identity, gap.connection_identity, gap.kafka_partition) == (
            source_id, connection_id, 0
        )
        assert gap.reason_code == "offset_below_low_watermark"
        assert gap.old_topic_identity == "topic-id"
        assert session.scalar(select(ProcessedKafkaRecord).where(
            ProcessedKafkaRecord.kafka_offset == 2
        )) is None


def test_sparse_offset_stops_only_affected_partition_after_one_seek(
    consumer_database, clean_consumer_data
):
    _, source_id = _source(consumer_database)
    payload = b'{"timestamp":"2026-03-02T11:59:00Z","log":"ok"}'
    consumer = FakeConsumer(
        [
            KafkaAssignment("events", (0, 1)),
            KafkaMessage("events", 0, 2, payload, RECEIVED_AT),
            KafkaMessage("events", 1, 0, payload, RECEIVED_AT),
        ],
        committed={0: 1, 1: 0},
        low=0,
        high=3,
        resume_events=(KafkaMessage("events", 0, 2, payload, RECEIVED_AT),),
    )
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    try:
        _wait(lambda: len(consumer.commits) == 1 and len(consumer.seeks) == 1)
        _wait(lambda: supervisor._workers[source_id].stopped_partitions.get(0)
              == "offset_missing_within_watermarks")
        sleep(0.1)
    finally:
        assert supervisor.stop()
    assert consumer.seeks == [KafkaPartition("events", 0, 1)]
    assert [item[0].offset for item in consumer.commits] == [1]
    with consumer_database.session_factory() as session:
        assert session.scalar(select(ParsedLog).where(
            ParsedLog.source_id == source_id,
            ParsedLog.kafka_partition == 1,
        )) is not None
        assert session.scalar(select(KafkaOperationalEvent)) is None


def test_targeted_topic_identity_change_precedes_new_generation_processing(
    consumer_database, clean_consumer_data
):
    _, source_id = _source(consumer_database)
    payload = b'{"timestamp":"2026-03-02T11:59:00Z","log":"ok"}'

    class SwitchingMetadata(FixedMetadataClient):
        targeted_calls = 0

        def metadata_for_topic(self, config, topic_name, timeout):
            self.targeted_calls += 1
            return self.metadata(config, timeout)

    metadata = SwitchingMetadata("topic-id")

    class SwitchingConsumer(FakeConsumer):
        def commit(self, offsets, timeout):
            super().commit(offsets, timeout)
            metadata.identity = "replacement-topic-id"

    consumer = SwitchingConsumer([
        KafkaAssignment("events", (0,)),
        KafkaMessage("events", 0, 0, payload, RECEIVED_AT),
        KafkaMessage("events", 0, 1, payload, RECEIVED_AT),
    ])
    supervisor = _supervisor(consumer_database, consumer, metadata)
    supervisor.start()
    try:
        _wait(lambda: consumer.closed)
    finally:
        assert supervisor.stop()
    assert metadata.targeted_calls >= 2
    assert [item[0].offset for item in consumer.commits] == [1]
    with consumer_database.session_factory() as session:
        source = session.get(Source, source_id)
        assert source.is_archived
        assert session.scalar(select(ProcessedKafkaRecord).where(
            ProcessedKafkaRecord.source_id == source_id,
            ProcessedKafkaRecord.kafka_offset == 1,
        )) is None


def test_retention_gap_restart_and_growing_low_do_not_duplicate_or_hide_ranges(
    consumer_database, clean_consumer_data
):
    _source(consumer_database)
    for low, expected in ((4, [(2, 4)]), (4, [(2, 4)]), (7, [(2, 4), (4, 7)])):
        consumer = FakeConsumer([KafkaAssignment("events", (0,))], committed={0: 2}, low=low)
        supervisor = _supervisor(consumer_database, consumer)
        supervisor.start()
        try:
            _wait(lambda current=consumer: bool(current.assigned))
        finally:
            assert supervisor.stop()
        assert consumer.assigned[0] == (KafkaPartition("events", 0, low),)
        with consumer_database.session_factory() as session:
            intervals = list(session.execute(
                select(KafkaOperationalEvent.offset_start, KafkaOperationalEvent.offset_end)
                .order_by(KafkaOperationalEvent.offset_start)
            ))
        assert intervals == expected


def test_restart_after_gap_commit_but_before_assignment_reuses_event(
    consumer_database, clean_consumer_data
):
    _source(consumer_database)
    assignment_failed = threading.Event()

    class FailAssignment(FakeConsumer):
        def assign(self, partitions):
            assignment_failed.set()
            raise KafkaConsumerError("unavailable")

    first = FailAssignment([KafkaAssignment("events", (0,))], committed={0: 2}, low=4)
    supervisor = _supervisor(consumer_database, first)
    supervisor.start()
    try:
        assert assignment_failed.wait(3)
    finally:
        assert supervisor.stop()
    assert not first.assigned and not first.commits
    with consumer_database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(KafkaOperationalEvent)) == 1
    restarted = FakeConsumer([KafkaAssignment("events", (0,))], committed={0: 2}, low=4)
    supervisor = _supervisor(consumer_database, restarted)
    supervisor.start()
    try:
        _wait(lambda: bool(restarted.assigned))
    finally:
        assert supervisor.stop()
    assert restarted.assigned == [(KafkaPartition("events", 0, 4),)]
    with consumer_database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(KafkaOperationalEvent)) == 1


@pytest.mark.parametrize(
    ("committed", "low", "reason"),
    [({0: None}, 4, "position_unknown_after_history"),
     ({0: 2}, 3, "retention_watermark_regressed")],
)
def test_gap_history_rejects_unknown_position_or_regressed_watermark(
    consumer_database, clean_consumer_data, committed, low, reason
):
    _, source_id = _source(consumer_database)
    first = FakeConsumer([KafkaAssignment("events", (0,))], committed={0: 2}, low=4)
    supervisor = _supervisor(consumer_database, first)
    supervisor.start()
    try:
        _wait(lambda: bool(first.assigned))
    finally:
        assert supervisor.stop()
    restarted = FakeConsumer([KafkaAssignment("events", (0,))], committed=committed, low=low)
    supervisor = _supervisor(consumer_database, restarted)
    supervisor.start()
    try:
        _wait(lambda: source_id in supervisor._workers and
              supervisor._workers[source_id].stopped_partitions.get(0) == reason)
    finally:
        assert supervisor.stop()
    assert not restarted.assigned and not restarted.commits
    with consumer_database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(KafkaOperationalEvent)) == 1


def test_watermark_advancing_after_assignment_is_recorded_before_later_message(
    consumer_database, clean_consumer_data
):
    _source(consumer_database)

    class AdvancingConsumer(FakeConsumer):
        def __init__(self, events):
            super().__init__(events, committed={0: 2})
            self.watermark_calls = 0

        def watermarks(self, topic, partition, timeout):
            self.watermark_calls += 1
            return (2 if self.watermark_calls == 1 else 4), 10

    consumer = AdvancingConsumer([
        KafkaAssignment("events", (0,)),
        KafkaMessage(
            "events", 0, 4,
            b'{"timestamp":"2026-03-02T11:59:00Z","log":"ok"}', RECEIVED_AT,
        ),
    ])
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    try:
        _wait(lambda: consumer.commits == [(KafkaPartition("events", 0, 5),)])
    finally:
        assert supervisor.stop()
    assert consumer.paused and consumer.resumed
    with consumer_database.session_factory() as session:
        gap = session.scalar(select(KafkaOperationalEvent))
        assert (gap.offset_start, gap.offset_end) == (2, 4)


def test_retention_gap_storage_failure_never_advances_before_retry(
    consumer_database, clean_consumer_data, monkeypatch
):
    from sqlalchemy.exc import SQLAlchemyError

    from app.repositories.sqlalchemy.consumers import SqlAlchemyConsumerStateRepository

    _source(consumer_database)
    original = SqlAlchemyConsumerStateRepository.record_retention_gap
    attempts = 0

    def fail_once(repository, *args):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise SQLAlchemyError("simulated storage outage")
        return original(repository, *args)

    monkeypatch.setattr(SqlAlchemyConsumerStateRepository, "record_retention_gap", fail_once)
    consumer = FakeConsumer([KafkaAssignment("events", (0,))], committed={0: 2}, low=4)
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    try:
        _wait(lambda: attempts >= 2 and bool(consumer.assigned))
    finally:
        assert supervisor.stop()
    assert consumer.assigned == [(KafkaPartition("events", 0, 4),)]
    with consumer_database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(KafkaOperationalEvent)) == 1


def test_retention_gap_storage_retry_does_not_block_other_partition(
    consumer_database, clean_consumer_data, monkeypatch
):
    from sqlalchemy.exc import SQLAlchemyError

    from app.repositories.sqlalchemy.consumers import SqlAlchemyConsumerStateRepository

    _source(consumer_database)
    allow_gap = threading.Event()
    original = SqlAlchemyConsumerStateRepository.record_retention_gap

    def delayed_gap(repository, *args):
        if not allow_gap.is_set():
            raise SQLAlchemyError("simulated storage outage")
        return original(repository, *args)

    monkeypatch.setattr(SqlAlchemyConsumerStateRepository, "record_retention_gap", delayed_gap)

    class TwoPartitionConsumer(FakeConsumer):
        def watermarks(self, topic, partition, timeout):
            return (4 if partition == 0 else 0), 10

    payload = b'{"timestamp":"2026-03-02T11:59:00Z","log":"ok"}'
    consumer = TwoPartitionConsumer([
        KafkaAssignment("events", (0, 1)),
        KafkaMessage("events", 0, 4, payload, RECEIVED_AT),
        KafkaMessage("events", 1, 0, payload, RECEIVED_AT),
    ], committed={0: 2, 1: 0})
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    try:
        _wait(lambda: consumer.commits == [(KafkaPartition("events", 1, 1),)])
        assert consumer.assigned[0] == (KafkaPartition("events", 1, 0),)
        with consumer_database.session_factory() as session:
            assert session.scalar(select(func.count()).select_from(KafkaOperationalEvent)) == 0
        allow_gap.set()
        _wait(lambda: any(offsets[0].partition == 0 for offsets in consumer.commits))
    finally:
        allow_gap.set()
        assert supervisor.stop()
    with consumer_database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(KafkaOperationalEvent)) == 1


@pytest.mark.parametrize(
    ("position", "low", "high", "expected_assignment"),
    [(4, 4, 8, True), (8, 4, 8, True), (9, 4, 8, False)],
)
def test_assignment_watermark_boundaries_do_not_create_gap(
    consumer_database, clean_consumer_data, position, low, high, expected_assignment
):
    _source(consumer_database)
    consumer = FakeConsumer(
        [KafkaAssignment("events", (0,))], committed={0: position}, low=low, high=high
    )
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    try:
        if expected_assignment:
            _wait(lambda: bool(consumer.assigned))
        else:
            _wait(lambda: consumer.closed)
    finally:
        assert supervisor.stop()
    assert bool(consumer.assigned) is expected_assignment
    with consumer_database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(KafkaOperationalEvent)) == 0


def test_invalid_position_stops_only_affected_partition(
    consumer_database, clean_consumer_data
):
    _source(consumer_database)
    payload = b'{"timestamp":"2026-03-02T11:59:00Z","log":"ok accepted"}'
    consumer = FakeConsumer([
        KafkaAssignment("events", (0, 1)),
        KafkaMessage("events", 1, 0, payload, RECEIVED_AT),
    ], committed={0: 11, 1: 0}, high=10)
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    try:
        _wait(lambda: consumer.commits == [(KafkaPartition("events", 1, 1),)])
        worker = next(iter(supervisor._workers.values()))
        assert worker.stopped_partitions == {0: "position_outside_available_range"}
    finally:
        assert supervisor.stop()
    assert consumer.assigned == [(KafkaPartition("events", 1, 0),)]
    with consumer_database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(KafkaOperationalEvent)) == 0


def test_restart_uses_confirmed_position_and_assigns_new_partition(
    consumer_database, clean_consumer_data
):
    _source(consumer_database)
    consumer = FakeConsumer(
        [KafkaAssignment("events", (0, 1))],
        committed={0: 6, 1: 2},
    )
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    try:
        _wait(lambda: bool(consumer.assigned))
    finally:
        assert supervisor.stop()
    assert consumer.assigned == [
        (KafkaPartition("events", 0, 6), KafkaPartition("events", 1, 2))
    ]
    assert consumer.commits == []


def test_rebalance_revokes_then_resumes_from_confirmed_position(
    consumer_database, clean_consumer_data
):
    _, source_id = _source(consumer_database)
    consumer = FakeConsumer([
        KafkaAssignment("events", (0,)),
        KafkaMessage(
            "events", 0, 0,
            b'{"timestamp":"2026-03-02T11:59:00Z","log":"before rebalance"}',
            RECEIVED_AT,
        ),
        KafkaRevocation("events", (0,)),
        KafkaAssignment("events", (0,)),
        KafkaMessage(
            "events", 0, 1,
            b'{"timestamp":"2026-03-02T11:59:00Z","log":"after rebalance"}',
            RECEIVED_AT,
        ),
    ])
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    try:
        _wait(lambda: len(consumer.commits) == 2)
    finally:
        assert supervisor.stop()
    assert [entry[0].offset for entry in consumer.assigned] == [0, 1]
    assert consumer.unassigned == 1
    assert [entry[0].offset for entry in consumer.commits] == [1, 2]
    with consumer_database.session_factory() as session:
        assert len(
            list(
                session.scalars(
                    select(ProcessedKafkaRecord).where(
                        ProcessedKafkaRecord.source_id == source_id
                    )
                )
            )
        ) == 2


def test_postgres_failure_does_not_commit_or_advance_same_partition(
    consumer_database, clean_consumer_data, monkeypatch
):
    _source(consumer_database)
    messages = [
        KafkaMessage("events", 0, offset, b"payload", RECEIVED_AT)
        for offset in (0, 1)
    ]
    consumer = FakeConsumer([KafkaAssignment("events", (0,)), *messages])

    def fail_storage(*args, **kwargs):
        raise ProcessingStorageError("storage_unavailable")

    monkeypatch.setattr(
        "app.services.implementations.consumers.DurableProcessingServiceImpl.process",
        fail_storage,
    )
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    try:
        _wait(lambda: bool(consumer.paused))
        sleep(0.1)
    finally:
        assert supervisor.stop()
    assert consumer.commits == []
    assert consumer.seeks
    assert {partition.offset for partition in consumer.seeks} == {0}


def test_topic_identity_migration_roundtrip(
    isolated_migration_database,
):
    consumer_database_url, consumer_database = isolated_migration_database
    connection_id, source_id = _source(consumer_database)
    with consumer_database.session_factory() as session:
        session.add(
            ProcessedKafkaRecord(
                connection_identity=connection_id,
                connection_id=connection_id,
                source_id=source_id,
                normalizer_id=None,
                kafka_topic="events",
                kafka_topic_identity="topic-id",
                kafka_partition=0,
                kafka_offset=4,
                result_status="failed",
                backend_received_at=RECEIVED_AT,
                backend_processed_at=RECEIVED_AT,
            )
        )
        session.commit()
    _run_alembic(consumer_database_url, "downgrade", "0005_durable_processing")
    try:
        with consumer_database.engine.connect() as connection:
            assert connection.execute(
                text("SELECT count(*) FROM app.sources WHERE id=:id"), {"id": source_id}
            ).scalar_one() == 1
            assert connection.execute(
                text(
                    "SELECT count(*) FROM logs.processed_kafka_records "
                    "WHERE connection_identity=:connection_id AND kafka_offset=4"
                ),
                {"connection_id": connection_id},
            ).scalar_one() == 1
            assert connection.execute(
                text(
                    "SELECT count(*) FROM information_schema.columns "
                    "WHERE table_schema='logs' AND table_name='processed_kafka_records' "
                    "AND column_name='kafka_topic_identity'"
                )
            ).scalar_one() == 0
        _run_alembic(consumer_database_url, "upgrade", "head")
        with consumer_database.engine.connect() as connection:
            assert connection.execute(
                text("SELECT kafka_topic_identity FROM app.sources WHERE id=:id"),
                {"id": source_id},
            ).scalar_one() is None
            assert connection.execute(
                text(
                    "SELECT kafka_topic_identity FROM logs.processed_kafka_records "
                    "WHERE connection_identity=:connection_id AND kafka_offset=4"
                ),
                {"connection_id": connection_id},
            ).scalar_one() is None
    finally:
        _run_alembic(consumer_database_url, "upgrade", "head")


def test_topic_history_index_recovers_invalid_build_and_downgrades(
    isolated_migration_database,
):
    url, database = isolated_migration_database
    connection_id, source_id = _source(database, enabled=False)
    index_name = "ix_processed_kafka_records_source_topic_identity"
    with database.engine.begin() as connection:
        connection.execute(text("""
            INSERT INTO logs.processed_kafka_records (
                connection_id, connection_identity, source_id, kafka_topic,
                kafka_topic_identity, kafka_partition, kafka_offset,
                result_status, backend_received_at, backend_processed_at
            )
            SELECT :connection_id, :connection_id, :source_id, 'events',
                   'topic-id', 0, number, 'failed', :received, :received
            FROM generate_series(0, 1) AS number
        """), {"connection_id": connection_id, "source_id": source_id,
               "received": RECEIVED_AT})

    def interrupt_build(suffix=""):
        # A concurrent build registers its catalog entry before waiting for a
        # transaction that has changed the table. Cancel at that point: this
        # leaves the same invalid nonunique index as an interrupted migration.
        blocker = database.engine.connect()
        blocker_tx = blocker.begin()
        blocker.execute(text("""
            UPDATE logs.processed_kafka_records SET backend_processed_at = :received
            WHERE source_id = :source_id
        """), {"received": RECEIVED_AT, "source_id": source_id})
        backend_pid = []
        build_errors = []
        pid_ready = threading.Event()

        def interrupted_build():
            try:
                with database.engine.connect().execution_options(
                    isolation_level="AUTOCOMMIT"
                ) as connection:
                    backend_pid.append(connection.execute(text("SELECT pg_backend_pid()"))
                                       .scalar_one())
                    pid_ready.set()
                    connection.execute(text(f"""
                        CREATE INDEX CONCURRENTLY {index_name}
                        ON logs.processed_kafka_records (source_id, kafka_topic_identity{suffix})
                    """))
            except DBAPIError as error:
                build_errors.append(error)

        worker = threading.Thread(target=interrupted_build)
        worker.start()
        try:
            assert pid_ready.wait(10)
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                with database.engine.connect() as observer:
                    invalid = observer.execute(text("""
                        SELECT NOT i.indisvalid FROM pg_index i
                        JOIN pg_class c ON c.oid = i.indexrelid
                        JOIN pg_namespace n ON n.oid = c.relnamespace
                        WHERE n.nspname = 'logs' AND c.relname = :name
                    """), {"name": index_name}).scalar_one_or_none()
                if invalid:
                    break
                time.sleep(0.05)
            assert invalid is True
            with database.engine.connect() as writer:
                transaction = writer.begin()
                try:
                    writer.execute(text("SET LOCAL lock_timeout = '1s'"))
                    writer.execute(text("""
                        INSERT INTO logs.processed_kafka_records (
                            connection_id, connection_identity, source_id, kafka_topic,
                            kafka_topic_identity, kafka_partition, kafka_offset,
                            result_status, backend_received_at, backend_processed_at
                        ) VALUES (:connection_id, :connection_id, :source_id, 'events',
                                  'topic-id', 0, 2, 'failed', :received, :received)
                    """), {"connection_id": connection_id, "source_id": source_id,
                           "received": RECEIVED_AT})
                finally:
                    transaction.rollback()
            with database.engine.begin() as connection:
                assert connection.execute(text("SELECT pg_cancel_backend(:pid)"), {
                    "pid": backend_pid[0],
                }).scalar_one()
        finally:
            worker.join(timeout=10)
            blocker_tx.rollback()
            blocker.close()
        assert not worker.is_alive() and build_errors

    def snapshot():
        with database.engine.connect() as connection:
            return connection.execute(text("""
                SELECT indexrelid, pg_get_indexdef(indexrelid), indisvalid,
                       (SELECT version_num FROM alembic_version),
                       (SELECT jsonb_agg(r ORDER BY id) FROM logs.processed_kafka_records r)
                FROM pg_index WHERE indexrelid = to_regclass(:name)
            """), {"name": f"logs.{index_name}"}).one()

    def refuse(*args):
        before = snapshot()
        with pytest.raises(subprocess.CalledProcessError) as failed:
            _run_alembic(url, *args)
        assert "Unexpected existing index" in failed.value.stderr
        assert snapshot() == before

    def create_index(keys):
        with database.engine.begin() as connection:
            connection.execute(text(f"""
                CREATE INDEX {index_name} ON logs.processed_kafka_records ({keys})
            """))

    def drop_index():
        with database.engine.begin() as connection:
            connection.execute(text(f"DROP INDEX logs.{index_name}"))

    try:
        _run_alembic(url, "downgrade", "0054_detector_history_tail")
        for keys in (
            "source_id, kafka_topic_identity text_pattern_ops",
            "source_id DESC, kafka_topic_identity",
            "source_id, kafka_topic_identity NULLS FIRST",
            'source_id, kafka_topic_identity COLLATE "C"',
        ):
            create_index(keys)
            refuse("upgrade", "head")
            drop_index()
        interrupt_build(" text_pattern_ops")
        assert not snapshot()[2]
        refuse("upgrade", "head")
        drop_index()
        create_index("source_id, kafka_topic_identity")
        ready = snapshot()
        _run_alembic(url, "upgrade", "head")
        assert snapshot()[:3] == ready[:3]
        drop_index()
        create_index("source_id, kafka_topic_identity text_pattern_ops")
        refuse("downgrade", "0054_detector_history_tail")
        drop_index()
        create_index("source_id, kafka_topic_identity")
        _run_alembic(url, "downgrade", "0054_detector_history_tail")
        interrupt_build()

        # An invalid object with the same name but a different definition is
        # foreign to this migration and must be left intact.
        with database.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
            connection.execute(text(f"DROP INDEX CONCURRENTLY logs.{index_name}"))
            with pytest.raises(IntegrityError):
                connection.execute(text(f"""
                    CREATE UNIQUE INDEX CONCURRENTLY {index_name}
                    ON logs.processed_kafka_records (source_id, kafka_topic_identity)
                """))
        with pytest.raises(subprocess.CalledProcessError):
            _run_alembic(url, "upgrade", "head")
        with database.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
            assert connection.execute(text("""
                SELECT NOT i.indisvalid AND i.indisunique FROM pg_index i
                JOIN pg_class c ON c.oid = i.indexrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'logs' AND c.relname = :name
            """), {"name": index_name}).scalar_one()
            connection.execute(text(f"DROP INDEX CONCURRENTLY logs.{index_name}"))

        # Recreate an interrupted build and let Alembic recover it.
        interrupt_build()

        _run_alembic(url, "upgrade", "head")
        with database.engine.connect() as connection:
            valid, unique = connection.execute(text("""
                SELECT i.indisvalid, i.indisunique FROM pg_index i
                JOIN pg_class c ON c.oid = i.indexrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'logs' AND c.relname = :name
            """), {"name": index_name}).one()
            assert valid is True and unique is False
            assert connection.execute(text("""
                SELECT count(*) FROM logs.processed_kafka_records
                WHERE source_id = :source_id
            """), {"source_id": source_id}).scalar_one() == 2

        _run_alembic(url, "downgrade", "0054_detector_history_tail")
        with database.engine.connect() as connection:
            assert connection.execute(text("""
                SELECT to_regclass('logs.ix_processed_kafka_records_source_topic_identity')
            """)).scalar_one() is None
            assert connection.execute(text("""
                SELECT count(*) FROM logs.processed_kafka_records
                WHERE source_id = :source_id
            """), {"source_id": source_id}).scalar_one() == 2
    finally:
        _run_alembic(url, "upgrade", "head")


def _prepared_history(database, source_id, identity, conflict=False):
    with database.session_factory() as session:
        repository = SqlAlchemyConsumerStateRepository(session)
        connection = session.connection()
        for _ in range(20):
            result = repository.durable_topic_history(source_id, identity)
            assert result.has_any and result.has_foreign_identity == conflict
        plan = history_plan(connection, source_id, identity)
        assert plan and plan["generic"] + plan["custom"] >= 15
        # Also exercise a generic plan if automatic selection stayed custom.
        session.execute(text("SET LOCAL plan_cache_mode = force_generic_plan"))
        forced = history_plan(connection, source_id, identity)
        assert forced["pid"] == plan["pid"]
        return plan


def test_prepared_topic_history_reads_bounded_pages(isolated_migration_database, capsys):
    _, database = isolated_migration_database
    first = _source(database)
    second = _source(database)

    def populate(pair, identity, number, start=0):
        with database.engine.begin() as connection:
            connection.execute(text("""
                INSERT INTO logs.processed_kafka_records (
                    connection_id, connection_identity, source_id, kafka_topic,
                    kafka_topic_identity, kafka_partition, kafka_offset,
                    result_status, backend_received_at, backend_processed_at
                )
                SELECT :connection, :connection, :source, 'events', :identity, n % 3, n / 3,
                       'complete', :received, :received
                FROM generate_series(CAST(:start AS integer), CAST(:stop AS integer)) n
            """), {"connection": pair[0], "source": pair[1], "identity": identity,
                   "start": start, "stop": start + number - 1, "received": RECEIVED_AT})
            connection.execute(text("ANALYZE logs.processed_kafka_records"))

    populate(first, "topic-id", 200_000)
    plans = [_prepared_history(database, first[1], "topic-id")]
    populate(second, "second-id", 2_000)
    database.engine.dispose()
    plans.extend((_prepared_history(database, first[1], "topic-id"),
                  _prepared_history(database, second[1], "second-id")))
    for identity in ("a", "z", None):
        populate(first, identity, 1, 200_000)
        plans.append(_prepared_history(database, first[1], "topic-id", True))
        with database.engine.begin() as connection:
            connection.execute(text("""
                DELETE FROM logs.processed_kafka_records WHERE source_id = :source
                AND kafka_partition = 2 AND kafka_offset = 66666
            """), {"source": first[1]})
    with capsys.disabled():
        print("TASK67_PREPARED", json.dumps(plans), flush=True)


@pytest.mark.parametrize("history", [1_000_000, 5_000_000])
def test_topic_history_query_benchmark(isolated_migration_database, capsys, history):
    """Explicit 1m/5m SQL cost gate; run only for TASK-67 measurements."""
    if os.getenv("TASK67_SQL_BENCHMARK") != "1":
        pytest.skip("Set TASK67_SQL_BENCHMARK=1 for the isolated history benchmark")

    url, database = isolated_migration_database
    _run_alembic(url, "downgrade", "0054_detector_history_tail")
    connection_id, source_id = _source(database, enabled=False)
    insert_sql = text("""
        INSERT INTO logs.processed_kafka_records (
            connection_id, connection_identity, source_id, kafka_topic,
            kafka_topic_identity, kafka_partition, kafka_offset,
            result_status, backend_received_at, backend_processed_at
        )
        SELECT :connection_id, :connection_id, :source_id, 'events',
               'topic-id', number % 3, number / 3, 'complete', :received, :received
        FROM generate_series(:first, :last) AS number
    """)
    baseline_sql = text("""
        EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
        SELECT DISTINCT kafka_topic_identity FROM logs.processed_kafka_records
        WHERE source_id = :source_id
    """)
    def insert_range(first: int, last: int) -> float:
        before = time.perf_counter()
        with database.engine.begin() as connection:
            connection.execute(insert_sql, {
                "connection_id": connection_id, "source_id": source_id,
                "received": RECEIVED_AT, "first": first, "last": last,
            })
        return time.perf_counter() - before

    def plan(statement):
        with database.engine.connect() as connection:
            result = connection.execute(statement, {"source_id": source_id}).scalar_one()
        return plan_summary(result)

    preparation_seconds = insert_range(0, history - 1)
    next_row = history
    with database.engine.begin() as connection:
        connection.execute(text("ANALYZE logs.processed_kafka_records"))
    before_plans = [plan(baseline_sql) for _ in range(3)]
    before_inserts = []
    for _ in range(3):
        before_inserts.append(insert_range(next_row, next_row + 9_999))
        next_row += 10_000
    build_start = time.perf_counter()
    _run_alembic(url, "upgrade", "head")
    build_seconds = time.perf_counter() - build_start
    with database.engine.begin() as connection:
        connection.execute(text("ANALYZE logs.processed_kafka_records"))
        index_bytes = connection.execute(text("""
            SELECT pg_relation_size(
                'logs.ix_processed_kafka_records_source_topic_identity'::regclass)
        """)).scalar_one()
    after_plans = [_prepared_history(database, source_id, "topic-id") for _ in range(3)]
    after_inserts = []
    for _ in range(3):
        after_inserts.append(insert_range(next_row, next_row + 9_999))
        next_row += 10_000
    with capsys.disabled():
        print("TASK67_SQL_BENCHMARK", json.dumps({
            "history_rows": history, "preparation_seconds": preparation_seconds,
            "before_plans": before_plans, "after_plans": after_plans,
            "index_rows_at_build": history + 30_000,
            "index_bytes": index_bytes, "index_build_seconds": build_seconds,
            "insert_10000_before_seconds": before_inserts,
            "insert_10000_after_seconds": after_inserts,
        }), flush=True)


def test_generation_migration_roundtrip_preserves_existing_ledger(
    isolated_migration_database,
):
    consumer_database_url, consumer_database = isolated_migration_database
    connection_id, source_id = _source(consumer_database, enabled=False)
    with consumer_database.session_factory.begin() as session:
        session.add(ProcessedKafkaRecord(
            connection_identity=connection_id, connection_id=connection_id,
            source_id=source_id, kafka_topic="events", kafka_topic_identity="topic-id",
            kafka_partition=0, kafka_offset=11, result_status="failed",
            backend_received_at=RECEIVED_AT, backend_processed_at=RECEIVED_AT,
        ))
    _run_alembic(consumer_database_url, "downgrade", "0006_kafka_topic_identity")
    try:
        with consumer_database.engine.connect() as connection:
            assert connection.execute(text(
                "SELECT count(*) FROM logs.processed_kafka_records WHERE kafka_offset=11"
            )).scalar_one() == 1
        _run_alembic(consumer_database_url, "upgrade", "head")
        with consumer_database.engine.connect() as connection:
            assert connection.execute(text(
                "SELECT is_archived FROM app.sources WHERE id=:id"
            ), {"id": source_id}).scalar_one() is False
    finally:
        _run_alembic(consumer_database_url, "upgrade", "head")


@pytest.mark.parametrize("identity", [None, ""])
def test_history_with_missing_or_invalid_topic_identity_stops_safely(
    consumer_database, clean_consumer_data, identity
):
    connection_id, source_id = _source(consumer_database)
    with consumer_database.session_factory() as session:
        session.add(
            ProcessedKafkaRecord(
                connection_identity=connection_id,
                connection_id=connection_id,
                source_id=source_id,
                normalizer_id=None,
                kafka_topic="events",
                kafka_topic_identity="topic-id",
                kafka_partition=0,
                kafka_offset=0,
                result_status="failed",
                backend_received_at=RECEIVED_AT,
                backend_processed_at=RECEIVED_AT,
            )
        )
        session.commit()
    consumer = FakeConsumer([])
    supervisor = _supervisor(
        consumer_database, consumer, FixedMetadataClient(identity)
    )
    supervisor.start()
    try:
        _wait(lambda: not consumer.subscribed)
        sleep(0.05)
    finally:
        supervisor.stop()
    assert consumer.commits == []
    assert consumer.assigned == []


def test_legacy_null_topic_identity_history_is_not_assigned_to_new_generation(
    consumer_database, clean_consumer_data
):
    connection_id, source_id = _source(consumer_database)
    with consumer_database.session_factory.begin() as session:
        session.add(ProcessedKafkaRecord(
            connection_identity=connection_id, connection_id=connection_id,
            source_id=source_id, kafka_topic="events", kafka_topic_identity=None,
            kafka_partition=0, kafka_offset=0, result_status="failed",
            backend_received_at=RECEIVED_AT, backend_processed_at=RECEIVED_AT,
        ))
    consumer = FakeConsumer([KafkaAssignment("events", (0,))])
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    try:
        _wait(lambda: source_id in supervisor._workers and
              supervisor._workers[source_id].state.reason == "legacy_topic_identity_unknown")
    finally:
        assert supervisor.stop()
    assert not consumer.assigned and not consumer.commits


def test_durable_topic_history_detects_null_and_rare_foreign_identity(
    consumer_database, clean_consumer_data,
):
    from app.repositories.sqlalchemy.consumers import SqlAlchemyConsumerStateRepository

    connection_id, source_id = _source(consumer_database)
    other_connection, other_source = _source(consumer_database)
    with consumer_database.session_factory() as session:
        repository = SqlAlchemyConsumerStateRepository(session)
        empty = repository.durable_topic_history(source_id, "topic-id")
        assert not empty.has_any and not empty.has_foreign_identity

    with consumer_database.engine.begin() as connection:
        connection.execute(text("""
            INSERT INTO logs.processed_kafka_records (
                connection_id, connection_identity, source_id, kafka_topic,
                kafka_topic_identity, kafka_partition, kafka_offset,
                result_status, backend_received_at, backend_processed_at
            )
            SELECT :connection_id, :connection_id, :source_id, 'events',
                   'topic-id', 0, number, 'failed', :received, :received
            FROM generate_series(0, 999) AS number
        """), {"connection_id": connection_id, "source_id": source_id,
               "received": RECEIVED_AT})
        connection.execute(text("""
            INSERT INTO logs.processed_kafka_records (
                connection_id, connection_identity, source_id, kafka_topic,
                kafka_topic_identity, kafka_partition, kafka_offset,
                result_status, backend_received_at, backend_processed_at
            ) VALUES (:connection_id, :connection_id, :source_id, 'events',
                      'foreign-id', 0, 1000, 'failed', :received, :received)
        """), {"connection_id": other_connection, "source_id": other_source,
               "received": RECEIVED_AT})
    with consumer_database.session_factory() as session:
        own = SqlAlchemyConsumerStateRepository(session).durable_topic_history(
            source_id, "topic-id"
        )
        assert own.has_any and not own.has_foreign_identity

    with consumer_database.engine.begin() as connection:
        connection.execute(text("""
            INSERT INTO logs.processed_kafka_records (
                connection_id, connection_identity, source_id, kafka_topic,
                kafka_topic_identity, kafka_partition, kafka_offset,
                result_status, backend_received_at, backend_processed_at
            ) VALUES (:connection_id, :connection_id, :source_id, 'events',
                      NULL, 0, 1000, 'failed', :received, :received)
        """), {"connection_id": connection_id, "source_id": source_id,
               "received": RECEIVED_AT})
    with consumer_database.session_factory() as session:
        mixed = SqlAlchemyConsumerStateRepository(session).durable_topic_history(
            source_id, "topic-id"
        )
        assert mixed.has_any and mixed.has_foreign_identity

    with consumer_database.engine.begin() as connection:
        connection.execute(text("""
            UPDATE logs.processed_kafka_records
            SET kafka_topic_identity = 'foreign-id'
            WHERE source_id = :source_id AND kafka_topic_identity IS NULL
        """), {"source_id": source_id})
    with consumer_database.session_factory() as session:
        foreign = SqlAlchemyConsumerStateRepository(session).durable_topic_history(
            source_id, "topic-id"
        )
        assert foreign.has_any and foreign.has_foreign_identity

    with consumer_database.engine.begin() as connection:
        connection.execute(text("""
            UPDATE logs.processed_kafka_records
            SET kafka_topic_identity = 'z-foreign-id'
            WHERE source_id = :source_id AND kafka_topic_identity = 'foreign-id'
        """), {"source_id": source_id})
    with consumer_database.session_factory() as session:
        higher = SqlAlchemyConsumerStateRepository(session).durable_topic_history(
            source_id, "topic-id"
        )
        assert higher.has_any and higher.has_foreign_identity


def test_recreated_topic_cannot_reuse_durable_coordinates(
    consumer_database, clean_consumer_data
):
    connection_id, source_id = _source(consumer_database)
    with consumer_database.session_factory() as session:
        session.add(
            ProcessedKafkaRecord(
                connection_identity=connection_id,
                connection_id=connection_id,
                source_id=source_id,
                normalizer_id=None,
                kafka_topic="events",
                kafka_topic_identity="old-topic-id",
                kafka_partition=0,
                kafka_offset=0,
                result_status="failed",
                backend_received_at=RECEIVED_AT,
                backend_processed_at=RECEIVED_AT,
            )
        )
        session.commit()
    consumer = FakeConsumer([KafkaAssignment("events", (0,))])
    supervisor = _supervisor(
        consumer_database, consumer, FixedMetadataClient("new-topic-id")
    )
    supervisor.start()
    try:
        _wait(lambda: not consumer.subscribed)
        sleep(0.05)
    finally:
        supervisor.stop()
    assert consumer.assigned == []
    assert consumer.commits == []
    with consumer_database.session_factory() as session:
        archived = session.get(Source, source_id)
        assert archived.is_archived and not archived.is_enabled
        events = list(session.scalars(select(KafkaOperationalEvent)))
        assert len(events) == 1
        assert (events[0].kind, events[0].old_topic_identity,
                events[0].new_topic_identity) == (
            "topic_recreated", "topic-id", "new-topic-id"
        )


def test_recreation_storage_outage_neither_archives_nor_reads_new_topic(
    consumer_database, clean_consumer_data, monkeypatch
):
    from sqlalchemy.exc import SQLAlchemyError

    from app.repositories.sqlalchemy.consumers import SqlAlchemyConsumerStateRepository

    _, source_id = _source(consumer_database)

    def unavailable(*_args):
        raise SQLAlchemyError("simulated storage outage")

    monkeypatch.setattr(SqlAlchemyConsumerStateRepository, "archive_recreated", unavailable)
    consumer = FakeConsumer([KafkaAssignment("events", (0,))])
    supervisor = _supervisor(consumer_database, consumer, FixedMetadataClient("new-topic-id"))
    supervisor.start()
    try:
        _wait(lambda: source_id in supervisor._workers and
              supervisor._workers[source_id].state.reason == "storage_unavailable")
    finally:
        assert supervisor.stop()
    assert not consumer.assigned and not consumer.commits
    with consumer_database.session_factory() as session:
        source = session.get(Source, source_id)
        assert not source.is_archived and source.is_enabled
        assert session.scalar(select(func.count()).select_from(KafkaOperationalEvent)) == 0


def test_preexisting_duplicate_cluster_sources_cannot_start_two_consumers(
    consumer_database, clean_consumer_data
):
    from dataclasses import replace

    _source(consumer_database)
    _source(consumer_database)

    class SameClusterMetadata(FakeMetadataClient):
        def metadata(self, config, timeout):
            return replace(super().metadata(config, timeout), cluster_identity="one-cluster")

    factory = FakeConsumerFactory(FakeConsumer([KafkaAssignment("events", (0,))]))
    supervisor = KafkaSourceSupervisor(
        consumer_database.session_factory,
        NormalizationEngine(PackagedEcsCatalog.load()),
        SameClusterMetadata(), factory,
        metadata_timeout=1, poll_timeout=0.02, retry_delay=0.02, sync_interval=0.02,
    )
    supervisor.start()
    try:
        _wait(lambda: len(supervisor._workers) == 2 and
              any(worker.state.reason == "cluster_identity_conflict"
                  for worker in supervisor._workers.values()))
    finally:
        assert supervisor.stop()
    assert len(factory.groups) == 1


def test_patch_same_topic_after_recreation_preserves_identity_with_history(
    consumer_database, clean_consumer_data
):
    from app.core.errors import DomainError

    connection_id, source_id = _source(consumer_database, enabled=False)
    with consumer_database.session_factory() as session:
        source = session.get(Source, source_id)
        source.kafka_topic_identity = "old-topic-id"
        session.add(
            ProcessedKafkaRecord(
                connection_identity=connection_id,
                connection_id=connection_id,
                source_id=source_id,
                normalizer_id=None,
                kafka_topic="events",
                kafka_topic_identity="old-topic-id",
                kafka_partition=0,
                kafka_offset=0,
                result_status="failed",
                backend_received_at=RECEIVED_AT,
                backend_processed_at=RECEIVED_AT,
            )
        )
        session.commit()
    with consumer_database.session_factory() as session:
        service = SourceServiceImpl(
            SqlAlchemySourceRepository(session),
            SqlAlchemyKafkaConnectionRepository(session),
            SqlAlchemyNormalizerRepository(session),
            SqlAlchemyUnitOfWork(session),
            FixedMetadataClient("new-topic-id"),
            timeout=1,
        )
        with pytest.raises(DomainError) as error:
            service.update(source_id, SourcePatch(topic_name="events"))
        assert error.value.code == "topic_identity_changed"
    with consumer_database.session_factory() as session:
        source = session.get(Source, source_id)
        assert source.kafka_topic_identity == "old-topic-id"


def test_recreated_source_with_history_processes_new_generation_separately(
    consumer_database, clean_consumer_data
):
    connection_id, source_id = _source(consumer_database)
    with consumer_database.session_factory() as session:
        normalizer_id = session.get(Source, source_id).normalizer_id
        session.add(
            ProcessedKafkaRecord(
                connection_identity=connection_id,
                connection_id=connection_id,
                source_id=source_id,
                normalizer_id=None,
                kafka_topic="events",
                kafka_topic_identity="old-topic-id",
                kafka_partition=0,
                kafka_offset=0,
                result_status="failed",
                backend_received_at=RECEIVED_AT,
                backend_processed_at=RECEIVED_AT,
            )
        )
        session.delete(session.get(Source, source_id))
        session.flush()
        recreated = Source(
            name=f"recreated-{uuid4()}",
            connection_id=connection_id,
            normalizer_id=normalizer_id,
            topic_name="events",
            kafka_topic_identity="new-topic-id",
            is_enabled=True,
        )
        session.add(recreated)
        session.commit()
    consumer = FakeConsumer([
        KafkaAssignment("events", (0,)),
        KafkaMessage(
            "events", 0, 0,
            b'{"timestamp":"2026-03-02T11:59:00Z","log":"ok"}', RECEIVED_AT,
        ),
    ])
    supervisor = _supervisor(
        consumer_database, consumer, FixedMetadataClient("new-topic-id")
    )
    with consumer_database.session_factory() as session:
        recreated_id = session.scalar(
            select(Source.id).where(Source.name.like("recreated-%"))
        )
    supervisor.start()
    try:
        _wait(lambda: len(consumer.commits) == 1)
    finally:
        assert supervisor.stop()
    assert consumer.assigned == [(KafkaPartition("events", 0, 0),)]
    assert consumer.commits == [(KafkaPartition("events", 0, 1),)]
    with consumer_database.session_factory() as session:
        rows = list(session.scalars(select(ProcessedKafkaRecord).order_by(
            ProcessedKafkaRecord.kafka_topic_identity
        )))
        assert {row.kafka_topic_identity for row in rows} == {"old-topic-id", "new-topic-id"}
        assert any(row.source_id == recreated_id and row.result_status == "complete" for row in rows)


def test_commit_failure_buffers_later_offsets_in_partition_order(
    consumer_database, clean_consumer_data
):
    _, source_id = _source(consumer_database)
    messages = [
        KafkaMessage("events", 0, offset, b'{"timestamp":"2026-03-02T11:59:00Z","log":"ok"}', RECEIVED_AT)
        for offset in range(3)
    ]
    consumer = FakeConsumer(
        [KafkaAssignment("events", (0,)), *messages], failed_commits=1
    )
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    try:
        _wait(lambda: [item[0].offset for item in consumer.commits] == [1, 1, 2, 3])
    finally:
        supervisor.stop()
    with consumer_database.session_factory() as session:
        records = list(
            session.scalars(
                select(ProcessedKafkaRecord)
                .where(ProcessedKafkaRecord.source_id == source_id)
                .order_by(ProcessedKafkaRecord.kafka_offset)
            )
        )
    assert [record.kafka_offset for record in records] == [0, 1, 2]


def test_adapter_preserves_message_when_assignment_callback_shares_poll() -> None:
    class Partition:
        topic = "events"
        partition = 0

    class Message:
        def error(self):
            return None

        def topic(self):
            return "events"

        def partition(self):
            return 0

        def offset(self):
            return 7

        def value(self):
            return b"payload"

    class Client:
        def subscribe(self, topics, on_assign, on_revoke):
            self.on_assign = on_assign

        def poll(self, timeout):
            self.on_assign(self, [Partition()])
            return Message()

    consumer = ConfluentKafkaConsumer(Client())
    consumer.subscribe("events")
    assert consumer.poll(0.01) == KafkaAssignment("events", (0,))
    consumer.assigned = True
    event = consumer.poll(0.01)
    assert isinstance(event, KafkaMessage)
    assert event.offset == 7
    assert event.value == b"payload"


def test_adapter_seek_and_revoke_discard_only_stale_prefetched_messages() -> None:
    class Client:
        def seek(self, partition):
            self.sought = partition

        def assign(self, partitions):
            assert partitions == []

    consumer = ConfluentKafkaConsumer(Client())
    consumer.messages.extend([
        KafkaMessage("events", 0, 7, b"old", RECEIVED_AT),
        KafkaMessage("events", 1, 3, b"other", RECEIVED_AT),
        KafkaMessage("events", 0, 8, b"old", RECEIVED_AT),
    ])
    consumer.seek(KafkaPartition("events", 0, 5))
    assert [(message.partition, message.offset) for message in consumer.messages] == [(1, 3)]
    consumer.unassign()
    assert list(consumer.messages) == []


def test_adapter_commit_wait_obeys_deadline_and_checks_callback() -> None:
    class Client:
        def commit(self, *, offsets, asynchronous):
            assert asynchronous is True
            self.offsets = offsets

        def poll(self, timeout):
            assert 0 < timeout <= 0.01
            sleep(timeout)
            self.consumer._on_commit(None, self.offsets)

    client = Client()
    consumer = ConfluentKafkaConsumer(client)
    client.consumer = consumer
    consumer.commit((KafkaPartition("events", 0, 9),), 0.2)

    class StalledClient:
        def commit(self, **kwargs):
            self.offsets = kwargs["offsets"]

        def poll(self, timeout):
            sleep(timeout)

    stalled = ConfluentKafkaConsumer(StalledClient())
    started = monotonic()
    with pytest.raises(KafkaConsumerError) as error:
        stalled.commit((KafkaPartition("events", 0, 10),), 0.05)
    assert getattr(error.value, "kind", None) == "timeout"
    assert monotonic() - started < 0.3

    class RejectedClient:
        def commit(self, **kwargs):
            self.offsets = kwargs["offsets"]

        def poll(self, timeout):
            from confluent_kafka import KafkaError

            self.consumer._on_commit(
                KafkaError(KafkaError._ALL_BROKERS_DOWN), []
            )

    rejected_client = RejectedClient()
    rejected = ConfluentKafkaConsumer(rejected_client)
    rejected_client.consumer = rejected
    with pytest.raises(KafkaConsumerError) as error:
        rejected.commit((KafkaPartition("events", 0, 11),), 0.2)
    assert error.value.kind == "unavailable"


@pytest.mark.parametrize("payload_size", [16, 10 * 1024])
def test_adapter_commit_wait_bounds_prefetch_and_replays_each_partition(payload_size):
    from confluent_kafka import KafkaError

    class Message:
        def __init__(self, partition, offset):
            self._partition = partition
            self._offset = offset

        def error(self):
            return None

        def topic(self):
            return "events"

        def partition(self):
            return self._partition

        def offset(self):
            return self._offset

        def value(self):
            return b"x" * payload_size

    class Client:
        def __init__(self):
            self.next_offsets = {0: 0, 1: 0}
            self.commit_count = 0
            self.seeks = []

        def commit(self, *, offsets, asynchronous):
            assert asynchronous
            self.offsets = offsets
            self.commit_count += 1
            self.delivered_during_commit = 0

        def poll(self, timeout):
            if self.commit_count == 2 and self.delivered_during_commit == 0:
                self.delivered_during_commit += 1
                self.consumer._on_commit(None, self.offsets)
                return None
            if self.commit_count == 1 and self.delivered_during_commit == 300:
                self.delivered_during_commit += 1
                self.consumer._on_commit(KafkaError(KafkaError._ALL_BROKERS_DOWN), [])
                return None
            for partition in (0, 1):
                if self.next_offsets[partition] < 150:
                    offset = self.next_offsets[partition]
                    self.next_offsets[partition] += 1
                    if self.commit_count == 1:
                        self.delivered_during_commit += 1
                    return Message(partition, offset)
            return None

        def seek(self, partition):
            self.seeks.append((partition.partition, partition.offset))
            self.next_offsets[partition.partition] = partition.offset

    client = Client()
    adapter = ConfluentKafkaConsumer(client)
    adapter.assigned = True
    client.consumer = adapter
    with pytest.raises(KafkaConsumerError, match="unavailable"):
        adapter.commit((KafkaPartition("events", 0, 1),), 2)
    assert len(adapter.messages) <= 64
    assert sum(len(item.value or b"") for item in adapter.messages) <= 512 * 1024
    assert len(client.seeks) == 2
    adapter.commit((KafkaPartition("events", 0, 1),), 2)
    delivered = [adapter.poll(0.01) for _ in range(300)]
    assert all(isinstance(item, KafkaMessage) for item in delivered)
    assert [item.offset for item in delivered if item.partition == 0] == list(range(150))
    assert [item.offset for item in delivered if item.partition == 1] == list(range(150))


def test_adapter_large_record_is_replayed_or_durably_rejected():
    class Message:
        def __init__(self, offset, size):
            self._offset = offset
            self._size = size

        def error(self):
            return None

        def topic(self):
            return "events"

        def partition(self):
            return 0

        def offset(self):
            return self._offset

        def value(self):
            return b"x" * self._size

    class Client:
        def __init__(self):
            self.offset = 0
            self.seeks = []

        def commit(self, *, offsets, asynchronous):
            self.offsets = offsets

        def poll(self, timeout):
            if self.offset == 2 and not self.acknowledged:
                self.acknowledged = True
                self.consumer._on_commit(None, self.offsets)
                return None
            if self.offset < 2:
                offset = self.offset
                self.offset += 1
                return Message(offset, (600 * 1024, MAX_INGEST_RECORD_BYTES + 1)[offset])
            return None

        def seek(self, partition):
            self.seeks.append(partition.offset)
            self.offset = partition.offset

    at_limit = ConfluentKafkaConsumer._message(Message(0, MAX_INGEST_RECORD_BYTES))
    assert len(at_limit.value) == MAX_INGEST_RECORD_BYTES
    assert at_limit.rejected_size is None
    client = Client()
    client.acknowledged = False
    adapter = ConfluentKafkaConsumer(client)
    adapter.assigned = True
    client.consumer = adapter
    adapter.commit((KafkaPartition("events", 0, 0),), 1)
    assert list(adapter.messages) == []
    assert client.seeks == [0]
    first, second = adapter.poll(0.01), adapter.poll(0.01)
    assert len(first.value) == 600 * 1024 and first.rejected_size is None
    assert second.value == b"" and second.rejected_size == MAX_INGEST_RECORD_BYTES + 1


@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        ("tls", "kafka_poll_tls_failed"),
        ("authentication", "kafka_poll_authentication_failed"),
        ("authorization", "kafka_poll_acl_denied"),
        ("configuration", "kafka_poll_security_configuration_invalid"),
        ("timeout", "kafka_poll_timeout"),
        ("unavailable", "kafka_poll_unavailable"),
    ],
)
def test_consumer_failure_state_uses_safe_security_category(kind, expected):
    from app.services.implementations.consumers import kafka_consumer_reason
    from app.services.implementations.diagnostics import describe_reason

    reason = kafka_consumer_reason("poll", KafkaConsumerError(kind))
    assert reason == expected
    assert describe_reason(reason)


@pytest.mark.parametrize("kind", ["tls", "authentication", "authorization"])
def test_consumer_metadata_failure_state_keeps_security_category(kind):
    from app.services.implementations.consumers import kafka_consumer_reason
    from app.services.implementations.diagnostics import describe_reason

    reason = kafka_consumer_reason("metadata", KafkaConsumerError(kind))
    assert reason in {
        "kafka_metadata_tls_failed",
        "kafka_metadata_authentication_failed",
        "kafka_metadata_acl_denied",
    }
    assert describe_reason(reason)


def test_consumer_preserves_observed_tls_and_auth_causes_for_generic_failures():
    from confluent_kafka import KafkaError

    class ErrorMessage:
        def error(self):
            return KafkaError(KafkaError._ALL_BROKERS_DOWN)

    class PollClient:
        def poll(self, timeout):
            return ErrorMessage()

    poll_consumer = ConfluentKafkaConsumer(PollClient())
    poll_consumer._on_error(KafkaError(KafkaError._SSL))
    with pytest.raises(KafkaConsumerError) as poll_error:
        poll_consumer.poll(0)
    assert poll_error.value.kind == "tls"

    class CommitClient:
        def commit(self, **_):
            pass

        def poll(self, timeout):
            self.consumer._on_commit(KafkaError(KafkaError._ALL_BROKERS_DOWN), [])

    commit_client = CommitClient()
    commit_consumer = ConfluentKafkaConsumer(commit_client)
    commit_client.consumer = commit_consumer
    commit_consumer._on_error(KafkaError(KafkaError._AUTHENTICATION))
    with pytest.raises(KafkaConsumerError) as commit_error:
        commit_consumer.commit((KafkaPartition("events", 0, 1),), 1)
    assert commit_error.value.kind == "authentication"


def test_repeated_callback_without_message_is_bounded_and_visible():
    from confluent_kafka import KafkaError

    class CallbackOnlyClient:
        def poll(self, timeout):
            self.adapter._on_error(KafkaError(KafkaError._AUTHENTICATION, "private detail"))

    client = CallbackOnlyClient()
    adapter = ConfluentKafkaConsumer(client)
    client.adapter = adapter
    for _ in range(10_000):
        with pytest.raises(KafkaConsumerError) as error:
            adapter.poll(0)
        assert error.value.kind == "authentication"
    assert len(adapter.failure_observer._observed) <= 1


def test_callback_without_message_during_commit_keeps_authentication_cause():
    from confluent_kafka import KafkaError

    class CallbackOnlyClient:
        def commit(self, **kwargs):
            self.offsets = kwargs["offsets"]

        def poll(self, timeout):
            self.adapter._on_error(KafkaError(KafkaError._AUTHENTICATION, "private detail"))

    client = CallbackOnlyClient()
    adapter = ConfluentKafkaConsumer(client)
    client.adapter = adapter
    with pytest.raises(KafkaConsumerError) as error:
        adapter.commit((KafkaPartition("review", 0, 1),), 0.01)
    assert error.value.kind == "authentication"
    assert not adapter.commit_results


def test_successful_poll_clears_old_callback_before_later_transport_failure():
    from confluent_kafka import KafkaError

    class Message:
        def error(self):
            return None

        def topic(self):
            return "review"

        def partition(self):
            return 0

        def offset(self):
            return 1

        def value(self):
            return b"event"

    class TransportFailure:
        def error(self):
            return KafkaError(KafkaError._ALL_BROKERS_DOWN)

    class Client:
        calls = 0

        def poll(self, timeout):
            self.calls += 1
            return Message() if self.calls == 1 else TransportFailure()

    adapter = ConfluentKafkaConsumer(Client())
    adapter._on_error(KafkaError(KafkaError._SSL))
    assert adapter.poll(0) is None
    with pytest.raises(KafkaConsumerError) as error:
        adapter.poll(0)
    assert error.value.kind == "unavailable"


def test_supervisor_reports_safe_callback_failure_reason(consumer_database, clean_consumer_data):
    from app.services.implementations.diagnostics import describe_reason

    _, source_id = _source(consumer_database)

    class AuthenticationFailure(FakeConsumer):
        def poll(self, timeout):
            raise KafkaConsumerError("authentication")

    supervisor = _supervisor(consumer_database, AuthenticationFailure([]))
    supervisor.start()
    try:
        _wait(
            lambda: source_id in supervisor._workers
            and supervisor._workers[source_id].state.reason == "kafka_poll_authentication_failed"
        )
        reason = supervisor._workers[source_id].state.reason
        assert describe_reason(reason)
        assert "private detail" not in describe_reason(reason)
    finally:
        assert supervisor.stop()


def test_supervisor_shutdown_waits_for_current_worker_and_closes_it(
    consumer_database, clean_consumer_data
):
    _source(consumer_database)
    entered = threading.Event()
    release = threading.Event()

    class SlowConsumer(FakeConsumer):
        def poll(self, timeout):
            entered.set()
            release.wait(2)

    consumer = SlowConsumer([])
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    assert entered.wait(2)
    stopped = threading.Event()
    stopper = threading.Thread(target=lambda: (supervisor.stop(), stopped.set()))
    stopper.start()
    try:
        sleep(0.1)
        assert not stopped.is_set()
    finally:
        release.set()
    stopper.join(2)
    assert stopped.is_set()
    assert consumer.closed
    assert all(not worker.is_alive for worker in supervisor._workers.values())
    assert supervisor._thread is not None and not supervisor._thread.daemon


def test_shutdown_during_enabled_lookup_cannot_start_untracked_worker(
    consumer_database, clean_consumer_data, monkeypatch
):
    _source(consumer_database)
    supervisor = _supervisor(consumer_database, FakeConsumer([]))
    lookup_entered = threading.Event()
    release_lookup = threading.Event()
    worker_snapshot_taken = threading.Event()
    original_enabled = supervisor._enabled

    def delayed_enabled():
        lookup_entered.set()
        assert release_lookup.wait(3)
        return original_enabled()

    class TrackedWorkers(dict):
        def values(self):
            result = super().values()
            worker_snapshot_taken.set()
            return result

    monkeypatch.setattr(supervisor, "_enabled", delayed_enabled)
    supervisor._workers = TrackedWorkers()
    supervisor.start()
    stopper = None
    results = []
    try:
        assert lookup_entered.wait(2)
        stopper = threading.Thread(target=lambda: results.append(supervisor.stop()))
        stopper.start()
        assert worker_snapshot_taken.wait(2)
    finally:
        release_lookup.set()
        if stopper is not None:
            stopper.join(4)
        supervisor.stop()
    assert results == [True]
    assert not supervisor._workers
    assert supervisor._thread is not None and not supervisor._thread.is_alive()


def test_supervisor_refuses_shutdown_while_worker_is_still_alive(
    consumer_database, clean_consumer_data
):
    _source(consumer_database)
    entered = threading.Event()
    release = threading.Event()

    class StuckConsumer(FakeConsumer):
        def poll(self, timeout):
            entered.set()
            release.wait()

    consumer = StuckConsumer([])
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    assert entered.wait(2)
    try:
        assert supervisor.stop() is False
        worker = next(iter(supervisor._workers.values()))
        assert worker.is_alive
        assert not worker.thread.daemon
        assert not consumer.closed
    finally:
        release.set()
    assert supervisor.stop() is True
    assert consumer.closed
    assert all(not worker.is_alive for worker in supervisor._workers.values())


def test_fast_disable_enable_does_not_overlap_source_workers(
    consumer_database, clean_consumer_data
):
    _, source_id = _source(consumer_database)
    poll_entered = threading.Event()
    release_poll = threading.Event()
    factory_state = {"created": 0, "active": 0, "max_active": 0}
    state_lock = threading.Lock()

    class TrackedConsumer(FakeConsumer):
        def poll(self, timeout):
            poll_entered.set()
            release_poll.wait()
            sleep(0.005)

        def close(self):
            with state_lock:
                if not self.closed:
                    self.closed = True
                    factory_state["active"] -= 1

    class TrackedFactory:
        def create(self, config, group_id):
            with state_lock:
                factory_state["created"] += 1
                factory_state["active"] += 1
                factory_state["max_active"] = max(
                    factory_state["max_active"], factory_state["active"]
                )
            return TrackedConsumer([])

    supervisor = KafkaSourceSupervisor(
        consumer_database.session_factory,
        NormalizationEngine(PackagedEcsCatalog.load()),
        FakeMetadataClient(),
        TrackedFactory(),
        metadata_timeout=1,
        poll_timeout=0.02,
        retry_delay=0.02,
        sync_interval=0.02,
    )
    supervisor.start()
    assert poll_entered.wait(2)
    try:
        with consumer_database.session_factory.begin() as session:
            session.get(Source, source_id).is_enabled = False
        supervisor.stop_source(source_id)
        with consumer_database.session_factory.begin() as session:
            session.get(Source, source_id).is_enabled = True
        supervisor.wake()
        sleep(0.1)
        with state_lock:
            assert factory_state["created"] == 1
            assert factory_state["active"] == 1
    finally:
        release_poll.set()
    _wait(lambda: factory_state["created"] == 2)
    assert supervisor.stop()
    assert factory_state["active"] == 0
    assert factory_state["max_active"] == 1


def test_shutdown_finishes_inflight_processing_before_closing_worker(
    consumer_database, clean_consumer_data, monkeypatch
):
    _, source_id = _source(consumer_database)
    processing_entered = threading.Event()
    release_processing = threading.Event()
    original_process = DurableProcessingServiceImpl.process

    def delayed_process(service, *args, **kwargs):
        processing_entered.set()
        release_processing.wait()
        return original_process(service, *args, **kwargs)

    monkeypatch.setattr(
        "app.services.implementations.consumers.DurableProcessingServiceImpl.process",
        delayed_process,
    )
    consumer = FakeConsumer([
        KafkaAssignment("events", (0,)),
        KafkaMessage(
            "events", 0, 0,
            b'{"timestamp":"2026-03-02T11:59:00Z","log":"shutdown"}',
            RECEIVED_AT,
        ),
    ])
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    assert processing_entered.wait(3)
    stopped = threading.Event()
    stopper = threading.Thread(target=lambda: (supervisor.stop(), stopped.set()))
    stopper.start()
    try:
        sleep(0.1)
        assert not stopped.is_set()
        assert not consumer.closed
    finally:
        release_processing.set()
    stopper.join(5)
    assert stopped.is_set()
    assert consumer.closed
    assert [offset[0].offset for offset in consumer.commits] == [1]
    with consumer_database.session_factory() as session:
        assert session.scalar(
            select(ProcessedKafkaRecord).where(
                ProcessedKafkaRecord.source_id == source_id
            )
        ) is not None


def test_deleted_enabled_source_is_stopped_without_another_commit(
    consumer_database, clean_consumer_data
):
    _, source_id = _source(consumer_database)
    consumer = FakeConsumer([KafkaAssignment("events", (0,))])
    supervisor = _supervisor(consumer_database, consumer)
    supervisor.start()
    _wait(lambda: consumer.subscribed == "events")
    with consumer_database.session_factory.begin() as session:
        session.delete(session.get(Source, source_id))
    supervisor.wake()
    try:
        _wait(lambda: consumer.closed)
    finally:
        assert supervisor.stop()
    assert consumer.commits == []


def test_failure_in_one_source_does_not_block_another_source(
    consumer_database, clean_consumer_data, monkeypatch
):
    _, failed_source_id = _source(consumer_database)
    _, healthy_source_id = _source(consumer_database, topic="disabled")
    failed_consumer = FakeConsumer([
        KafkaAssignment("events", (0,)),
        KafkaMessage("events", 0, 0, b"failed", RECEIVED_AT),
    ])
    healthy_consumer = FakeConsumer([
        KafkaAssignment("disabled", (0,)),
        KafkaMessage(
            "disabled", 0, 0,
            b'{"timestamp":"2026-03-02T11:59:00Z","log":"healthy"}',
            RECEIVED_AT,
        ),
    ])

    class PerSourceFactory:
        def create(self, config, group_id):
            source_id = UUID(group_id.removeprefix("diploma-source-"))
            return failed_consumer if source_id == failed_source_id else healthy_consumer

    original_process = DurableProcessingServiceImpl.process

    def fail_one_source(service, source_id, *args, **kwargs):
        if source_id == failed_source_id:
            raise ProcessingStorageError("storage_unavailable")
        return original_process(service, source_id, *args, **kwargs)

    monkeypatch.setattr(
        "app.services.implementations.consumers.DurableProcessingServiceImpl.process",
        fail_one_source,
    )
    supervisor = KafkaSourceSupervisor(
        consumer_database.session_factory,
        NormalizationEngine(PackagedEcsCatalog.load()),
        FakeMetadataClient(),
        PerSourceFactory(),
        metadata_timeout=1,
        poll_timeout=0.02,
        retry_delay=0.02,
        sync_interval=0.02,
    )
    supervisor.start()
    try:
        _wait(lambda: len(healthy_consumer.commits) == 1)
        sleep(0.05)
    finally:
        assert supervisor.stop()
    assert failed_consumer.commits == []
    assert healthy_consumer.commits == [(KafkaPartition("disabled", 0, 1),)]
    with consumer_database.session_factory() as session:
        assert session.scalar(
            select(ProcessedKafkaRecord).where(
                ProcessedKafkaRecord.source_id == healthy_source_id
            )
        ) is not None


class _BatchMetadata:
    def __init__(self, partitions=1):
        self.partitions = partitions
        self.identity = "topic-id"

    def metadata(self, config, timeout):
        return KafkaMetadata(
            broker_count=1,
            topics=(KafkaTopic("events", self.partitions, self.identity),),
            latency_ms=1,
            cluster_identity=config.bootstrap_servers[0],
        )


def _batch_messages(partition, count=32):
    return [KafkaMessage(
        "events", partition, offset,
        b'{"timestamp":"2026-03-02T11:59:00Z","log":"ok batch"}', RECEIVED_AT,
    ) for offset in range(count)]


@pytest.fixture
def checkpoint_stream(monkeypatch):
    from contextlib import nullcontext

    from app.repositories.protocols.consumers import ConsumerSourceConfig
    from app.services.implementations.consumer_evidence import ConsumerEvidenceService

    config = ConsumerSourceConfig(uuid4(), uuid4(), ("broker",), "PLAINTEXT", "events", "topic-id")
    consumer = FakeConsumer([], committed={0: 1, 1: 4}, high=4)
    worker = _SourceWorker(config, nullcontext, None, _BatchMetadata(2),
                           FakeConsumerFactory(consumer), 1, 0.02, 0.02)
    worker.consumer = consumer
    worker.expected_offsets = dict(consumer.committed_offsets)
    samples = []

    def save(self, source, topic, partitions, instance):
        assert (source, topic) == (config.source_id, config.kafka_topic_identity)
        samples.append((partitions, instance))
        return True

    monkeypatch.setattr(ConsumerEvidenceService, "has_active_probe", lambda self, source: True)
    monkeypatch.setattr(ConsumerEvidenceService, "record_checkpoint", save)
    return worker, consumer, samples


def test_dense_polls_publish_confirmed_progress_before_idle(checkpoint_stream, monkeypatch):
    from concurrent.futures import Future

    from app.services.implementations import consumers
    from app.services.protocols.processing import ProcessMessageResult

    worker, consumer, samples = checkpoint_stream
    consumer.high = 16
    tick = 0

    def poll(timeout):
        nonlocal tick
        tick += 1
        if tick == 13:
            worker.stop()
        return KafkaMessage("events", 0, tick, b"event", RECEIVED_AT)

    class CompletedBatches:
        def submit(self, process, messages, config):
            future = Future()
            future.set_result(tuple(ProcessMessageResult("stored_complete") for _ in messages))
            return future

        def shutdown(self, **kwargs):
            pass

    worker.fast_mode = True
    worker.fast_executor = CompletedBatches()
    monkeypatch.setattr(consumers, "monotonic", lambda: tick)
    monkeypatch.setattr(consumers, "_FAST_BATCH_WAIT_SECONDS", 0)
    monkeypatch.setattr(worker, "_topic_is_safe", lambda **kwargs: True)
    monkeypatch.setattr(worker, "_record_processing_stop", lambda: None)
    monkeypatch.setattr(consumer, "poll", poll)
    worker._run()
    assert tick == 13 and not consumer.paused and not consumer.seeks
    assert [parts["0"]["committed"] for parts, _ in samples] == [1, 5, 10]
    assert all(parts["1"] == {"low": 0, "high": 16, "committed": 4} for parts, _ in samples)
    assert len({instance for _, instance in samples}) == 3


@pytest.mark.parametrize("rebalance", ["revoke", "assign"])
def test_rebalance_during_commit_invalidates_checkpoint_before_next_poll(checkpoint_stream, rebalance):
    worker, _, samples = checkpoint_stream

    class Client:
        def commit(self, *, offsets, asynchronous):
            self.offsets = offsets

        def poll(self, timeout):
            callback = adapter._on_revoke if rebalance == "revoke" else adapter._on_assign
            callback(self, self.offsets)
            adapter._on_commit(None, self.offsets)

        def committed(self, partitions, timeout):
            return self.offsets

        def get_watermark_offsets(self, partition, timeout):
            return 0, 4

    adapter = ConfluentKafkaConsumer(Client())
    worker.consumer = adapter
    adapter.assigned = True
    positions = tuple(KafkaPartition("events", p, offset)
                      for p, offset in worker.expected_offsets.items())
    adapter.commit(positions, 1)
    instance = worker._worker_instance
    assert not adapter.assigned and len(adapter.events) == 1
    worker._record_checkpoint()
    assert not samples and worker._worker_instance != instance
    # Neither a queued rebalance alone nor a false assigned flag can produce
    # a heartbeat for the old owner, even with matching broker offsets.
    adapter.assigned = True
    worker._record_checkpoint()
    assert not samples
    expected = KafkaRevocation if rebalance == "revoke" else KafkaAssignment
    assert adapter.poll(0) == expected("events", (0, 1))
    adapter.assigned = False
    worker._record_checkpoint()
    assert not samples
    adapter.assigned = True
    worker._record_checkpoint()
    assert len(samples) == 1 and samples[0][1] != instance


def test_busy_checkpoint_clears_only_committed_prefetch(checkpoint_stream):
    worker, consumer, samples = checkpoint_stream
    worker.fast_mode = True
    messages = _batch_messages(0, 4)
    worker.fast_queues[0].extend(messages[1:])
    worker.buffered[0][0] = messages[0]
    worker.buffered[0][1] = messages[1]
    assert worker._drain_buffered()
    worker._record_checkpoint()
    assert not samples
    assert worker.buffered[0] == {1: messages[1]}

    consumer.commit((KafkaPartition("events", 0, 2),), 1)
    worker._set_expected_offset(0, 2)
    worker.fast_queues[0].popleft()
    assert worker._drain_buffered()
    worker._record_checkpoint()
    assert not worker.buffered
    assert list(worker.fast_queues[0]) == messages[2:]
    assert len(samples) == 1
    assert samples[0][0]["0"] == {"low": 0, "high": 4, "committed": 2}
    assert not consumer.seeks and not consumer.paused


def test_busy_checkpoint_is_neither_a_probe_heartbeat_nor_a_drain(checkpoint_stream):
    from concurrent.futures import Future

    from app.services.implementations.consumers import _BatchFlight

    worker, consumer, samples = checkpoint_stream
    worker._record_checkpoint()
    messages = _batch_messages(0, 4)
    worker.fast_flights[0] = _BatchFlight(tuple(messages[1:3]), Future())
    worker.fast_queues[0].append(messages[3])
    worker._record_checkpoint()
    assert samples[1][0] == {
        "0": {"low": 0, "high": 4, "committed": 1},
        "1": {"low": 0, "high": 4, "committed": 4},
    }
    assert not consumer.commits and not consumer.paused and not consumer.seeks
    assert worker.expected_offsets == consumer.committed_offsets == {0: 1, 1: 4}
    assert not worker.fast_flights[0].future.done() and worker.fast_queues[0][0] == messages[3]
    worker.fast_flights.clear()
    worker.fast_queues.clear()
    consumer.commit((KafkaPartition("events", 0, 4),), 1)
    worker._set_expected_offset(0, 4)
    worker._record_checkpoint()
    worker._record_checkpoint()
    assert samples[2][0]["0"]["committed"] == samples[2][0]["0"]["high"] == 4
    assert len({instance for _, instance in samples[:3]}) == 3
    assert samples[2][1] == samples[3][1]


@pytest.mark.parametrize("reason", [
    "advanced", "regressed", "unknown", "short", "low", "high", "generation",
    "assignment", "stopped", "sparse", "batch_retry", "commit_retry", "buffered",
])
def test_busy_checkpoint_rejects_uncertain_prefix(checkpoint_stream, reason):
    from concurrent.futures import Future

    from app.services.implementations.consumers import _BatchFlight

    worker, consumer, samples = checkpoint_stream
    messages = _batch_messages(0, 4)
    worker.fast_flights[0] = _BatchFlight(tuple(messages[1:3]), Future())
    worker.fast_queues[0].append(messages[3])
    if reason == "advanced":
        consumer.committed_offsets[0] = 3
    elif reason == "regressed":
        consumer.committed_offsets[0] = 0
    elif reason == "unknown":
        del consumer.committed_offsets[1]
    elif reason == "short":
        consumer.committed = lambda requested, timeout: (1,)
    elif reason == "low":
        consumer.low = 2
    elif reason == "high":
        consumer.high = 3
        worker.expected_offsets[1] = consumer.committed_offsets[1] = 3
    elif reason == "generation":
        worker.metadata_client.identity = "recreated"
    elif reason == "assignment":
        del worker.expected_offsets[1]
    elif reason == "stopped":
        worker.stopped_partitions[1] = "stopped"
    elif reason == "sparse":
        worker.sparse_seek_pending[1] = 4
    elif reason == "batch_retry":
        worker.fast_retry_due[1] = (4, 5)
    elif reason == "commit_retry":
        worker.fast_flights[0].retry_at = 5
    elif reason == "buffered":
        worker.buffered[0][3] = messages[3]
    worker._record_checkpoint()
    assert not samples


def test_high_lag_batches_commit_each_partition_after_its_durable_prefix(
    consumer_database, clean_consumer_data, monkeypatch,
):
    _, source_id = _source(consumer_database)
    consumer = FakeConsumer([
        KafkaAssignment("events", (0, 1, 2)),
        *_batch_messages(0), *_batch_messages(1), *_batch_messages(2),
    ], high=1000)
    original = DurableProcessingServiceImpl.process_batch

    def slow_first_partition(service, source, records):
        if records[0].coordinates.partition == 0:
            sleep(2)
        return original(service, source, records)

    monkeypatch.setattr(DurableProcessingServiceImpl, "process_batch", slow_first_partition)
    supervisor = _supervisor(consumer_database, consumer, _BatchMetadata(3))
    supervisor.start()
    try:
        _wait(lambda: consumer.committed_offsets == {0: 32, 1: 32, 2: 32}, timeout=20)
    finally:
        assert supervisor.stop()
    completed = [item for item in consumer.commits if item[0].offset > 0]
    assert completed[0][0].partition != 0
    assert sorted((item[0].partition, item[0].offset) for item in completed) == [
        (0, 32), (1, 32), (2, 32),
    ]
    with consumer_database.session_factory() as session:
        rows = list(session.scalars(select(ProcessedKafkaRecord).where(
            ProcessedKafkaRecord.source_id == source_id
        )))
        assert len(rows) == 96
        assert all({row.kafka_offset for row in rows if row.kafka_partition == part}
                   == set(range(32)) for part in (0, 1, 2))


def test_high_lag_unknown_kafka_commit_retries_without_duplicate_events(
    consumer_database, clean_consumer_data,
):
    _, source_id = _source(consumer_database)
    class BatchCommitFailsOnce(FakeConsumer):
        failed_batch = False

        def commit(self, offsets, timeout):
            if offsets[0].offset > 0 and not self.failed_batch:
                self.failed_batch = True
                self.commits.append(offsets)
                raise KafkaConsumerError("commit_failed")
            return super().commit(offsets, timeout)

    consumer = BatchCommitFailsOnce([
        KafkaAssignment("events", (0,)), *_batch_messages(0),
    ], high=1000)
    supervisor = _supervisor(consumer_database, consumer, _BatchMetadata())
    supervisor.start()
    try:
        _wait(lambda: consumer.committed_offsets.get(0) == 32, timeout=20)
    finally:
        assert supervisor.stop()
    assert [item[0].offset for item in consumer.commits] == [0, 32, 32]
    with consumer_database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(ProcessedKafkaRecord).where(
            ProcessedKafkaRecord.source_id == source_id
        )) == 32
        assert session.scalar(select(func.count()).select_from(ParsedLog).where(
            ParsedLog.source_id == source_id
        )) == 32


def test_topic_recreated_during_batch_prevents_kafka_commit(
    consumer_database, clean_consumer_data, monkeypatch,
):
    _source(consumer_database)
    metadata = _BatchMetadata()
    consumer = FakeConsumer([
        KafkaAssignment("events", (0,)), *_batch_messages(0),
    ], high=1000)
    original = DurableProcessingServiceImpl.process_batch

    def switch_after_durable_batch(service, source, records):
        result = original(service, source, records)
        metadata.identity = "recreated-topic-id"
        return result

    monkeypatch.setattr(DurableProcessingServiceImpl, "process_batch", switch_after_durable_batch)
    supervisor = _supervisor(consumer_database, consumer, metadata)
    supervisor.start()
    try:
        _wait(lambda: consumer.closed, timeout=20)
    finally:
        assert supervisor.stop()
    assert [item[0].offset for item in consumer.commits] == [0]
    assert consumer.committed_offsets == {0: 0}


def test_rebalance_discards_unconfirmed_batch_and_replays_once(
    consumer_database, clean_consumer_data,
):
    _, source_id = _source(consumer_database)
    consumer = FakeConsumer([
        KafkaAssignment("events", (0,)), *_batch_messages(0),
        KafkaRevocation("events", (0,)),
        KafkaAssignment("events", (0,)), *_batch_messages(0),
    ], high=1000)
    supervisor = _supervisor(consumer_database, consumer, _BatchMetadata())
    supervisor.start()
    try:
        _wait(lambda: consumer.committed_offsets.get(0) == 32, timeout=20)
    finally:
        assert supervisor.stop()
    assert consumer.unassigned >= 1
    with consumer_database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(ProcessedKafkaRecord).where(
            ProcessedKafkaRecord.source_id == source_id
        )) == 32


def test_shutdown_with_pending_batch_never_confirms_unfinished_work(
    consumer_database, clean_consumer_data, monkeypatch,
):
    _source(consumer_database)
    entered = threading.Event()
    release = threading.Event()
    original = DurableProcessingServiceImpl.process_batch

    def held_batch(service, source, records):
        entered.set()
        assert release.wait(5)
        return original(service, source, records)

    monkeypatch.setattr(DurableProcessingServiceImpl, "process_batch", held_batch)
    consumer = FakeConsumer([
        KafkaAssignment("events", (0,)), *_batch_messages(0),
    ], high=1000)
    supervisor = _supervisor(consumer_database, consumer, _BatchMetadata())
    supervisor.start()
    try:
        _wait(entered.is_set, timeout=10)
        stopped = []
        thread = threading.Thread(target=lambda: stopped.append(supervisor.stop()))
        thread.start()
        sleep(0.05)
        release.set()
        thread.join(10)
        assert stopped == [True]
    finally:
        release.set()
        if not supervisor._stop.is_set():
            supervisor.stop()
    assert [item[0].offset for item in consumer.commits] == [0]


class _PausedPrefetchConsumer(FakeConsumer):
    def __init__(self, events, **kwargs):
        super().__init__(events, **kwargs)
        self.paused_partitions = set()

    def pause(self, partitions):
        super().pause(partitions)
        self.paused_partitions.update(item.partition for item in partitions)

    def resume(self, partitions):
        self.paused_partitions.difference_update(item.partition for item in partitions)
        super().resume(partitions)

    def poll(self, timeout):
        with self.lock:
            paused = bool(self.events and isinstance(self.events[0], KafkaMessage)
                          and self.events[0].partition in self.paused_partitions)
        if paused:
            sleep(min(timeout, 0.005))
            return None
        return super().poll(timeout)


def test_buffered_offset_behind_durable_prefix_releases_paused_partition():
    from types import SimpleNamespace

    config = SimpleNamespace(source_id=uuid4(), topic_name="events")
    worker = _SourceWorker(config, None, None, None, None, 1, 0.02, 0.02)
    consumer = FakeConsumer([])
    worker.consumer = consumer
    worker.fast_mode = True
    worker.expected_offsets[0] = 196
    worker.buffered[0][99] = KafkaMessage("events", 0, 99, b"stale", RECEIVED_AT)
    worker.gap_paused.add(0)
    worker.fast_paused.add(0)

    assert worker._drain_buffered()
    assert worker.buffered == {}
    assert worker.gap_paused == set()
    assert worker.fast_paused == set()
    assert consumer.seeks == [KafkaPartition("events", 0, 196)]
    assert consumer.resumed == [(KafkaPartition("events", 0, 196),)]


def test_capacity_resume_seeks_only_after_discarded_message():
    from types import SimpleNamespace

    config = SimpleNamespace(source_id=uuid4(), topic_name="events")
    worker = _SourceWorker(config, None, None, None, None, 1, 0.02, 0.02)
    consumer = FakeConsumer([])
    worker.consumer = consumer
    worker.expected_offsets[0] = 32
    worker.fast_queues[0].extend(KafkaMessage("events", 0, offset, b"ok", RECEIVED_AT)
                                  for offset in range(32, 64))

    worker.fast_paused.add(0)
    worker._fast_resume(0)
    assert consumer.seeks == []
    assert consumer.resumed == [(KafkaPartition("events", 0, 64),)]

    worker.fast_paused.add(0)
    worker.fast_reseek.add(0)
    worker._fast_resume(0)
    assert consumer.seeks == [KafkaPartition("events", 0, 64)]
    assert worker.fast_reseek == set()


def test_batch_sparse_seek_ignores_stale_prefetch_then_reads_expected_offset(
    consumer_database, clean_consumer_data,
):
    _, source_id = _source(consumer_database)
    consumer = _PausedPrefetchConsumer([
        KafkaAssignment("events", (0,)), *_batch_messages(0),
        KafkaMessage("events", 0, 33, b"stale", RECEIVED_AT),
    ], high=1000, resume_events=[
        KafkaMessage("events", 0, 33, b"stale", RECEIVED_AT),
        KafkaMessage("events", 0, 32,
                     b'{"timestamp":"2026-03-02T11:59:00Z","log":"ok recovered"}', RECEIVED_AT),
    ])
    supervisor = _supervisor(consumer_database, consumer, _BatchMetadata())
    supervisor.start()
    try:
        _wait(lambda: consumer.committed_offsets.get(0) == 34, timeout=20)
    finally:
        assert supervisor.stop()
    with consumer_database.session_factory() as session:
        rows = list(session.scalars(select(ProcessedKafkaRecord).where(
            ProcessedKafkaRecord.source_id == source_id
        )))
        assert {row.kafka_offset for row in rows} == set(range(34))


def test_batch_sparse_seek_stops_real_missing_offset_after_bound(
    consumer_database, clean_consumer_data, monkeypatch,
):
    monkeypatch.setattr("app.services.implementations.consumers._FAST_SPARSE_SEEK_SECONDS", 0.1)
    _, source_id = _source(consumer_database)
    consumer = _PausedPrefetchConsumer([
        KafkaAssignment("events", (0,)), *_batch_messages(0),
        KafkaMessage("events", 0, 33, b"stale", RECEIVED_AT),
    ], high=1000, resume_events=[KafkaMessage("events", 0, 33, b"stale", RECEIVED_AT)])
    supervisor = _supervisor(consumer_database, consumer, _BatchMetadata())
    supervisor.start()
    try:
        _wait(lambda: bool(supervisor.diagnostic_snapshots().get(source_id, (None, (), (), False))[1]), timeout=20)
    finally:
        assert supervisor.stop()
    assert consumer.committed_offsets == {0: 32}
    with consumer_database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(ProcessedKafkaRecord).where(
            ProcessedKafkaRecord.source_id == source_id
        )) == 32


@pytest.mark.parametrize("failure", ["seek", "resume"])
def test_batch_sparse_recovery_retries_transient_position_error_without_false_gap(failure):
    from types import SimpleNamespace

    class UnstableConsumer(FakeConsumer):
        remaining = 1
        unavailable = False

        def seek(self, partition):
            self.seeks.append(partition)
            if failure == "seek" and self.remaining:
                self.remaining -= 1
                raise KafkaConsumerError("unavailable")

        def resume(self, partitions):
            self.resumed.append(partitions)
            if failure == "resume" and self.remaining:
                self.remaining -= 1
                raise KafkaConsumerError("unavailable")

        def watermarks(self, topic, partition, timeout):
            if self.unavailable:
                raise KafkaConsumerError("unavailable")
            return 0, 100

    config = SimpleNamespace(source_id=uuid4(), connection_id=uuid4(),
                             kafka_topic_identity="topic-id", topic_name="events")
    worker = _SourceWorker(config, None, None, None, None, 1, 0.01, 0.01)
    consumer = UnstableConsumer([])
    worker.consumer = consumer
    worker.fast_mode = True
    worker.expected_offsets[0] = 0
    worker.buffered[0][1] = KafkaMessage("events", 0, 1, b"later", RECEIVED_AT)
    worker.gap_paused.add(0)
    worker.fast_paused.add(0)
    worker._repository = lambda callback: callback(SimpleNamespace(known_gap_end=lambda *args: None), None)
    worker._topic_is_safe = lambda **kwargs: True

    assert worker._drain_buffered()
    assert worker.sparse_seek_pending == {}
    assert worker.fast_sparse_deadline == {}
    worker.gap_retry_due[0] = 0
    assert worker._drain_buffered()
    assert len(consumer.seeks) == 2
    assert worker.sparse_seek_pending == {0: 0}
    assert 0 in worker.fast_sparse_deadline

    worker._fast_message(KafkaMessage("events", 0, 1, b"later", RECEIVED_AT))
    assert 0 in worker.fast_sparse_deadline
    consumer.unavailable = True
    worker.fast_sparse_deadline[0] = monotonic() - 1
    worker._fast_tick()
    assert worker.stopped_partitions == {}
    assert worker.fast_sparse_deadline[0] > monotonic()
    worker._fast_message(KafkaMessage("events", 0, 0, b"expected", RECEIVED_AT))
    assert worker.sparse_seek_pending == {}
    assert worker.fast_sparse_deadline == {}
    assert [item.offset for item in worker.fast_queues[0]] == [0]


def test_batch_input_queue_limits_count_bytes_and_large_record():
    from types import SimpleNamespace

    config = SimpleNamespace(source_id=uuid4(), topic_name="events")
    worker = _SourceWorker(config, None, None, None, None, 1, 0.01, 0.01)
    consumer = FakeConsumer([])
    worker.consumer = consumer
    worker.fast_mode = True
    worker.expected_offsets[0] = 0
    for offset in range(129):
        worker._fast_message(KafkaMessage("events", 0, offset, b"x", RECEIVED_AT))
    assert len(worker.fast_queues[0]) == 128
    assert 0 in worker.fast_reseek
    assert 0 in worker.fast_paused

    other = _SourceWorker(config, None, None, None, None, 1, 0.01, 0.01)
    other.consumer = FakeConsumer([])
    other.fast_mode = True
    other.expected_offsets[0] = 0
    other._fast_message(KafkaMessage("events", 0, 0, b"x" * (600 * 1024), RECEIVED_AT))
    other._fast_message(KafkaMessage("events", 0, 1, b"x" * (600 * 1024), RECEIVED_AT))
    assert len(other.fast_queues[0]) == 1
    assert sum(len(item.value or b"") for item in other.fast_queues[0]) <= 1024 * 1024
    assert 0 in other.fast_reseek
    oversized = KafkaMessage("events", 0, 1, b"x" * (MAX_INGEST_RECORD_BYTES + 1), RECEIVED_AT)
    third = _SourceWorker(config, None, None, None, None, 1, 0.01, 0.01)
    third.consumer = FakeConsumer([])
    third.fast_mode = True
    third.expected_offsets[0] = 1
    third._fast_message(oversized)
    assert third.fast_queues[0][0].value == b""
    assert third.fast_queues[0][0].rejected_size == MAX_INGEST_RECORD_BYTES + 1

    many = _SourceWorker(config, None, None, None, None, 1, 0.01, 0.01)
    many.consumer = FakeConsumer([])
    many.fast_mode = True
    many.expected_offsets.update({partition: 0 for partition in range(10)})
    for partition in range(10):
        for offset in range(64):
            many._fast_message(KafkaMessage("events", partition, offset, b"x", RECEIVED_AT))
    many._fast_message(KafkaMessage("events", 0, 64, b"x", RECEIVED_AT))
    assert many._fast_owned() == (640, 640)
    assert 0 in many.fast_reseek

    byte_limited = _SourceWorker(config, None, None, None, None, 1, 0.01, 0.01)
    byte_limited.consumer = FakeConsumer([])
    byte_limited.fast_mode = True
    byte_limited.expected_offsets.update({partition: 0 for partition in range(9)})
    for partition in range(9):
        byte_limited._fast_message(KafkaMessage(
            "events", partition, 0, b"x" * MAX_INGEST_RECORD_BYTES, RECEIVED_AT,
        ))
    assert byte_limited._fast_owned() == (8, 8 * MAX_INGEST_RECORD_BYTES)
    assert 8 in byte_limited.fast_reseek


def test_failed_capacity_pause_replays_last_offset_without_new_input(
    consumer_database, clean_consumer_data, monkeypatch,
):
    from types import SimpleNamespace

    monkeypatch.setattr("app.services.implementations.consumers._FAST_BATCH_WAIT_SECONDS", 0.01)
    connection_id, source_id = _source(consumer_database)
    records = _batch_messages(0, 129)

    class PauseFailsOnce(FakeConsumer):
        failed = False

        def pause(self, partitions):
            if not self.failed:
                self.failed = True
                raise KafkaConsumerError("temporary_pause_failure")
            super().pause(partitions)

        def seek(self, partition):
            super().seek(partition)
            with self.lock:
                self.events = [records[partition.offset]]

    consumer = PauseFailsOnce([])
    config = SimpleNamespace(source_id=source_id, connection_id=connection_id,
                             kafka_topic_identity="topic-id", topic_name="events")
    worker = _SourceWorker(config, consumer_database.session_factory,
                           NormalizationEngine(PackagedEcsCatalog.load()),
                           None, None, 1, 0.01, 0.01)
    worker.consumer = consumer
    worker.fast_mode = True
    worker.expected_offsets[0] = 0
    worker._topic_is_safe = lambda **kwargs: True
    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(max_workers=1) as worker.fast_executor:
        for message in records:
            worker._fast_message(message)
        assert [item.offset for item in worker.fast_queues[0]] == list(range(128))
        assert worker.fast_reseek == {0}
        assert worker.fast_paused == {0}
        assert consumer.seeks == []
        worker._fast_tick()
        assert consumer.seeks == [KafkaPartition("events", 0, 128)]
        assert consumer.resumed == [(KafkaPartition("events", 0, 128),)]
        replayed = consumer.poll(0)
        assert replayed == records[128]
        worker._fast_message(replayed)
        _wait(lambda: _tick_until_committed(worker, consumer, 129), timeout=20)
    worker.fast_executor = None
    assert consumer.committed_offsets == {0: 129}
    assert [item[0].offset for item in consumer.commits] == [64, 128, 129]
    with consumer_database.session_factory() as session:
        rows = list(session.scalars(select(ProcessedKafkaRecord).where(
            ProcessedKafkaRecord.source_id == source_id
        )))
        assert {row.kafka_offset for row in rows} == set(range(129))
        assert session.scalar(select(func.count()).select_from(ParsedLog).where(
            ParsedLog.source_id == source_id
        )) == 129


def _tick_until_committed(worker, consumer, offset):
    worker._fast_tick()
    return consumer.committed_offsets.get(0) == offset


@pytest.mark.parametrize("count,payload_size", [(1100, 8192), (80, 128 * 1024)])
def test_blocked_prefetch_has_global_count_and_byte_cap_then_replays(count, payload_size):
    from types import SimpleNamespace

    config = SimpleNamespace(source_id=uuid4(), connection_id=uuid4(), topic_name="events")
    worker = _SourceWorker(config, None, None, None, None, 1, 0.01, 0.01)
    consumer = FakeConsumer([])
    worker.consumer = consumer
    worker.expected_offsets[0] = 0
    worker.blocked[0] = (KafkaPartition("events", 0, 0), "commit", 0)
    records = [KafkaMessage("events", 0, offset, b"x" * payload_size, RECEIVED_AT)
               for offset in range(1, count + 1)]
    for message in records:
        worker._handle_message(message)
        owned_count, owned_bytes = worker._fast_owned()
        assert owned_count <= 640
        assert owned_bytes <= 8 * 1024 * 1024
    assert worker.buffer_reseek == {0}
    assert worker.gap_paused == {0}
    assert worker.buffered[0] == {}
    assert consumer.commits == []

    del worker.blocked[0]
    worker._set_expected_offset(0, 1)
    assert worker._drain_buffered()
    assert consumer.seeks[-1] == KafkaPartition("events", 0, 1)
    assert consumer.resumed[-1] == (KafkaPartition("events", 0, 1),)
    assert worker.buffer_reseek == set()
    processed = []

    def process(message):
        processed.append(message.offset)
        consumer.commit((KafkaPartition("events", 0, message.offset + 1),), 1)
        worker._set_expected_offset(0, message.offset + 1)

    worker._process = process
    for message in records:
        worker._handle_message(message)
    assert processed == list(range(1, count + 1))
    assert consumer.committed_offsets == {0: count + 1}


@pytest.mark.parametrize("failure", ["seek", "resume"])
def test_bounded_buffer_retries_failed_position_without_committing(failure, monkeypatch):
    from types import SimpleNamespace

    monkeypatch.setattr("app.services.implementations.consumers._FAST_SOURCE_MESSAGE_LIMIT", 1)

    class PositionFailsOnce(FakeConsumer):
        remaining = 1

        def seek(self, partition):
            super().seek(partition)
            if failure == "seek" and self.remaining:
                self.remaining -= 1
                raise KafkaConsumerError("temporary_seek_failure")

        def resume(self, partitions):
            super().resume(partitions)
            if failure == "resume" and self.remaining:
                self.remaining -= 1
                raise KafkaConsumerError("temporary_resume_failure")

    config = SimpleNamespace(source_id=uuid4(), connection_id=uuid4(), topic_name="events")
    worker = _SourceWorker(config, None, None, None, None, 1, 0.01, 0.01)
    consumer = PositionFailsOnce([])
    worker.consumer = consumer
    worker.expected_offsets[0] = 0
    worker.blocked[0] = (KafkaPartition("events", 0, 0), "commit", 0)
    worker._handle_message(KafkaMessage("events", 0, 1, b"later", RECEIVED_AT))
    worker._handle_message(KafkaMessage("events", 0, 2, b"later", RECEIVED_AT))
    assert worker.buffer_reseek == {0}
    del worker.blocked[0]
    worker._set_expected_offset(0, 1)
    assert worker._drain_buffered()
    assert worker.buffer_reseek == {0}
    assert consumer.commits == []
    worker.gap_retry_due[0] = 0
    assert worker._drain_buffered()
    assert worker.buffer_reseek == set()
    assert consumer.seeks[-1] == KafkaPartition("events", 0, 1)
    assert consumer.commits == []


def test_newly_blocked_partition_keeps_only_coordinates(monkeypatch):
    from types import SimpleNamespace

    monkeypatch.setattr("app.services.implementations.consumers._FAST_SOURCE_MESSAGE_LIMIT", 2)
    config = SimpleNamespace(source_id=uuid4(), connection_id=uuid4(), topic_name="events")
    worker = _SourceWorker(config, None, None, None, None, 1, 0.01, 0.01)
    consumer = FakeConsumer([])
    worker.consumer = consumer
    worker.expected_offsets.update({0: 0, 1: 0, 2: 0})
    worker.buffered[1][1] = KafkaMessage("events", 1, 1, b"one", RECEIVED_AT)
    worker.buffered[2][1] = KafkaMessage("events", 2, 1, b"two", RECEIVED_AT)

    worker._block(KafkaMessage("events", 0, 0, b"blocked", RECEIVED_AT), "process")

    assert worker._fast_owned()[0] == 2
    assert worker.buffer_reseek == set()
    assert worker.blocked[0][0] == KafkaPartition("events", 0, 0)
    assert consumer.commits == []


def test_many_large_blocked_partitions_replay_after_pause_and_position_failures(
    consumer_database, clean_consumer_data,
):
    from types import SimpleNamespace

    class UnstableConsumer(FakeConsumer):
        fail_pause = True
        fail_seek = True
        fail_resume = True

        def pause(self, partitions):
            if partitions[0].partition == 0 and self.fail_pause:
                self.fail_pause = False
                raise KafkaConsumerError("temporary_pause_failure")
            super().pause(partitions)

        def seek(self, partition):
            super().seek(partition)
            if partition.partition == 0 and self.fail_seek:
                self.fail_seek = False
                raise KafkaConsumerError("temporary_seek_failure")

        def resume(self, partitions):
            super().resume(partitions)
            if partitions[0].partition == 1 and self.fail_resume:
                self.fail_resume = False
                raise KafkaConsumerError("temporary_resume_failure")

    connection_id, source_id = _source(consumer_database)
    config = SimpleNamespace(source_id=source_id, connection_id=connection_id,
                             kafka_topic_identity="topic-id", topic_name="events")
    worker = _SourceWorker(config, consumer_database.session_factory,
                           NormalizationEngine(PackagedEcsCatalog.load()),
                           None, None, 1, 0.01, 0.01)
    consumer = UnstableConsumer([])
    worker.consumer = consumer
    worker.expected_offsets.update({part: 0 for part in range(9)})
    worker._topic_is_safe = lambda **kwargs: True
    records = [KafkaMessage("events", part, 0, b"x" * MAX_INGEST_RECORD_BYTES, RECEIVED_AT)
               for part in range(9)]

    for message in records:
        worker._block(message, "process")
        assert worker._fast_owned() == (0, 0)
        assert all(isinstance(item[0], KafkaPartition) for item in worker.blocked.values())
    assert len(worker.blocked) == 9
    assert consumer.commits == []

    for part, (marker, action, _) in tuple(worker.blocked.items()):
        worker.blocked[part] = (marker, action, 0)
    worker._retry_blocked()
    assert set(worker.blocked) == {0, 1}
    worker._handle_message(records[2])
    assert consumer.committed_offsets == {2: 1}

    for part, (marker, action, _) in tuple(worker.blocked.items()):
        worker.blocked[part] = (marker, action, 0)
    worker._retry_blocked()
    assert worker.blocked == {}
    for part in (0, 1, 3, 4, 5, 6, 7, 8):
        worker._handle_message(records[part])
    for message in records:
        worker._handle_message(message)
    assert consumer.committed_offsets == {part: 1 for part in range(9)}
    assert sorted((item[0].partition, item[0].offset) for item in consumer.commits) == [
        (part, 1) for part in range(9)
    ]
    with consumer_database.session_factory() as session:
        rows = list(session.scalars(select(ProcessedKafkaRecord).where(
            ProcessedKafkaRecord.source_id == source_id
        )))
        assert {(row.kafka_partition, row.kafka_offset) for row in rows} == {
            (part, 0) for part in range(9)
        }
        assert all(row.result_status == "failed" for row in rows)
        errors = list(session.scalars(select(ProcessingError).where(
            ProcessingError.source_id == source_id
        )))
        assert len(errors) == 9
        assert all(len(error.raw_payload) == MAX_INGEST_RECORD_BYTES for error in errors)


def test_blocked_partition_count_above_message_cap_keeps_only_positions():
    from types import SimpleNamespace

    config = SimpleNamespace(source_id=uuid4(), connection_id=uuid4(), topic_name="events")
    worker = _SourceWorker(config, None, None, None, None, 1, 0.01, 0.01)
    consumer = FakeConsumer([])
    worker.consumer = consumer
    worker.expected_offsets.update({part: 0 for part in range(641)})
    for part in range(641):
        worker._block(KafkaMessage("events", part, 0, b"x", RECEIVED_AT), "process")
        assert worker._fast_owned() == (0, 0)
    assert len(worker.blocked) == 641
    assert consumer.commits == []
    for part, (marker, action, _) in tuple(worker.blocked.items()):
        worker.blocked[part] = (marker, action, 0)
    worker._retry_blocked()
    assert worker.blocked == {}
    assert {item.partition for item in consumer.seeks} == set(range(641))
    assert consumer.commits == []


def test_bounded_normal_buffer_replays_durable_prefix_before_kafka_commit(
    consumer_database, clean_consumer_data, monkeypatch,
):
    from types import SimpleNamespace

    monkeypatch.setattr("app.services.implementations.consumers._FAST_SOURCE_MESSAGE_LIMIT", 3)
    connection_id, source_id = _source(consumer_database)
    config = SimpleNamespace(source_id=source_id, connection_id=connection_id,
                             kafka_topic_identity="topic-id", topic_name="events")
    worker = _SourceWorker(config, consumer_database.session_factory,
                           NormalizationEngine(PackagedEcsCatalog.load()),
                           None, None, 1, 0.01, 0.01)
    consumer = FakeConsumer([])
    worker.consumer = consumer
    worker.expected_offsets[0] = 0
    worker._topic_is_safe = lambda **kwargs: True
    records = _batch_messages(0, 6)

    worker._block(records[0], "process")
    for message in records[1:]:
        worker._handle_message(message)
        assert worker._fast_owned()[0] <= 3
    assert worker.buffer_reseek == {0}
    assert consumer.commits == []

    worker.blocked[0] = (KafkaPartition("events", 0, 0), "process", 0)
    worker._retry_blocked()
    assert worker.blocked == {}
    assert worker._drain_buffered()
    assert consumer.seeks[-1] == KafkaPartition("events", 0, 0)
    for message in records:
        worker._handle_message(message)
    assert [item[0].offset for item in consumer.commits] == list(range(1, 7))
    assert worker.expected_offsets[0] == 6
    with consumer_database.session_factory() as session:
        rows = list(session.scalars(select(ProcessedKafkaRecord).where(
            ProcessedKafkaRecord.source_id == source_id
        )))
        assert {row.kafka_offset for row in rows} == set(range(6))
        assert session.scalar(select(func.count()).select_from(ParsedLog).where(
            ParsedLog.source_id == source_id
        )) == 6


def test_batch_seek_failure_then_retention_gap_is_recorded_before_recovery():
    from types import SimpleNamespace

    class Consumer(FakeConsumer):
        fail_seek = True

        def seek(self, partition):
            self.seeks.append(partition)
            if self.fail_seek:
                self.fail_seek = False
                raise KafkaConsumerError("unavailable")

    gaps = []

    class Repository:
        def known_gap_end(self, *args):
            return None

        def record_retention_gap(self, source_id, topic_id, partition, start, end):
            gaps.append((partition, start, end))
            return True

    config = SimpleNamespace(source_id=uuid4(), connection_id=uuid4(),
                             kafka_topic_identity="topic-id", topic_name="events")
    worker = _SourceWorker(config, None, None, None, None, 1, 0.01, 0.01)
    consumer = Consumer([], low=0, high=100)
    worker.consumer = consumer
    worker.fast_mode = True
    worker.expected_offsets[0] = 0
    worker.buffered[0][2] = KafkaMessage("events", 0, 2, b"later", RECEIVED_AT)
    worker.gap_paused.add(0)
    worker.fast_paused.add(0)
    worker._repository = lambda callback: callback(Repository(), None)

    assert worker._drain_buffered()
    assert worker.sparse_seek_pending == {}
    consumer.low = 1
    worker.gap_retry_due[0] = 0
    assert worker._drain_buffered()
    assert gaps == [(0, 0, 1)]
    assert consumer.seeks == [KafkaPartition("events", 0, 0),
                              KafkaPartition("events", 0, 1)]
    assert worker.expected_offsets[0] == 1
    assert worker.stopped_partitions == {}
    worker._fast_message(KafkaMessage("events", 0, 1, b"recovered", RECEIVED_AT))
    assert [item.offset for item in worker.fast_queues[0]] == [1]


def test_batch_rejected_middle_record_commits_prefix_and_restart_has_no_duplicates(
    consumer_database, clean_consumer_data,
):
    _, source_id = _source(consumer_database)
    messages = [
        KafkaMessage("events", 0, 0,
                     b'{"timestamp":"2026-03-02T11:59:00Z","log":"ok first"}', RECEIVED_AT),
        KafkaMessage("events", 0, 1, b"", RECEIVED_AT, MAX_INGEST_RECORD_BYTES + 1),
        KafkaMessage("events", 0, 2,
                     b'{"timestamp":"2026-03-02T11:59:00Z","log":"ok last"}', RECEIVED_AT),
    ]
    first = FakeConsumer([KafkaAssignment("events", (0,)), *messages], high=1000)
    supervisor = _supervisor(consumer_database, first, _BatchMetadata())
    supervisor.start()
    try:
        _wait(lambda: first.committed_offsets.get(0) == 3, timeout=20)
    finally:
        assert supervisor.stop()
    replay = FakeConsumer([KafkaAssignment("events", (0,)), *messages],
                          committed={0: 0}, high=1000)
    supervisor = _supervisor(consumer_database, replay, _BatchMetadata())
    supervisor.start()
    try:
        _wait(lambda: replay.committed_offsets.get(0) == 3, timeout=20)
    finally:
        assert supervisor.stop()
    with consumer_database.session_factory() as session:
        rows = list(session.scalars(select(ProcessedKafkaRecord).where(
            ProcessedKafkaRecord.source_id == source_id
        ).order_by(ProcessedKafkaRecord.kafka_offset)))
        events = list(session.scalars(select(ParsedLog).where(ParsedLog.source_id == source_id)))
        errors = list(session.scalars(select(ProcessingError).where(
            ProcessingError.source_id == source_id)))
    assert [row.kafka_offset for row in rows] == [0, 1, 2]
    assert [row.result_status for row in rows] == ["complete", "failed", "complete"]
    assert len(events) == 2 and len(errors) == 1
    assert errors[0].diagnostics == [{"code": "payload_too_large"}]
