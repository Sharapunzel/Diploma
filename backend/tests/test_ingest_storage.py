"""Storage may already cover committed PostgreSQL rows beyond a Kafka checkpoint."""

from datetime import UTC, datetime, timedelta
from uuid import uuid4

from sqlalchemy import select
from test_managed_agent_fix52 import _bound_source

from app.adapters.event_archive_files import ArchiveFileStore
from app.models import (
    EventArchiveEvent,
    KafkaCheckpoint,
    ManagedAgent,
    ParsedLog,
    ProcessedKafkaRecord,
    ProcessingError,
    SourceStorageTally,
    SourceTelemetryHour,
    SourceTelemetryMinute,
    SourceTelemetryState,
)
from app.repositories.protocols.processing import AgentDeliveryIdentity
from app.repositories.sqlalchemy.event_archive import SqlAlchemyEventArchiveRepository
from app.repositories.sqlalchemy.parsed_logs import SqlAlchemyParsedLogRepository
from app.repositories.sqlalchemy.processing import SqlAlchemyProcessingRepository
from app.repositories.sqlalchemy.telemetry import (
    SqlAlchemyTelemetryRepository,
    increment_storage_tally,
)
from app.services.implementations import ingest_telemetry
from app.services.implementations.event_archive import EventArchiveServiceImpl
from app.services.implementations.event_archive_deletion import EventArchiveDeletionServiceImpl
from app.services.implementations.ingest_telemetry import (
    IngestTelemetryCollector,
    IngestTelemetryReadService,
)

START = datetime(2026, 12, 17, 11, 59, 58, tzinfo=UTC)
EVENT_TIME = START - timedelta(minutes=10)


def _active_source(session):
    _, agent_id, _, entry, source, normalizer = _bound_source(session)
    entry.state = "active"
    source.is_enabled = True
    source.kafka_topic_identity = "storage-generation"
    agent = session.get(ManagedAgent, agent_id)
    agent.last_report_at = agent.last_observations_received_at = START
    agent.observations = {
        "observed_at": START.isoformat(), "service": "running",
        "sources": [{"source_id": str(entry.id), "status": "active",
                     "process_running": True, "queue_bytes": 64}],
    }
    return agent_id, source, normalizer


def _save(session, agent_id, source, normalizer, offset, status="complete", *,
          duplicate=None, partition=0):
    repository = SqlAlchemyProcessingRepository(session)
    record = ProcessedKafkaRecord(
        id=uuid4(), connection_id=source.connection_id, connection_identity=source.connection_id,
        source_id=source.id, normalizer_id=normalizer.id, kafka_topic=source.topic_name,
        kafka_topic_identity=source.kafka_topic_identity, kafka_partition=partition,
        kafka_offset=offset, result_status=status, duplicate_of_id=duplicate,
        backend_received_at=START, backend_processed_at=START,
    )
    if duplicate is not None:
        assert repository.store_duplicate(record)
        return record
    delivery = AgentDeliveryIdentity(agent_id, source.id, uuid4())
    values = {
        "source_id": source.id, "source_identity": source.id,
        "connection_id": source.connection_id, "normalizer_id": normalizer.id,
        "normalizer_version": 1, "normalizer_name": normalizer.name,
        "source_name": source.name, "connection_name": "managed",
        "kafka_topic": source.topic_name, "kafka_partition": partition, "kafka_offset": offset,
        "fluent_bit_collected_at": START, "backend_received_at": START, "backend_processed_at": START,
    }
    if status == "failed":
        error = ProcessingError(
            **values, raw_payload=b"bad", stage="normalization",
            diagnostics=[{"code": "mapping_failed"}],
        )
        assert repository.store_error(record, error, delivery)
    else:
        event = ParsedLog(
            **values, deduplication_key=str(record.id), raw=f"record {offset}",
            ecs_data={"@timestamp": (EVENT_TIME + timedelta(seconds=offset)).isoformat()},
            normalization_status=status, normalization_diagnostics=[],
        )
        assert repository.store_event(record, event, delivery)
    return record


def _observe(session, monkeypatch, agent_id, source, now, committed, high, *, additional=()):
    # agent() reads the wall clock internally, unlike source() and collect_one().
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz)

    monkeypatch.setattr(ingest_telemetry, "datetime", Clock)
    positions = ((committed, high), *additional)
    session.add(KafkaCheckpoint(
        source_identity=source.id, topic_identity=source.kafka_topic_identity,
        partitions={str(index): {"low": 0, "high": end, "committed": start}
                    for index, (start, end) in enumerate(positions)},
        worker_instance=agent_id, observed_at=now,
    ))
    session.commit()
    repository = SqlAlchemyTelemetryRepository(session)
    assert IngestTelemetryCollector(repository).collect_one(now)
    session.expire_all()
    read = IngestTelemetryReadService(repository)
    card = read.source(source.id, now)
    assert read.agent(agent_id, 25, 0)["sources"] == [card]
    state = session.get(SourceTelemetryState, source.id)
    assert state.current["storage"] == card["storage"]
    assert state.current["processing"] == card["processing"]
    assert state.current["pending"] == card["pending"]
    assert card["pending"]["state"] == "known"
    assert card["pending"]["value"] == sum(end - start for start, end in positions)
    assert card["input_state"] == "active"
    assert card["agent"]["state"] == "known"
    assert card["agent"]["value"]["queue_bytes"]["value"] == 64
    return card


def _counts(card):
    storage = card["storage"]
    assert storage["state"] == "known", storage
    return tuple(storage["value"][key] for key in (
        "unique_available_events", "hot_copies", "archived_copies",
        "released_hot_copies", "unarchived_events",
    ))


def test_archive_copied_three_before_confirmation_across_hour(
    isolated_migration_database, monkeypatch,
):
    _, database = isolated_migration_database
    with database.session_factory() as session:
        agent_id, source, normalizer = _active_source(session)
        for offset in range(3):
            _save(session, agent_id, source, normalizer, offset)
        increment_storage_tally(session, source.id, copied_events=3)
        later = START + timedelta(seconds=5)
        first = _observe(session, monkeypatch, agent_id, source, START, 1, 3)
        final = _observe(session, monkeypatch, agent_id, source, later, 3, 3)
        # A late result can change a graph delta, never a previous storage sample.
        for stamp, card, count in ((START, first, 1), (later, final, 3)):
            assert card["processing"]["state"] == "known"
            assert card["processing"]["value"]["totals"]["complete"] == count
            minute = stamp.replace(second=0)
            hour = minute.replace(minute=0)
            point = session.get(SourceTelemetryMinute, (source.id, minute)).values
            summary = session.get(SourceTelemetryHour, (source.id, hour)).values
            assert point["storage"] == summary["storage_end"] == card["storage"]
            assert point["pending"] == summary["pending_end"] == card["pending"]
            assert point["processing"] == card["processing"]
        assert _counts(final) == (3, 3, 3, 0, 0)
        assert _counts(first) == (3, 3, 3, 0, 0)


def _check_physical_counts(session, source_id, card, released):
    hot = set(session.scalars(select(ParsedLog.id).where(ParsedLog.source_identity == source_id)))
    archive = set(session.scalars(select(EventArchiveEvent.event_id).where(
        EventArchiveEvent.source_identity == source_id)))
    assert _counts(card) == (
        len(hot | archive), len(hot), len(archive), released, len(hot - archive),
    )


def test_storage_follows_real_copy_release_delete_and_delivery_replay(
    isolated_migration_database, monkeypatch, tmp_path,
):
    _, database = isolated_migration_database
    with database.session_factory() as session, database.session_factory() as writer:
        agent_id, source, normalizer = _active_source(session)
        first = _save(session, agent_id, source, normalizer, 0)
        session.commit()
        repository = SqlAlchemyEventArchiveRepository(writer)
        files = ArchiveFileStore(tmp_path)
        archive = EventArchiveServiceImpl(repository, files, allow_release=True)
        assert archive.archive_next_page(source.id) == 1
        _save(session, agent_id, source, normalizer, 1, "partial")
        _save(session, agent_id, source, normalizer, 2, duplicate=first.id)
        _save(session, agent_id, source, normalizer, 3, "failed")
        _save(session, agent_id, source, normalizer, 4)
        _save(session, agent_id, source, normalizer, 5)

        # A small archive is plausible even if storage is incorrectly capped at
        # the checkpoint. Two more committed rows are beyond its sampled high.
        early = _observe(session, monkeypatch, agent_id, source, START, 2, 4)
        assert early["processing"]["value"]["totals"] == {"complete": 1, "partial": 1}
        assert _counts(early) == (4, 4, 1, 0, 3)
        _check_physical_counts(session, source.id, early, 0)

        # Keep the old ORM instance alive while a separate archiver commits.
        cached = session.get(SourceStorageTally, source.id)
        assert archive.archive_next_page(source.id) == 3
        assert archive.release_hot(source.id) == 4
        assert cached.copied_events == 1 and cached.released_hot == 0
        released = _observe(session, monkeypatch, agent_id, source, START + timedelta(seconds=5), 4, 6)
        assert released["processing"]["value"]["totals"] == {
            "complete": 1, "partial": 1, "failed": 1,
        }
        assert released["processing"]["value"]["reasons"] == {"mapping_failed": 1}
        assert _counts(released) == (4, 0, 4, 4, 0)
        _check_physical_counts(session, source.id, released, 4)

        deletion = EventArchiveDeletionServiceImpl(repository, files)
        preview = deletion.preview(source.id, EVENT_TIME, EVENT_TIME + timedelta(milliseconds=500))
        assert preview.event_count == preview.archive_only_count == 1
        assert deletion.confirm(uuid4(), "storage-delete", preview).status == "completed"
        _save(session, agent_id, source, normalizer, 6)
        mixed = _observe(session, monkeypatch, agent_id, source, START + timedelta(seconds=10), 6, 7)
        # Historical releases now outnumber the remaining archive locators.
        assert _counts(mixed) == (4, 1, 3, 4, 1)
        _check_physical_counts(session, source.id, mixed, 4)

        hot = writer.scalars(select(ParsedLog).where(ParsedLog.source_id == source.id)).one()
        SqlAlchemyParsedLogRepository(writer).delete(hot)
        writer.commit()
        final = _observe(session, monkeypatch, agent_id, source, START + timedelta(seconds=15), 7, 7)
        assert final["processing"]["value"]["totals"] == {
            "complete": 4, "partial": 1, "failed": 1,
        }
        assert _counts(final) == (3, 0, 3, 4, 0)
        _check_physical_counts(session, source.id, final, 4)


def test_storage_recovers_after_bounded_tail_without_hiding_processing(
    isolated_migration_database, monkeypatch,
):
    _, database = isolated_migration_database
    monkeypatch.setattr(ingest_telemetry, "MAX_SOURCE_OFFSETS_PER_PASS", 3)
    with database.session_factory() as session:
        agent_id, source, normalizer = _active_source(session)
        for offset in range(4):
            _save(session, agent_id, source, normalizer, offset)
        increment_storage_tally(session, source.id, copied_events=1)
        first = _observe(session, monkeypatch, agent_id, source, START, 1, 4)
        assert first["processing"]["state"] == "known"
        assert first["processing"]["value"]["totals"]["complete"] == 1
        assert first["storage"]["state"] == "unknown"
        assert first["storage"]["reason"] and first["storage"]["value"] is None

        for step in (1, 2):
            card = _observe(session, monkeypatch, agent_id, source,
                            START + timedelta(seconds=5 * step), step + 1, 4)
            assert card["processing"]["state"] == "known"
            assert card["processing"]["value"]["totals"]["complete"] == step + 1
            if step == 1:  # Both remaining rows fill the remaining read budget exactly.
                assert card["storage"]["state"] == "unknown"
        assert card["pending"]["value"] == 1
        assert _counts(card) == (4, 4, 1, 0, 3)
        previous = START.replace(second=0)
        assert session.get(SourceTelemetryMinute, (source.id, previous)).values[
            "storage"] == first["storage"]
        assert session.get(SourceTelemetryHour, (source.id, previous.replace(minute=0))).values[
            "storage_end"] == first["storage"]


def test_storage_requires_all_partitions_contiguous_rows_and_consistent_tally(
    isolated_migration_database, monkeypatch,
):
    _, database = isolated_migration_database
    with database.session_factory() as session:
        agent_id, source, normalizer = _active_source(session)
        _save(session, agent_id, source, normalizer, 0)
        _save(session, agent_id, source, normalizer, 1, partition=1)
        for step, partitions in enumerate(((), ((0, 2),))):
            # First the entire second partition is absent from the sample.
            # Then it is covered, but its offset 0 is missing from storage.
            card = _observe(session, monkeypatch, agent_id, source,
                            START + timedelta(seconds=5 * step), 1, 1, additional=partitions)
            assert card["processing"]["state"] == "known"
            assert card["processing"]["value"]["totals"] == {"complete": 1}
            assert card["storage"]["state"] == "unknown"
            assert card["storage"]["reason"] == "storage_coverage_incomplete"
            assert card["storage"]["value"] is None

        _save(session, agent_id, source, normalizer, 0, "partial", partition=1)
        increment_storage_tally(session, source.id, copied_events=4)
        ambiguous = _observe(session, monkeypatch, agent_id, source,
                             START + timedelta(seconds=10), 1, 1, additional=((1, 2),))
        assert ambiguous["storage"]["state"] == "unknown"
        assert ambiguous["storage"]["reason"] == "storage_tally_inconsistent"
        assert ambiguous["storage"]["value"] is None
        increment_storage_tally(session, source.id, copied_events=-1)
        restored = _observe(session, monkeypatch, agent_id, source,
                            START + timedelta(seconds=15), 1, 1, additional=((1, 2),))
        assert restored["processing"]["value"]["totals"] == {"complete": 1, "partial": 1}
        assert _counts(restored) == (3, 3, 3, 0, 0)
