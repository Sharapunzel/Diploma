"""Archive copy/read/delete against an isolated migrated PostgreSQL database."""

import json
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from fastapi import Response
from sqlalchemy import create_engine, func, select, text, update
from sqlalchemy.engine import make_url

from app.adapters.event_archive_files import ArchiveFileError, ArchiveFileStore
from app.aggregation.event_time import OperationBudget
from app.aggregation.field_catalog import FieldCatalogLimits
from app.aggregation.rules import Limits
from app.api.v1.endpoints.events import (
    archive_deletion_status,
    confirm_archive_deletion,
    delete_local_event,
    get_event,
    preview_archive_deletion,
    search_events,
)
from app.core.errors import DomainError
from app.db import Database
from app.ecs import PackagedEcsCatalog
from app.event_archive_worker import ArchiveCycleCursors, run_archive_cycle
from app.models import (
    Aggregate,
    AggregateSchedule,
    AggregateWindowAttempt,
    EventArchiveEvent,
    EventArchiveFailure,
    EventArchiveTombstone,
    KafkaConnection,
    ParsedLog,
    ProcessedKafkaRecord,
    Source,
    SourceStorageTally,
)
from app.repositories.sqlalchemy import SqlAlchemyUnitOfWork
from app.repositories.sqlalchemy.aggregates import SqlAlchemyAggregateRepository
from app.repositories.sqlalchemy.event_archive import SqlAlchemyEventArchiveRepository
from app.repositories.sqlalchemy.events import SqlAlchemyEventQueryRepository
from app.repositories.sqlalchemy.parsed_logs import SqlAlchemyParsedLogRepository
from app.repositories.sqlalchemy.processing import SqlAlchemyProcessingRepository
from app.schemas.event_archive_deletion import ArchiveConfirmRequest, ArchiveRangeRequest
from app.schemas.events import EventSearchRequest
from app.schemas.parsed_logs import ParsedLogBulkDeleteRequest, ParsedLogSearchRequest
from app.services.implementations.aggregate_snapshot import AggregateSnapshotService
from app.services.implementations.cursor import SignedParsedLogCursorCodec
from app.services.implementations.event_archive import EventArchiveServiceImpl
from app.services.implementations.event_archive_deletion import EventArchiveDeletionServiceImpl
from app.services.implementations.event_deletion import LocalEventDeletionService
from app.services.implementations.events import EventQueryServiceImpl, PostgreSqlEventQueryProvider
from app.services.implementations.parsed_logs import ParsedLogServiceImpl


@pytest.fixture(scope="module", autouse=True)
def migrated():
    base = make_url(os.environ["TEST_DATABASE_URL"])
    name = f"diploma_test_archive_{uuid4().hex[:12]}"
    admin = create_engine(base.set(database="postgres"), isolation_level="AUTOCOMMIT")
    try:
        with admin.connect() as connection:
            connection.execute(text(f'CREATE DATABASE "{name}"'))
        database_url = base.set(database=name).render_as_string(hide_password=False)
        env = {**os.environ, "DATABASE_URL": database_url}
        env.pop("DATABASE_URL_FILE", None)
        subprocess.run([sys.executable, "-B", "-m", "alembic", "upgrade", "head"],
                       env=env, check=True)
        yield database_url
    finally:
        with admin.connect() as connection:
            connection.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        admin.dispose()


@pytest.fixture
def context(migrated, tmp_path):
    database = Database(migrated)
    assert database.engine.url.database != "diploma_db"
    source_id, connection_id = uuid4(), uuid4()
    with database.session_factory.begin() as session:
        session.add(KafkaConnection(id=connection_id, name=str(connection_id),
                                    bootstrap_servers=["kafka:9092"], cluster_identity=str(connection_id)))
        session.flush()
        session.add(Source(id=source_id, connection_id=connection_id, name="Archive test",
                           topic_name=str(source_id), is_enabled=True))
    try:
        yield database, source_id, connection_id, tmp_path
    finally:
        database.dispose()


def write_event(context, stamp: datetime | None, *, raw="synthetic", action="login",
                network_bytes=42, source_ip="192.0.2.10", extra_ecs=None) -> UUID:
    database, source_id, connection_id, _ = context
    event_id = uuid4()
    now = datetime.now(UTC)
    offset = int(event_id.int % 100000000000)
    with database.session_factory.begin() as session:
        record = ProcessedKafkaRecord(
            id=uuid4(), connection_id=connection_id, connection_identity=connection_id,
            kafka_topic_identity="archive-generation", source_id=source_id,
            normalizer_id=None, kafka_topic=str(source_id), kafka_partition=0,
            kafka_offset=offset, result_status="complete", backend_received_at=now,
            backend_processed_at=now,
        )
        event = ParsedLog(
            id=event_id, source_id=source_id, connection_id=connection_id,
            normalizer_version=1, normalizer_name="archive", source_name="Archive test",
            connection_name="archive", kafka_topic=str(source_id), kafka_partition=0,
            kafka_offset=offset, deduplication_key=str(event_id),
            fluent_bit_collected_at=now, backend_received_at=now, backend_processed_at=now,
            raw=raw, ecs_data={"@timestamp": stamp.isoformat() if stamp else "broken",
                               "event": {"action": action,
                                         "created": stamp.isoformat() if stamp else "broken"},
                               "network": {"bytes": network_bytes},
                               "source": {"ip": source_ip},
                               "process": {"entry_leader": {"same_as_process": True}},
                               "tags": ["alpha", "beta"], **(extra_ecs or {})},
            normalization_status="complete", normalization_diagnostics=[],
        )
        assert SqlAlchemyProcessingRepository(session).store_event(record, event)
    return event_id


def services(context, *, allow_release=False):
    database, _, _, root = context
    session = database.session_factory()
    archive_repo = SqlAlchemyEventArchiveRepository(session)
    archive = EventArchiveServiceImpl(archive_repo, ArchiveFileStore(root), allow_release=allow_release)
    archive.files.fault = lambda point: archive.fault(point)
    events = PostgreSqlEventQueryProvider(
        SqlAlchemyEventQueryRepository(session), PackagedEcsCatalog.load(), "archive-test-secret",
        archive,
    )
    deletion = EventArchiveDeletionServiceImpl(archive_repo, ArchiveFileStore(root))
    return session, archive, events, deletion


def bulk_service(session):
    return ParsedLogServiceImpl(
        SqlAlchemyParsedLogRepository(session), SqlAlchemyUnitOfWork(session),
        PackagedEcsCatalog.load(), SignedParsedLogCursorCodec("archive-test-secret"),
        SqlAlchemyEventArchiveRepository(session),
    )


def copy_all(archive, source_id):
    for _ in range(10):
        count = archive.archive_next_page(source_id)
        if count == 0:
            break
    return archive.repository.session.scalar(select(func.count()).select_from(
        EventArchiveEvent).where(EventArchiveEvent.source_identity == source_id))


def test_copy_page_batches_more_than_sixteen_without_changing_release_limit(context):
    _, source_id, _, _ = context
    day = datetime(2026, 1, 2, tzinfo=UTC)
    expected = {write_event(context, day + timedelta(seconds=index)) for index in range(40)}
    session, archive, events, _ = services(context, allow_release=True)
    try:
        assert archive.archive_next_page(source_id) == 40
        assert archive.archive_next_page(source_id) == 0
        actual = set(session.scalars(select(EventArchiveEvent.event_id).where(
            EventArchiveEvent.source_identity == source_id)))
        assert actual == expected
        rows = events.search(source_id, EventSearchRequest(
            timestamp_from=day, timestamp_to=day + timedelta(minutes=1), limit=100))
        assert {events.ids.decode(item.id) for item in rows.items} == expected
        assert archive.release_hot(source_id) == 16
    finally:
        session.close()


def test_release_candidates_use_ordered_prefix_or_complete_fallback(context, monkeypatch):
    database, source, _, _ = context
    stamp = datetime(2026, 1, 2, tzinfo=UTC)
    copied = [write_event(context, stamp) for _ in range(4)]
    with database.session_factory.begin() as writer:
        writer.execute(update(ParsedLog).where(ParsedLog.id.in_(copied)).values(created_at=stamp))
    expected = sorted(copied)
    session, archive, _, _ = services(context, allow_release=True)
    with session:
        assert copy_all(archive, source) == 4
        queries = []
        original = session.scalars

        def capture(statement, *args, **kwargs):
            queries.append(statement)
            return original(statement, *args, **kwargs)

        monkeypatch.setattr(session, "scalars", capture)
        assert archive.repository.release_candidates(source, 2) == expected[:2]
        assert len(queries) == 1
        session.rollback()
        hot = write_event(context, stamp)
        with database.session_factory.begin() as writer:
            writer.execute(update(ParsedLog).where(ParsedLog.id == hot).values(
                created_at=stamp - timedelta(seconds=1)))
        queries.clear()
        assert archive.repository.release_candidates(source, 2) == expected[:2]
        assert len(queries) == 1
        assert archive.release_hot(source, 2) == 2
        queries.clear()
        assert archive.repository.release_candidates(source, 256) == expected[2:]
        assert len(queries) == 2
        assert session.get(ParsedLog, hot) is not None


def test_release_keeps_hot_row_when_archive_frame_is_damaged(context):
    _, source_id, _, root = context
    event_id = write_event(context, datetime(2026, 1, 2, tzinfo=UTC))
    session, archive, events, _ = services(context, allow_release=True)
    try:
        assert copy_all(archive, source_id) == 1
        _, part, frame = archive.repository.locator(source_id, event_id)
        path = root / part.relative_path
        original = path.read_bytes()
        damaged = bytearray(original)
        damaged[frame.file_offset + 42] ^= 1
        path.write_bytes(damaged)
        with pytest.raises(DomainError) as failed:
            archive.release_hot(source_id)
        assert failed.value.code == "archive_unavailable"
        assert failed.value.details["reason"]
        assert session.get(ParsedLog, event_id) is not None
        path.write_bytes(original)
        assert archive.release_hot(source_id) == 1
        assert events.get(source_id, events.ids.encode(event_id)).details.raw == "synthetic"
    finally:
        session.close()


def test_coordinate_failure_rotates_sources_and_worker_keeps_progress(context):
    database, source_a, _, root = context
    source_b, connection_b = UUID(int=(1 << 128) - 1), uuid4()
    with database.session_factory.begin() as session:
        session.add(KafkaConnection(id=connection_b, name=str(connection_b),
                                    bootstrap_servers=["kafka:9092"],
                                    cluster_identity=str(connection_b)))
        session.flush()
        session.add(Source(id=source_b, connection_id=connection_b, name="Archive B",
                           topic_name=str(source_b), is_enabled=True))
    context_b = database, source_b, connection_b, root
    day = datetime(2026, 1, 3, tzinfo=UTC)
    old_a = write_event(context, day, raw="old-a")
    hot_a = write_event(context, day + timedelta(seconds=1), raw="hot-a")
    old_b = write_event(context_b, day, raw="old-b")
    session, archive, _, _ = services(context, allow_release=True)
    try:
        assert copy_all(archive, source_a) == 2
        assert archive.release_hot(source_a, 1) == 1
        assert session.get(ParsedLog, old_a) is None
        assert session.get(ParsedLog, hot_a) is not None
        _, part_a, frame_a = archive.repository.locator(source_a, old_a)
        path_a = root / part_a.relative_path
        original_a = path_a.read_bytes()
        assert copy_all(archive, source_b) == 1
        assert archive.release_hot(source_b) == 1
        copied_b = write_event(context_b, day + timedelta(seconds=2), raw="copied-b")
        assert copy_all(archive, source_b) == 2
        uncopied_b = write_event(context_b, day + timedelta(seconds=3), raw="uncopied-b")
        session.execute(update(EventArchiveEvent).where(
            EventArchiveEvent.event_id.in_((old_a, old_b))).values(backend_processed_at=None))
        session.commit()
        damaged = bytearray(original_a)
        damaged[frame_a.file_offset + 42] ^= 1
        path_a.write_bytes(damaged)
    finally:
        session.close()

    cursors = ArchiveCycleCursors()
    try:
        for _ in range(3):
            with database.session_factory() as cycle:
                run_archive_cycle(cycle, ArchiveFileStore(root), cursors)
        with database.session_factory() as inspect:
            repo = SqlAlchemyEventArchiveRepository(inspect)
            archive = EventArchiveServiceImpl(repo, ArchiveFileStore(root))
            failure = inspect.get(EventArchiveFailure, old_a)
            assert failure is not None
            assert failure.reason.startswith("coordinate_index:archive_unavailable:")
            assert not archive.coordinates_ready(source_a)
            assert archive.coordinates_ready(source_b)
            assert inspect.get(ParsedLog, hot_a) is not None
            assert inspect.get(ParsedLog, old_a) is None
            assert all(inspect.get(ParsedLog, event_id) is None
                       for event_id in (old_b, copied_b, uncopied_b))
            assert {archive.get(source_b, event_id).raw for event_id in
                    (old_b, copied_b, uncopied_b)} == {"old-b", "copied-b", "uncopied-b"}
            assert set(inspect.scalars(select(EventArchiveEvent.event_id).where(
                EventArchiveEvent.source_identity == source_b))) == {
                    old_b, copied_b, uncopied_b}
            assert not list(inspect.scalars(select(EventArchiveTombstone.event_id).where(
                EventArchiveTombstone.source_identity.in_((source_a, source_b)))))
            with pytest.raises(DomainError) as incomplete:
                archive.search_processing(
                    ParsedLogSearchRequest(source_ids=[source_a]), [], None, datetime.now(UTC), 2)
            assert incomplete.value.code == "archive_index_incomplete"
            with pytest.raises(DomainError) as unavailable:
                archive.get(source_a, old_a)
            assert unavailable.value.code == "archive_unavailable"

        path_a.write_bytes(original_a)
        with database.session_factory() as cycle:
            indexed, _, _ = run_archive_cycle(cycle, ArchiveFileStore(root), cursors)
            assert indexed == 1
        with database.session_factory() as inspect:
            repo = SqlAlchemyEventArchiveRepository(inspect)
            archive = EventArchiveServiceImpl(repo, ArchiveFileStore(root))
            assert archive.coordinates_ready(source_a)
            assert inspect.get(EventArchiveFailure, old_a) is None
            assert archive.get(source_a, old_a).raw == "old-a"
            assert archive.get(source_a, hot_a).raw == "hot-a"
            assert not list(inspect.scalars(select(EventArchiveTombstone.event_id).where(
                EventArchiveTombstone.source_identity.in_((source_a, source_b)))))
    finally:
        path_a.write_bytes(original_a)


def test_ingest_measurement_counts_unique_hot_mixed_and_released_events(context):
    import sys
    from pathlib import Path

    scripts = str(Path(__file__).resolve().parents[2] / "scripts")
    if scripts not in sys.path:
        sys.path.insert(0, scripts)
    from ingest_baseline import _database_snapshot

    database, source_id, _, _ = context
    item = SimpleNamespace(name="measure", source_id=str(source_id))
    day = datetime(2026, 1, 4, tzinfo=UTC)
    released = write_event(context, day, raw="released")
    session, archive, _, _ = services(context, allow_release=True)
    try:
        assert copy_all(archive, source_id) == 1
        before = _database_snapshot(database.engine, [item], archive_metrics=True)
        assert archive.release_hot(source_id, 1) == 1
        after = _database_snapshot(database.engine, [item], archive_metrics=True)
        assert before["sources"]["measure"]["events"] == after["sources"]["measure"]["events"]
        assert after["sources"]["measure"]["events"]["complete"] == 1
        assert after["sources"]["measure"]["archive"]["released_complete"] == 1

        partial = write_event(context, day + timedelta(seconds=1), raw="partial")
        with database.session_factory.begin() as change:
            parsed = change.get(ParsedLog, partial)
            parsed.normalization_status = "partial"
            change.get(ProcessedKafkaRecord, parsed.processed_record_id).result_status = "partial"
        assert copy_all(archive, source_id) == 2
        assert archive.release_hot(source_id, 1) == 1

        unknown = write_event(context, day + timedelta(seconds=2), raw="unknown")
        assert copy_all(archive, source_id) == 3
        assert archive.release_hot(source_id, 1) == 1
        session.execute(update(EventArchiveEvent).where(
            EventArchiveEvent.event_id == unknown).values(processed_record_id=None))
        session.commit()

        mixed = write_event(context, day + timedelta(seconds=3), raw="mixed")
        assert copy_all(archive, source_id) == 4
        hot = write_event(context, day + timedelta(seconds=4), raw="hot")
        measured = _database_snapshot(database.engine, [item], archive_metrics=True)
        source = measured["sources"]["measure"]
        assert source["hot_events"] == {"complete": 2}
        assert source["events"] == {"complete": 3, "partial": 1, "unknown": 1}
        assert source["archive"]["complete"] == 2
        assert source["archive"]["released_complete"] == 1
        assert source["archive"]["released"] == 3
        assert source["archive"]["mixed"] == 1
        assert source["archive"]["total"] == 4
        assert source["archive"]["complete_pending"] == 1
        assert archive.get(source_id, released).raw == "released"
        assert archive.get(source_id, partial).raw == "partial"
        assert archive.get(source_id, unknown).raw == "unknown"
        assert session.get(ParsedLog, mixed) is not None
        assert session.get(ParsedLog, hot) is not None
    finally:
        session.close()


def test_finding_entity_exact_type_across_hot_mixed_archived_and_deleted_history(context):
    _, source_id, _, _ = context
    start = datetime(2026, 1, 2, tzinfo=UTC)
    end = start + timedelta(seconds=2)
    first = write_event(context, start, extra_ecs={"user": {"id": "42"}})
    last = write_event(context, end, extra_ecs={"user": {"id": "42"}})
    write_event(context, start, extra_ecs={"user": {"id": 42}})
    neighbor = start + timedelta(milliseconds=500)
    write_event(context, neighbor, extra_ecs={"user": {"id": "420"}})
    late = write_event(context, start + timedelta(seconds=1), extra_ecs={"user": {"id": "42"}})
    session, archive, events, deletion = services(context, allow_release=True)
    try:
        snapshot = {"kind": "entity", "entity_key": "a" * 64, "entity_field": "user.id",
            "entity_value_json": '"42"', "source_id": str(source_id), "event_count": 2,
            "event_time_min": start.isoformat(), "event_time_max": end.isoformat()}
        from findings_fixture import ADMIN, seed_findings

        from app.models import AggregateClosure, AggregateLateEvent, Finding, User
        from app.models.aggregate_history import EntityAggregateMembership
        from app.repositories.sqlalchemy.findings import SqlAlchemyFindingRepository
        from app.services.implementations.finding_statistics import statistics
        from app.services.implementations.findings import FindingServiceImpl

        actor = uuid4()
        session.add(User(id=actor, username=str(actor), display_name="Archive",
                         role_id=ADMIN, password_hash="unused"))
        fixture = seed_findings(session, actor)
        session.flush()
        original = session.get(Finding, UUID(fixture["findings"]["primary"]))
        existing = session.get(AggregateClosure, original.working_point_id)
        identity = uuid4()
        stop = start + timedelta(minutes=1)
        closure = AggregateClosure(origin_point_id=uuid4(), aggregate_id=existing.aggregate_id,
            schedule_id=existing.schedule_id, source_identity=source_id, window_index=100,
            start_utc=start, end_utc=stop, time_basis="event_time", origin="online",
            snapshot_reference_at=stop, closed_at=stop, close_not_before_at=stop,
            payload_state="cleared", point_kind="entity_window", cleared_at=stop, clear_reason="manual")
        session.add(closure)
        session.flush()
        session.add(Finding(id=identity, detector_id=original.detector_id,
            working_point_id=closure.origin_point_id, created_at=stop,
            data={**original.data, **snapshot, "entity_value_type": "string",
                  "start": start.isoformat(), "end": stop.isoformat()}))
        for event in (first, last):
            session.add(EntityAggregateMembership(closure_id=closure.origin_point_id,
                event_id=event, entity_key=snapshot["entity_key"]))
        session.add(AggregateLateEvent(closure_id=closure.origin_point_id, event_id=late,
            event_time=start + timedelta(seconds=1), detected_at=end, reason="late"))
        session.commit()
        events.findings = SqlAlchemyFindingRepository(session)
        card = FindingServiceImpl(events.findings).card(identity)
        service = SimpleNamespace(search=events.search,
            has_deleted_history=lambda source, query: events.has_deleted_history(
                source, query.timestamp_from, query.timestamp_to))
        request = EventSearchRequest(finding_id=identity, timestamp_from=start,
            timestamp_to=end + timedelta(microseconds=1), limit=2)
        for phase in ("hot", "mixed", "archive"):
            if phase == "mixed":
                assert copy_all(archive, source_id) == 5
            if phase == "archive":
                assert archive.release_hot(source_id) == 5
            page = events.search(source_id, request)
            assert page.has_more and page.next_cursor
            rest = events.search(source_id, request.model_copy(update={"cursor": page.next_cursor}))
            assert not rest.has_more
            items = page.items + rest.items
            assert [events.ids.decode(item.id) for item in items] == [last, late, first]
            assert [item.participation for item in items] == ["participant", "late", "participant"]
            assert statistics(card, service).status == "complete"
        for timestamp, status in ((neighbor, "complete"), (end, "partial")):
            preview = deletion.preview(source_id, timestamp, timestamp + timedelta(microseconds=1))
            assert deletion.confirm(uuid4(), str(uuid4()), preview).status == "completed"
            result = statistics(card, service)
            assert result.deleted and result.status == status
        preview = deletion.preview(source_id, start, start + timedelta(days=1))
        assert deletion.confirm(uuid4(), "delete-finding-events", preview).status == "completed"
        assert events.has_deleted_history(source_id, request.timestamp_from, request.timestamp_to)
        assert not events.search(source_id, request).items
        assert statistics(card, service).status == "unavailable"
    finally:
        session.close()


def test_hot_archive_mixed_roundtrip_release_and_exact_delete(context):
    _, source_id, _, _ = context
    day = datetime(2026, 1, 2, tzinfo=UTC)
    first = write_event(context, day, raw="first")
    second = write_event(context, day + timedelta(hours=1), raw="second", action="logout")
    invalid = write_event(context, None, raw="invalid")
    session, archive, events, deletion = services(context, allow_release=True)
    try:
        request = EventSearchRequest(timestamp_from=day, timestamp_to=day + timedelta(days=1), limit=20)
        before = events.search(source_id, request)
        assert len(before.items) == 2
        assert copy_all(archive, source_id) == 3
        session.expire_all()
        tally = session.get(SourceStorageTally, source_id)
        assert tally.copied_events == 3
        assert tally.released_hot == 0
        assert tally.logical_bytes > 0 and tally.archive_file_bytes > 0
        mixed = events.search(source_id, request)
        assert [events.ids.decode(item.id) for item in mixed.items] == [
            events.ids.decode(item.id) for item in before.items
        ]
        assert events.get(source_id, events.ids.encode(first)).details.raw == "first"
        assert archive.release_hot(source_id) == 3
        session.expire_all()
        assert session.get(SourceStorageTally, source_id).released_hot == 3
        archived = events.search(source_id, request)
        assert [events.ids.decode(item.id) for item in archived.items] == [
            events.ids.decode(item.id) for item in before.items
        ]
        assert events.get(source_id, events.ids.encode(second)).details.raw == "second"
        assert archive.get(source_id, invalid).raw == "invalid"
        assert events.get(source_id, events.ids.encode(invalid)).details.raw == "invalid"
        preview = deletion.preview(source_id, day, day + timedelta(days=1))
        assert preview.event_count == 2 and preview.archive_only_count == 2
        result = deletion.confirm(uuid4(), "delete-day", preview)
        assert result.status == "completed" and result.selected_count == 2
        session.expire_all()
        tally = session.get(SourceStorageTally, source_id)
        assert tally.copied_events == 1 and tally.deleted_events == 2
        assert tally.released_hot == 3 and tally.deleted_hot == 0
        assert events.search(source_id, request).items == []
        with pytest.raises(DomainError) as deleted:
            events.get(source_id, events.ids.encode(first))
        assert deleted.value.code == "event_deleted"
        assert archive.get(source_id, invalid).raw == "invalid"
        late = write_event(context, day + timedelta(minutes=30), raw="late")
        session.rollback()  # A new HTTP request has a new transaction and snapshot.
        assert events.ids.decode(events.search(source_id, request).items[0].id) == late
    finally:
        session.close()


def test_multi_part_cursor_and_condition_parity_through_automatic_release(context):
    _, source_id, _, _ = context
    day = datetime(2026, 3, 1, tzinfo=UTC)
    for group in range(3):
        for index in range(5):
            write_event(context, day + timedelta(days=group, minutes=index),
                        raw=f"part-{group}-{index}",
                        action="login" if index % 2 else "logout",
                        network_bytes=40 + index,
                        source_ip="192.0.2.10" if group % 2 else "192.0.2.20")
    session, archive, events, _ = services(context, allow_release=True)
    start = datetime.fromisoformat("2026-03-01T05:00:00+05:00")
    end = datetime.fromisoformat("2026-03-04T05:00:00+05:00")

    def pages(filters, sort="asc"):
        rows = []
        cursor = None
        for _ in range(20):
            page = events.search(source_id, EventSearchRequest(
                timestamp_from=start, timestamp_to=end, filters=filters,
                sort=sort, limit=2, cursor=cursor))
            rows.extend((events.ids.decode(item.id), item.event_timestamp,
                         item.fields) for item in page.items)
            if not page.has_more:
                return rows
            assert page.next_cursor and page.next_cursor != cursor
            cursor = page.next_cursor
        raise AssertionError("cursor did not terminate")

    cases = [
        [],
        [{"field": "event.action", "operator": "eq", "value": "login"}],
        [{"field": "network.bytes", "operator": "gte", "value": 43}],
        [{"field": "source.ip", "operator": "eq", "value": "192.0.2.20"}],
        [{"field": "host.name", "operator": "not_exists"}],
        [{"field": "event.action", "operator": "eq", "value": "login"},
         {"field": "network.bytes", "operator": "gte", "value": 43},
         {"field": "source.ip", "operator": "eq", "value": "192.0.2.10"}],
        [{"field": "network.bytes", "operator": "gt", "value": 100}],
    ]
    try:
        baseline = {(str(filters), sort): pages(filters, sort)
                    for filters in cases for sort in ("asc", "desc")}
        assert len(baseline[("[]", "asc")]) == 15
        assert copy_all(archive, source_id) == 15
        for filters in cases:
            for sort in ("asc", "desc"):
                assert pages(filters, sort) == baseline[(str(filters), sort)]
        assert archive.release_next_page() == 15
        for filters in cases:
            for sort in ("asc", "desc"):
                assert pages(filters, sort) == baseline[(str(filters), sort)]
        late = write_event(context, day + timedelta(minutes=2, seconds=30),
                           raw="late", action="login", network_bytes=44)
        session.rollback()
        assert archive.archive_next_page(source_id) == 1
        for _ in range(5):
            archive.release_next_page()
            session.expire_all()
            if session.get(ParsedLog, late) is None:
                break
        else:
            raise AssertionError("normal release did not reach the late event")
        actual = pages([], "asc")
        assert len(actual) == 16 and [row[0] for row in actual].count(late) == 1
        assert actual == sorted(actual, key=lambda item: (item[1], item[0]))
        assert all(row[1] < end for row in actual)
    finally:
        session.close()


def test_event_time_snapshot_keeps_membership_after_release(context):
    _, source_id, _, _ = context
    stamp = datetime(2026, 1, 2, tzinfo=UTC)
    expected = {write_event(context, stamp + timedelta(seconds=index)) for index in range(3)}
    session, archive, _, _ = services(context, allow_release=True)
    try:
        repository = SqlAlchemyAggregateRepository(session, archive)
        reference = datetime.now(UTC)
        snapshot_service = AggregateSnapshotService(repository, SqlAlchemyUnitOfWork(session),
                                                     PackagedEcsCatalog.load(), Limits())

        def snapshot():
            session.rollback()
            return repository.snapshot_events(
                source_id, stamp, stamp + timedelta(minutes=1), reference,
                OperationBudget(30), preview=False,
            )

        hot = snapshot()
        assert {item["event_id"] for item in hot[0]} == expected
        def calculation(origin, *, preview=False):
            session.rollback()
            return snapshot_service.build(source_id,
                {"features": [{"key": "n", "name": "Count", "op": "count"}]},
                stamp, stamp + timedelta(minutes=1), 60, origin, None,
                OperationBudget(30), preview=preview)

        def entity_calculation(origin, *, preview=False):
            session.rollback()
            return snapshot_service.build(source_id,
                {"features": [{"key": "n", "name": "Count", "op": "count"}]},
                stamp, stamp + timedelta(minutes=1), 60, origin, None,
                OperationBudget(30), preview=preview, entity_field="source.ip")

        modes = (("initial_history", False), ("online", False), ("preview", True))
        hot_calculations = {(origin, preview): calculation(origin, preview=preview)
                            for origin, preview in modes}
        hot_entities = {(origin, preview): entity_calculation(origin, preview=preview)
                        for origin, preview in modes}
        for mode in modes:
            groups = hot_entities[mode]["entities"]
            memberships = hot_entities[mode]["entity_membership"]
            assert len(groups) == 1 and groups[0]["event_count"] == 3
            assert {row["event_id"] for row in memberships} == expected
            assert {row["entity_key"] for row in memberships} == {groups[0]["entity_key"]}
        assert copy_all(archive, source_id) == 3
        mixed = snapshot()
        assert mixed == hot
        mixed_calculations = {(origin, preview): calculation(origin, preview=preview)
                              for origin, preview in modes}
        mixed_entities = {(origin, preview): entity_calculation(origin, preview=preview)
                          for origin, preview in modes}
        for mode in modes:
            assert mixed_calculations[mode]["values"] == hot_calculations[mode]["values"]
            assert mixed_calculations[mode]["manifest"] == hot_calculations[mode]["manifest"]
            assert mixed_entities[mode]["entities"] == hot_entities[mode]["entities"]
            assert mixed_entities[mode]["entity_membership"] == hot_entities[mode]["entity_membership"]
        assert archive.release_hot(source_id) == 3
        cold = snapshot()
        assert cold == hot
        discovered = repository.scan_page(source_id, None, reference, OperationBudget(30))
        assert {event["event_id"] for event in discovered} == expected
        assert all(event["reason"] is None for event in discovered)
        cold_calculations = {(origin, preview): calculation(origin, preview=preview)
                             for origin, preview in modes}
        cold_entities = {(origin, preview): entity_calculation(origin, preview=preview)
                         for origin, preview in modes}
        for mode in modes:
            assert cold_calculations[mode]["values"] == hot_calculations[mode]["values"]
            assert cold_calculations[mode]["manifest"] == hot_calculations[mode]["manifest"]
            assert cold_entities[mode]["entities"] == hot_entities[mode]["entities"]
            assert cold_entities[mode]["entity_membership"] == hot_entities[mode]["entity_membership"]
    finally:
        session.close()


def test_aggregate_supported_window_spans_multiple_archive_read_chunks(context):
    _, source_id, _, _ = context
    stamp = datetime(2026, 1, 2, tzinfo=UTC)
    expected = {write_event(context, stamp + timedelta(seconds=index), raw="r" * (320 * 1024))
                for index in range(56)}
    session, archive, _, _ = services(context, allow_release=True)
    try:
        repository = SqlAlchemyAggregateRepository(session, archive)
        snapshot_service = AggregateSnapshotService(repository, SqlAlchemyUnitOfWork(session),
                                                     PackagedEcsCatalog.load(), Limits())

        def calculation():
            session.rollback()
            return snapshot_service.build(source_id,
                {"features": [{"key": "n", "name": "Count", "op": "count"}]},
                stamp, stamp + timedelta(minutes=1), 60, "initial_history", None,
                OperationBudget(30))

        hot = calculation()
        assert {row["event_id"] for row in hot["manifest"]} == expected
        assert copy_all(archive, source_id) == len(expected)
        total_bytes = session.scalar(select(func.sum(EventArchiveEvent.serialized_bytes)).where(
            EventArchiveEvent.source_identity == source_id))
        assert total_bytes > 16 * 1024 * 1024
        assert archive.release_hot(source_id, 256) == len(expected)
        cold = calculation()
        assert cold["values"] == hot["values"]
        assert cold["manifest"] == hot["manifest"]
    finally:
        session.close()


def test_narrow_aggregate_and_field_catalog_ignore_large_raw_outside_window(context):
    _, source_id, _, _ = context
    stamp = datetime(2026, 1, 3, tzinfo=UTC)
    for index in range(56):
        write_event(context, stamp + timedelta(seconds=index), raw="o" * (320 * 1024))
    write_event(context, None, raw="invalid-outside-window")
    inside = write_event(context, stamp + timedelta(days=1))
    session, archive, _, _ = services(context, allow_release=True)
    try:
        repository = SqlAlchemyAggregateRepository(session, archive)
        snapshot_service = AggregateSnapshotService(repository, SqlAlchemyUnitOfWork(session),
                                                     PackagedEcsCatalog.load(), Limits())
        start, end = stamp + timedelta(days=1), stamp + timedelta(days=1, minutes=1)

        def calculate(origin, preview=False):
            session.rollback()
            return snapshot_service.build(source_id,
                {"features": [{"key": "n", "name": "Count", "op": "count"}]},
                start, end, 60, origin, None, OperationBudget(30), preview=preview)

        def catalog():
            session.rollback()
            limits = FieldCatalogLimits()
            return (repository.catalog_preflight(source_id, lambda: None),
                    set(repository.catalog_paths(source_id, limits, lambda: None)))

        modes = (("preview", True), ("initial_history", False), ("online", False))
        hot = [calculate(*mode) for mode in modes]
        fields = catalog()
        assert {item["event_id"] for item in hot[1]["manifest"]} == {inside}
        assert hot[1]["metadata"]["facts"]["exclusions"]
        assert copy_all(archive, source_id) == 58
        mixed = [calculate(*mode) for mode in modes]
        assert catalog() == fields
        assert archive.release_hot(source_id, 256) == 58
        cold = [calculate(*mode) for mode in modes]
        assert catalog() == fields
        session.rollback()
        rows, _, width = repository.estimate_rows(source_id, start, end, "event_time")
        assert rows == 1
        assert width == session.get(EventArchiveEvent, inside).serialized_bytes + 64
        for expected, intermediate, actual in zip(hot, mixed, cold, strict=True):
            for result in (intermediate, actual):
                assert result["values"] == expected["values"]
                assert result["manifest"] == expected["manifest"]
                assert result["completeness"] == expected["completeness"]
                assert result["completeness_reason"] == expected["completeness_reason"]
                assert result["metadata"]["facts"] == expected["metadata"]["facts"]
    finally:
        session.close()


def test_catalog_reuses_archive_until_overlap_or_archive_changes(context, monkeypatch):
    _, source_id, _, _ = context
    stamp = datetime(2026, 1, 3, tzinfo=UTC)
    for index in range(3):
        write_event(context, stamp + timedelta(seconds=index),
            extra_ecs={"host": {"name": "rare"}} if not index else {})
    session, archive, _, deletion = services(context, allow_release=True)
    with session:
        assert copy_all(archive, source_id) == 3
        assert archive.release_hot(source_id) == 3
        repository = SqlAlchemyAggregateRepository(session, archive)
        uow = SqlAlchemyUnitOfWork(session)
        reads = []
        pages = archive.aggregate_pages

        def counted(*args, **kwargs):
            for records in pages(*args, **kwargs):
                reads.extend(record["id"] for record in records)
                yield records

        monkeypatch.setattr(archive, "aggregate_pages", counted)

        def observed(expected):
            with uow.read_snapshot():
                assert repository.catalog_preflight(source_id, lambda: None) == expected
                return set(repository.catalog_paths(source_id, FieldCatalogLimits(), lambda: None))

        rare = ("host", "name")
        first = observed(3)
        assert rare in first and len(reads) == 3
        reads.clear()
        assert observed(3) == first
        write_event(context, stamp + timedelta(days=1), extra_ecs={"user": {"id": "new"}})
        after = observed(4)
        assert rare in after and ("user", "id") in after and not reads
        assert copy_all(archive, source_id) == 4
        assert observed(4) == after and reads
        reads.clear()
        assert archive.release_hot(source_id) == 1
        assert observed(4) == after and reads
        reads.clear()
        preview = deletion.preview(source_id, stamp, stamp + timedelta(days=1))
        assert deletion.confirm(uuid4(), "rare-day", preview).status == "completed"
        remaining = observed(1)
        assert reads and rare not in remaining and ("user", "id") in remaining


@pytest.mark.parametrize("gap", [True, False], ids=["straddling", "before"])
@pytest.mark.parametrize("mode", ["preview", "working"])
def test_hot_window_skips_unneeded_archive_frame(context, gap, mode):
    from test_aggregate_projection import feature, request, trial

    from app.aggregate_composition import build_aggregate_service
    from app.models import AggregateClosure, AggregateMembership, WorkingWindowPoint
    from app.schemas.aggregates import CreateAggregateRequest

    database, source, _, root = context
    catalog, actor = PackagedEcsCatalog.load(), uuid4()
    start = datetime(2026, 1, 3, 12, 1, tzinfo=UTC)
    end = start + timedelta(minutes=1)
    for offset in ((-1, 1) if gap else (-2, -1)):
        write_event(context, start + timedelta(minutes=offset))
    session, archive, _, _ = services(context, allow_release=True)
    with session:
        assert copy_all(archive, source) == 2
        assert archive.release_hot(source) == 2
        locations = session.execute(select(EventArchiveEvent.part_id, EventArchiveEvent.frame_ordinal)
            .where(EventArchiveEvent.source_identity == source)).all()
        assert len(locations) == 2 and locations[0] == locations[1]
        assert not session.scalar(select(EventArchiveEvent.event_id).where(
            EventArchiveEvent.source_identity == source, EventArchiveEvent.event_time >= start,
            EventArchiveEvent.event_time < end))
    hot = write_event(context, start)
    body = request(source, start, {"features": [feature("count")]})
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        api.repository.archive.files = ArchiveFileStore(root)
        identity, result, _, _ = trial(api, body, actor)
        assert result.features[0].value == 1
        if mode == "working":
            api.repository.now = lambda: start + timedelta(seconds=1)
            card = api.create(CreateAggregateRequest(**body.model_dump(), name="Gap",
                preview_id=identity, rule_hash=result.rule_hash), actor, uuid4().hex)
            api.aggregate_command(card.id, actor, str(uuid4()), "start")
            assert card.next_index == 1
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        api.repository.archive.files = None
        if mode == "preview":
            identity = api.start_preview(body, actor)["id"]
            for _ in range(3):
                api.advance_preview(identity)
                status = api.preview_status(identity, actor)
                if status["state"] in {"complete", "failed"}:
                    break
            assert status["state"] == "complete", status["error"]
            assert status["result"].event_count == status["result"].features[0].value == 1
            return
        try:
            for _ in range(10):
                outcome = api.advance(card.id)
                assert outcome["state"] != "preparing"
                if outcome["state"] == "closed":
                    break
        except DomainError as failure:
            api.record_worker_error(card.id, failure.code)
            raise
        assert outcome["calculation_status"] == "computed"
        point = session.get(WorkingWindowPoint, outcome["point_id"])
        assert point.event_count == point.features[0]["value"] == 1
        assert session.scalars(select(AggregateMembership.event_id).where(
            AggregateMembership.closure_id == point.id)).one() == hot
        assert session.scalar(select(func.count()).select_from(AggregateClosure).where(
            AggregateClosure.schedule_id == card.schedule_id)) == 1
        current = api.card(card.id)
        assert current.next_index == 2 and current.last_error is None


@pytest.mark.parametrize("action", ["retry", "pause", "cancel", "exhaust"])
def test_preview_retries_busy_archive_without_new_post(context, action):
    from test_aggregate_projection import feature, request

    from app.aggregate_composition import build_aggregate_service

    database, source, _, root = context
    start = datetime(2026, 1, 3, 12, 1, tzinfo=UTC)
    write_event(context, start)
    actor = uuid4()
    body = request(source, start, {"features": [feature("count")]})
    with database.session_factory() as session, database.session_factory() as holding:
        api = build_aggregate_service(session, PackagedEcsCatalog.load())
        api.repository.archive.files = ArchiveFileStore(root)
        identity = api.start_preview(body, actor)["id"]
        try:
            holding.execute(text("SELECT pg_advisory_xact_lock(48001, hashtext(:s))"), {"s": str(source)})
            turn = api.advance_preview(identity)
        finally:
            holding.rollback()
        status = api.preview_status(identity, actor)
        assert status["state"] == "queued", status["error"]
        assert turn["state"] == "waiting" and identity in api.preview_due(100, set())
        run = api.repository.run(identity)
        spent = run.elapsed
        assert spent > 0 and not run.owner and not run.proof and run.position == 0
        if action == "cancel":
            assert api.preview_status(identity, actor, action)["state"] == "discard"
            assert identity not in api.preview_due(100, set())
            return
        if action == "pause":
            assert api.preview_status(identity, actor, action)["state"] == "paused"
            assert identity not in api.preview_due(100, set())
            assert api.preview_status(identity, actor, "resume")["state"] == "queued"
            assert api.repository.run(identity).elapsed == spent
        if action == "exhaust":
            api.repository.run(identity, lock=True).elapsed = 48
            api.uow.commit()
            assert api.advance_preview(identity)["state"] == "failed"
            assert api.preview_status(identity, actor)["error"] == "execution_budget_exceeded"
            assert identity not in api.preview_due(100, set())
            return
        for _ in range(2):
            assert api.advance_preview(identity)["state"] == "progress"
        complete = api.preview_status(identity, actor)
        assert complete["state"] == "complete" and not complete["error"]
        assert complete["result"].features[0].value == 1
        assert api.repository.run(identity).elapsed >= spent
        assert identity not in api.preview_due(100, set())


def test_missing_archive_root_blocks_only_affected_window(context, monkeypatch):
    from test_aggregate_projection import feature, request, trial

    from app.aggregate_composition import build_aggregate_service
    from app.models import AggregateClosure, WorkingWindowPoint
    from app.schemas.aggregates import CreateAggregateRequest

    database, source, _, root = context
    catalog, actor = PackagedEcsCatalog.load(), uuid4()
    start = datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=5)
    write_event(context, start)
    session, archive, _, _ = services(context, allow_release=True)
    with session:
        assert copy_all(archive, source) == 1
        assert archive.release_hot(source) == 1
    write_event(context, start + timedelta(minutes=1))
    body = request(source, start, {"features": [feature("count")]})
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        api.repository.archive.files = ArchiveFileStore(root)
        identity, result, _, _ = trial(api, body, actor)
        api.repository.now = lambda: start + timedelta(seconds=1)
        card = api.create(CreateAggregateRequest(**body.model_dump(), name="Archive",
            preview_id=identity, rule_hash=result.rule_hash), actor, uuid4().hex)
        api.aggregate_command(card.id, actor, str(uuid4()), "start")
        assert card.next_index == 1
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        api.repository.archive.files = None
        for _ in range(10):
            if api.advance(card.id)["state"] == "preparing":
                break
        else:
            pytest.fail("No archive preparation")
        with monkeypatch.context() as patch:
            patch.setattr(api.repository, "try_archive_read_lock", lambda *_: False)
            with pytest.raises(DomainError) as busy:
                api.advance(card.id)
            assert busy.value.code == "archive_busy"
            api.record_worker_error(card.id, busy.value.code)
            assert card.id in api.due()
            api.uow.rollback()
        with pytest.raises(DomainError) as failure:
            api.advance(card.id)
        api.record_worker_error(card.id, failure.value.code)
        assert card.id not in api.due()
        assert failure.value.code == api.card(card.id).last_error == "archive_unavailable"
        attempt = session.get(AggregateWindowAttempt, card.schedule_id)
        row = api.repository.run(attempt.attempt_id, lock=True)
        row.elapsed = attempt.hard_budget_seconds
        api.uow.commit()
        with pytest.raises(DomainError) as blocked:
            api.advance(card.id)
        assert blocked.value.code == "archive_unavailable"
        assert api.card(card.id).next_index == 1 and card.id not in api.due()
        closures = select(func.count()).select_from(AggregateClosure).where(
            AggregateClosure.schedule_id == card.schedule_id)
        assert not session.scalar(closures)
        api.uow.rollback()
        trial_id = api.start_preview(body, actor)["id"]
        api.advance_preview(trial_id)
        status = api.preview_status(trial_id, actor)
        assert status["state"] == "failed" and status["error"] == "archive_unavailable"
        hot = body.model_copy(update={"window_start_utc": start + timedelta(minutes=1)})
        assert trial(api, hot, actor)[1].features[0].value == 1
        api.repository.archive.files = ArchiveFileStore(root)
        api.aggregate_command(card.id, actor, uuid4().hex, "pause")
        api.aggregate_command(card.id, actor, uuid4().hex, "unpause")
        assert card.id in api.due()
        api.uow.rollback()
        for _ in range(10):
            outcome = api.advance(card.id)
            if outcome["state"] == "closed":
                break
        assert outcome["calculation_status"] == "computed"
        point = session.get(WorkingWindowPoint, outcome["point_id"])
        assert point.event_count == point.features[0]["value"] == 1
        assert session.scalar(closures) == 1 and api.card(card.id).next_index == 2


@pytest.mark.parametrize("change", ["none", "generation", "overlap"])
def test_catalog_continues_verified_archive_pages(context, monkeypatch, change):
    from test_aggregate_projection import feature, request

    from app.aggregate_composition import build_aggregate_service
    from app.repositories.sqlalchemy import aggregate_field_catalog as queries
    from app.services.implementations import aggregate_field_catalog as scenario

    database, source, _, root = context
    catalog = PackagedEcsCatalog.load()
    start = datetime(2026, 1, 3, tzinfo=UTC)
    keys = [write_event(context, start + timedelta(seconds=i),
        extra_ecs={"host": {"name": "rare"}} if i == 5 else {}) for i in range(6)]
    session, archive, _, _ = services(context, allow_release=True)
    with session:
        assert copy_all(archive, source) == 6
        release = 5 if change == "overlap" else 6
        assert archive.release_hot(source, release) == release
    clock, visits = [0.0], []
    monkeypatch.setattr(scenario, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    discover = queries.SqlAlchemyFieldCatalogQueries._discover_paths
    pages = EventArchiveServiceImpl.aggregate_pages

    def split(*args, **kwargs):
        for records in pages(*args, **kwargs):
            for record in records:
                visits.append(record["id"])
                yield [record]

    def advance(*args, **kwargs):
        found = discover(*args, **kwargs)
        if kwargs.get("records"):
            clock[0] += 6
        return found

    monkeypatch.setattr(EventArchiveServiceImpl, "aggregate_pages", split)
    monkeypatch.setattr(queries.SqlAlchemyFieldCatalogQueries, "_discover_paths", advance)
    for step in range(4):
        if step == 1:
            assert len(visits) == 5
            with database.session_factory() as session:
                api = build_aggregate_service(session, catalog)
                api.repository.archive.files = None
                with pytest.raises(DomainError) as missing:
                    api.field_catalog(source, "host.name", 50, 0)
                assert missing.value.code == "archive_unavailable"
            if change != "none":
                session, archive, _, _ = services(context, allow_release=True)
                with session:
                    if change == "generation":
                        archive.repository.bump_generation(source)
                        session.commit()
                    else:
                        assert archive.release_hot(source) == 1
        with database.session_factory() as session:
            api = build_aggregate_service(session, catalog)
            api.repository.archive.files = ArchiveFileStore(root)
            try:
                page = api.field_catalog(source, "host.name", 50, 0)
                break
            except DomainError as pending:
                assert pending.code == "field_catalog_building"
    else:
        pytest.fail(f"Archive did not advance: {len(visits)} visits, {len(set(visits))} unique")
    if change == "none":
        assert step == 1 and len(visits) == 6
    else:
        assert step == 2 and visits[:5] == visits[5:10] and len(visits) == 11
    assert len(set(visits)) == 6
    assert visits[-6:] == [str(key) for key in keys]
    assert page["observation"]["complete"] and page["observation"]["rows"] == 6
    assert [item["name"] for item in page["items"]] == ["host.name"]
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        api.repository.archive.files = None
        with pytest.raises(DomainError) as missing:
            api.field_catalog(source, "host.name", 50, 0)
        assert missing.value.code == "archive_unavailable"
        api.repository.archive.files = ArchiveFileStore(root)
        body = request(source, start, {"features": [feature("count")]}, True)
        body.entity_field = "host.name"
        assert api.validate(body).entity_field == "host.name"
        actor = uuid4()
        preview = api.start_preview(body, actor)
        assert preview["state"] == "queued"
        api.preview_status(preview["id"], actor, "cancel")
        assert len(visits) == (6 if change == "none" else 11)


def test_field_catalog_observes_archive_only_history(context):
    _, source_id, _, _ = context
    stamp = datetime(2026, 1, 3, tzinfo=UTC)
    for index in range(3):
        write_event(context, stamp + timedelta(seconds=index))
    session, archive, _, _ = services(context, allow_release=True)
    try:
        repository = SqlAlchemyAggregateRepository(session, archive)
        limits = FieldCatalogLimits()

        def observed():
            session.rollback()
            return (repository.catalog_preflight(source_id, lambda: None),
                    sorted(repository.catalog_paths(source_id, limits, lambda: None)))

        hot = observed()
        assert ("network", "bytes") in hot[1]
        assert copy_all(archive, source_id) == 3
        assert observed() == hot
        assert archive.release_hot(source_id) == 3
        assert observed() == hot
        assert repository.catalog_preflight(source_id, lambda: None) == 3
        from app.services.implementations.aggregate_field_catalog import (
            AggregateFieldCatalogService,
        )
        fields = AggregateFieldCatalogService(repository, SqlAlchemyUnitOfWork(session),
                                              PackagedEcsCatalog.load(), FieldCatalogLimits(events=2))
        with pytest.raises(DomainError) as rejected:
            fields.read(source_id, None, 1, 0)
        assert rejected.value.details == {"factor": "events"}
    finally:
        session.close()


def test_legacy_processing_search_and_card_include_archive_only(context):
    _, source_id, _, _ = context
    stamp = datetime(2026, 1, 3, tzinfo=UTC)
    expected = {write_event(context, stamp + timedelta(seconds=index), raw=f"legacy-{index}")
                for index in range(3)}
    session, archive, _, _ = services(context, allow_release=True)
    try:
        reader = ParsedLogServiceImpl(
            SqlAlchemyParsedLogRepository(session), SqlAlchemyUnitOfWork(session),
            PackagedEcsCatalog.load(), SignedParsedLogCursorCodec("archive-test-secret"),
            archive.repository, archive,
        )
        request = ParsedLogSearchRequest(source_ids=[source_id], limit=2,
            ecs_filters=[{"field": "network.bytes", "operator": "gt", "value": 41}])

        def all_pages():
            session.rollback()
            found = []
            cursor = None
            while True:
                page = reader.search(request.model_copy(update={"cursor": cursor}))
                found.extend(item.id for item in page.items)
                if not page.has_more:
                    return found
                cursor = page.next_cursor

        hot = all_pages()
        assert set(hot) == expected
        assert copy_all(archive, source_id) == 3
        assert all_pages() == hot
        assert archive.release_hot(source_id) == 3
        assert all_pages() == hot
        assert reader.get(hot[0]).raw.startswith("legacy-")
    finally:
        session.close()


def test_legacy_narrow_processing_window_skips_large_archive_history(context):
    database, source_id, _, _ = context
    stamp = datetime(2026, 1, 4, tzinfo=UTC)
    for index in range(56):
        write_event(context, stamp + timedelta(seconds=index), raw="o" * (320 * 1024))
    target_ids = [write_event(context, stamp + timedelta(days=1, seconds=index), raw=f"target-{index}")
                  for index in range(3)]
    future = datetime.now(UTC) + timedelta(hours=2)
    with database.session_factory.begin() as setup:
        setup.execute(update(ParsedLog).where(ParsedLog.id.in_(target_ids)).values(
            backend_processed_at=future))
    session, archive, _, _ = services(context, allow_release=True)
    try:
        reader = ParsedLogServiceImpl(
            SqlAlchemyParsedLogRepository(session), SqlAlchemyUnitOfWork(session),
            PackagedEcsCatalog.load(), SignedParsedLogCursorCodec("archive-test-secret"),
            archive.repository, archive)
        request = ParsedLogSearchRequest(source_ids=[source_id], limit=2,
            processed_from=future - timedelta(minutes=1),
            processed_to=future + timedelta(minutes=1))

        def pages():
            session.rollback()
            result, cursor = [], None
            while True:
                page = reader.search(request.model_copy(update={"cursor": cursor}))
                result.extend(item.id for item in page.items)
                if not page.has_more:
                    return result
                cursor = page.next_cursor

        hot = pages()
        assert set(hot) == set(target_ids)
        assert copy_all(archive, source_id) == 59
        assert pages() == hot
        assert archive.release_hot(source_id, 256) == 59
        session.execute(update(EventArchiveEvent).where(
            EventArchiveEvent.event_id == target_ids[0]).values(backend_processed_at=None))
        session.commit()
        assert not archive.coordinates_ready(source_id)
        assert archive.index_next_page() == 1
        assert archive.coordinates_ready(source_id)
        assert pages() == hot
    finally:
        session.close()


def test_queued_single_deletion_rewrites_part_before_completion(context):
    _, source_id, _, _ = context
    stamp = datetime(2026, 1, 4, tzinfo=UTC)
    first = write_event(context, stamp, raw="remove")
    second = write_event(context, stamp + timedelta(seconds=1), raw="retain")
    session, archive, events, deletion = services(context, allow_release=True)
    try:
        assert copy_all(archive, source_id) == 2
        actor = uuid4()
        local = LocalEventDeletionService(
            SqlAlchemyEventQueryRepository(session), SqlAlchemyEventQueryRepository(session),
            events.ids, SqlAlchemyParsedLogRepository(session), SqlAlchemyUnitOfWork(session),
            archive.repository, deletion,
        )
        response = delete_local_event(source_id, events.ids.encode(first),
                                      (None, SimpleNamespace(id=actor)), local)
        assert response.status_code == 202
        receipt_id = UUID(json.loads(response.body)["operation_id"])
        assert response.headers["Location"].endswith(str(receipt_id))
        assert events.get(source_id, events.ids.encode(first)).details.raw == "remove"
        assert deletion.status_by_id(source_id, receipt_id).status == "pending"
        assert deletion.finish_next().status == "completed"
        assert deletion.status_by_id(source_id, receipt_id).status == "completed"
        with pytest.raises(DomainError) as removed:
            events.get(source_id, events.ids.encode(first))
        assert removed.value.code == "event_deleted"
        assert events.get(source_id, events.ids.encode(second)).details.raw == "retain"
        assert delete_local_event(source_id, events.ids.encode(first),
                                  (None, SimpleNamespace(id=actor)), local).status_code == 204
    finally:
        session.close()


def test_queued_range_deletion_keeps_late_event_outside_manifest(context):
    _, source_id, _, _ = context
    stamp = datetime(2026, 1, 5, tzinfo=UTC)
    original = write_event(context, stamp, raw="original")
    session, archive, events, deletion = services(context, allow_release=True)
    try:
        assert copy_all(archive, source_id) == 1
        preview = deletion.preview(source_id, stamp, stamp + timedelta(minutes=1))
        actor = uuid4()
        queued = deletion.confirm(actor, "range-queued", preview, defer=True)
        assert queued.status == "pending"
        assert archive.release_hot(source_id, 256) == 0
        late = write_event(context, stamp + timedelta(seconds=2), raw="late")
        session.rollback()
        assert deletion.finish_next().status == "completed"
        assert deletion.status(actor, "range-queued").status == "completed"
        with pytest.raises(DomainError):
            events.get(source_id, events.ids.encode(original))
        assert events.get(source_id, events.ids.encode(late)).details.raw == "late"
    finally:
        session.close()


def test_partial_part_rewrite_and_stale_preview(context):
    _, source_id, _, _ = context
    day = datetime(2026, 1, 3, tzinfo=UTC)
    first = write_event(context, day, raw="same")
    middle = write_event(context, day + timedelta(hours=1), raw="same")
    last = write_event(context, day + timedelta(hours=2), raw="same")
    session, archive, events, deletion = services(context)
    try:
        assert copy_all(archive, source_id) == 3
        start, end = day + timedelta(minutes=30), day + timedelta(hours=2)
        preview = deletion.preview(source_id, start, end)
        assert preview.event_count == 1 and preview.affected_parts == 1
        actor = uuid4()
        result = deletion.confirm(actor, "partial", preview)
        assert result.status == "completed" and result.deleted_hot_count == 1
        assert deletion.confirm(actor, "partial", preview).operation_id == result.operation_id
        assert events.get(source_id, events.ids.encode(first)).details.raw == "same"
        assert events.get(source_id, events.ids.encode(last)).details.raw == "same"
        with pytest.raises(DomainError):
            events.get(source_id, events.ids.encode(middle))
        stale = deletion.preview(source_id, day, day + timedelta(hours=3))
        fresh = write_event(context, day + timedelta(minutes=10), raw="same")
        session.rollback()
        with pytest.raises(DomainError) as rejected:
            deletion.confirm(uuid4(), "stale", stale)
        assert rejected.value.code == "archive_deletion_preview_stale"
        assert events.get(source_id, events.ids.encode(fresh)).details.raw == "same"
    finally:
        session.close()


def test_archive_deletion_routes_expose_pending_and_completed_status(context):
    _, source_id, _, _ = context
    stamp = datetime(2026, 1, 6, tzinfo=UTC)
    write_event(context, stamp)
    session, archive, _, deletion = services(context, allow_release=True)
    try:
        assert copy_all(archive, source_id) == 1
        actor = uuid4()
        principal = (None, SimpleNamespace(id=actor))
        end = stamp + timedelta(seconds=1)
        preview = preview_archive_deletion(
            source_id, ArchiveRangeRequest(event_from=stamp, event_to=end),
            principal, deletion)
        assert preview.event_count == 1 and preview.affected_parts == 1
        response = Response()
        result = confirm_archive_deletion(
            source_id, ArchiveConfirmRequest(event_from=stamp, event_to=end,
                                             selection_sha256=preview.selection_sha256),
            principal, deletion, response, idempotency_key="route-test")
        assert result.status == "pending"
        assert response.headers["Location"].endswith(str(result.operation_id))
        assert archive_deletion_status(source_id, result.operation_id,
                                       principal, deletion).status == "pending"
        assert deletion.finish_next().status == "completed"
        assert archive_deletion_status(source_id, result.operation_id,
                                       principal, deletion).status == "completed"
    finally:
        session.close()


def test_archive_filter_cursor_and_corrupt_frame_fail_explicitly(context):
    _, source_id, _, root = context
    day = datetime(2026, 1, 4, tzinfo=UTC)
    first = write_event(context, day, action="login")
    write_event(context, day + timedelta(minutes=1), action="logout")
    session, archive, events, _ = services(context, allow_release=True)
    try:
        cases = (
            ([{"field": "event.action", "operator": "eq", "value": "login"}], 1),
            ([{"field": "event.action", "operator": "in", "value": ["login", "logout"]}], 2),
            ([{"field": "event.action", "operator": "neq", "value": "login"}], 1),
            ([{"field": "event.action", "operator": "contains", "value": "ogi"}], 1),
            ([{"field": "event.action", "operator": "starts_with", "value": "log"}], 2),
            ([{"field": "event.action", "operator": "ends_with", "value": "out"}], 1),
            ([{"field": "event.action", "operator": "exists"}], 2),
            ([{"field": "tags", "operator": "contains", "value": "alp"}], 2),
            ([{"field": "tags", "operator": "eq", "value": "alpha"}], 2),
            ([{"field": "tags", "operator": "neq", "value": "gamma"}], 2),
            ([{"field": "source.ip", "operator": "eq", "value": "192.0.2.10"}], 2),
            ([{"field": "source.ip", "operator": "in", "value": ["192.0.2.10"]}], 2),
            ([{"field": "source.ip", "operator": "neq", "value": "192.0.2.11"}], 2),
            ([{"field": "process.entry_leader.same_as_process", "operator": "eq", "value": True}], 2),
            ([{"field": "process.entry_leader.same_as_process", "operator": "in", "value": [True]}], 2),
            ([{"field": "event.created", "operator": "gt", "value": (day - timedelta(seconds=1)).isoformat()}], 2),
            ([{"field": "event.created", "operator": "lte", "value": day.isoformat()}], 1),
            ([{"field": "network.bytes", "operator": "eq", "value": 42}], 2),
            ([{"field": "network.bytes", "operator": "in", "value": [42, 43]}], 2),
            ([{"field": "network.bytes", "operator": "gt", "value": 42}], 0),
            ([{"field": "network.bytes", "operator": "gte", "value": 42}], 2),
            ([{"field": "network.bytes", "operator": "lt", "value": 43}], 2),
            ([{"field": "network.bytes", "operator": "lte", "value": 41}], 0),
            ([{"field": "event.action", "operator": "not_exists"}], 0),
            ([{"field": "host.name", "operator": "not_exists"}], 2),
        )
        for phase in ("hot", "mixed", "archived"):
            if phase == "mixed":
                assert copy_all(archive, source_id) == 2
            if phase == "archived":
                assert archive.release_hot(source_id) == 2
            for filters, expected in cases:
                assert len(events.search(source_id, EventSearchRequest(filters=filters)).items) == expected
        page = events.search(source_id, EventSearchRequest(limit=1, sort="asc"))
        assert page.has_more and page.next_cursor
        next_page = events.search(source_id, EventSearchRequest(
            limit=1, sort="asc", cursor=page.next_cursor))
        assert events.ids.decode(page.items[0].id) != events.ids.decode(next_page.items[0].id)
        fresh = write_event(context, day + timedelta(minutes=2), action="login")
        session.rollback()
        assert copy_all(archive, source_id) == 3
        continued = events.search(source_id, EventSearchRequest(
            limit=1, sort="asc", cursor=page.next_cursor))
        assert events.ids.decode(continued.items[0].id) == events.ids.decode(next_page.items[0].id)
        assert events.ids.decode(continued.items[0].id) != fresh
        locator = archive.repository.locator(source_id, first)
        _, part, frame = locator
        path = root / part.relative_path
        contents = bytearray(path.read_bytes())
        contents[frame.file_offset + 42] ^= 1
        path.write_bytes(contents)
        with pytest.raises(DomainError) as damaged:
            events.search(source_id, EventSearchRequest())
        assert damaged.value.code == "archive_unavailable"
        contents[frame.file_offset + 42] ^= 1
        contents[-1] ^= 1
        path.write_bytes(contents)
        with pytest.raises(DomainError) as damaged_index:
            events.search(source_id, EventSearchRequest())
        assert damaged_index.value.code == "archive_unavailable"
        path.unlink()
        with pytest.raises(DomainError) as missing_part:
            events.get(source_id, events.ids.encode(first))
        assert missing_part.value.code == "archive_unavailable"
    finally:
        session.close()


@pytest.mark.parametrize("fault_at", [
    "before_file_fsync", "after_file_fsync", "before_file_rename",
    "after_file_rename", "before_catalog_commit", "after_catalog_commit",
])
def test_copy_recovers_at_each_durability_boundary(context, fault_at):
    _, source_id, _, root = context
    event_id = write_event(context, datetime(2026, 2, 1, tzinfo=UTC))
    session, archive, events, _ = services(context)
    def fault(point):
        if point == fault_at:
            raise RuntimeError(fault_at)
    archive.fault = fault
    try:
        with pytest.raises(RuntimeError, match=fault_at):
            archive.archive_next_page(source_id)
        session.rollback()
        recovered = EventArchiveServiceImpl(archive.repository, ArchiveFileStore(root))
        recovered.archive_next_page(source_id)
        session.rollback()
        assert recovered.repository.locator(source_id, event_id) is not None
        assert events.get(source_id, events.ids.encode(event_id)).details.raw == "synthetic"
        assert len(list(root.rglob("*.eca"))) == 1
        assert not list(root.rglob("*.tmp"))
    finally:
        session.close()


def test_partial_deletion_recovers_before_and_after_catalog_commit(context):
    _, source_id, _, root = context
    day = datetime(2026, 2, 2, tzinfo=UTC)
    selected = write_event(context, day)
    survivor = write_event(context, day + timedelta(hours=1))
    session, archive, events, deletion = services(context)
    try:
        assert copy_all(archive, source_id) == 2
        preview = deletion.preview(source_id, day, day + timedelta(minutes=1))
        actor = uuid4()
        def fail_before(point):
            if point == "before_file_rename":
                raise ArchiveFileError("injected_before_rename")
        deletion.files = ArchiveFileStore(root, fail_before)
        with pytest.raises(DomainError) as failed:
            deletion.confirm(actor, "retry", preview)
        assert failed.value.code == "archive_deletion_failed"
        assert deletion.status(actor, "retry").status == "failed"
        assert events.get(source_id, events.ids.encode(selected))
        deletion.files = ArchiveFileStore(root)
        original = deletion.repository.complete_deletion
        def fail_after_commit(*args):
            original(*args)
            raise RuntimeError("lost_commit_response")
        deletion.repository.complete_deletion = fail_after_commit
        with pytest.raises(RuntimeError, match="lost_commit_response"):
            deletion.confirm(actor, "retry", preview)
        deletion.repository.complete_deletion = original
        assert deletion.status(actor, "retry").status == "cleanup_pending"
        assert deletion.confirm(actor, "retry", preview).status == "completed"
        with pytest.raises(DomainError) as gone:
            events.get(source_id, events.ids.encode(selected))
        assert gone.value.code == "event_deleted"
        assert events.get(source_id, events.ids.encode(survivor))
        archive.archive_next_page(source_id)  # Cleanup also runs after a committed deletion with no new hot rows.
        assert len(list(root.rglob("*.eca"))) == 1
    finally:
        session.close()


def test_single_delete_of_archived_event_requires_worker_without_data_loss(context):
    _, source_id, _, root = context
    day = datetime(2026, 2, 3, tzinfo=UTC)
    selected = write_event(context, day, raw="single-delete-secret")
    survivor = write_event(context, day + timedelta(seconds=1), raw="survivor")
    session, archive, events, _ = services(context, allow_release=True)
    try:
        assert copy_all(archive, source_id) == 2
        old_part = archive.repository.locator(source_id, selected)[1]
        old_path = root / old_part.relative_path
        command = LocalEventDeletionService(
            events.repository, events.repository, events.ids,
            SqlAlchemyParsedLogRepository(session), SqlAlchemyUnitOfWork(session),
            archive.repository,
        )
        with pytest.raises(DomainError) as mixed:
            command.delete(source_id, events.ids.encode(selected))
        assert mixed.value.code == "archive_delete_requires_worker"
        with pytest.raises(DomainError) as legacy:
            bulk_service(session).delete(selected)
        assert legacy.value.code == "archive_delete_requires_worker"
        assert old_path.exists()
        assert events.get(source_id, events.ids.encode(selected)).details.raw == "single-delete-secret"
        assert archive.release_hot(source_id) == 2
        with pytest.raises(DomainError) as archived:
            command.delete(source_id, events.ids.encode(selected))
        assert archived.value.code == "archive_delete_requires_worker"
        with pytest.raises(DomainError) as legacy_archived:
            bulk_service(session).delete(selected)
        assert legacy_archived.value.code == "archive_delete_requires_worker"
        assert events.get(source_id, events.ids.encode(selected)).details.raw == "single-delete-secret"
        assert old_path.exists()
        assert events.get(source_id, events.ids.encode(survivor)).details.raw == "survivor"
        with pytest.raises(DomainError) as repeated:
            command.delete(source_id, events.ids.encode(selected))
        assert repeated.value.code == "archive_delete_requires_worker"
        assert old_path.exists()
    finally:
        session.close()


def test_two_sources_keep_separate_parts_after_source_rename_and_removal(context):
    database, first_source, _, root = context
    second_source, second_connection = uuid4(), uuid4()
    with database.session_factory.begin() as setup:
        setup.add(KafkaConnection(id=second_connection, name=str(second_connection),
                                  bootstrap_servers=["kafka:9092"],
                                  cluster_identity=str(second_connection)))
        setup.flush()
        setup.add(Source(id=second_source, connection_id=second_connection,
                         name="Second source", topic_name=str(second_source),
                         is_enabled=True))
    first = write_event(context, datetime(2026, 2, 4, tzinfo=UTC))
    second_context = database, second_source, second_connection, root
    second = write_event(second_context, datetime(2026, 2, 4, tzinfo=UTC), raw="second source")
    session, archive, events, deletion = services(context, allow_release=True)
    try:
        assert copy_all(archive, first_source) == 1
        assert copy_all(archive, second_source) == 1
        assert archive.release_hot(first_source) == 1
        assert archive.release_hot(second_source) == 1
        assert events.get(first_source, events.ids.encode(first)).details.raw == "synthetic"
        assert events.get(second_source, events.ids.encode(second)).details.raw == "second source"
        with database.session_factory.begin() as update:
            update.get(Source, first_source).name = "Renamed source"
        session.rollback()
        assert events.get(first_source, events.ids.encode(first)).details.raw == "synthetic"
        with database.session_factory.begin() as remove:
            remove.delete(remove.get(Source, first_source))
        session.rollback()
        assert events.repository.source_type(first_source) == ("kafka", False)
        assert events.get(first_source, events.ids.encode(first)).details.raw == "synthetic"
        assert deletion.preview(first_source, datetime(2026, 2, 4, tzinfo=UTC),
                                datetime(2026, 2, 5, tzinfo=UTC)).event_count == 1
        assert len(list((root / str(first_source)).rglob("*.eca"))) == 1
        assert len(list((root / str(second_source)).rglob("*.eca"))) == 1
    finally:
        session.close()


def test_hot_only_deletion_rejects_same_count_and_bytes_with_other_id(context):
    _, source_id, _, _ = context
    stamp = datetime(2026, 2, 5, tzinfo=UTC)
    first = write_event(context, stamp)
    session, archive, events, deletion = services(context)
    try:
        preview = deletion.preview(source_id, stamp, stamp + timedelta(seconds=1))
        assert preview.event_count == 1 and preview.hot_count == 1
        assert preview.affected_parts == 0
        assert archive.repository.try_lock(source_id)
        try:
            assert archive.repository.tombstone_single(source_id, first)
            session.commit()
            session.expire_all()
            tally = session.get(SourceStorageTally, source_id)
            assert (tally.deleted_events, tally.deleted_hot) == (1, 1)
        finally:
            archive.repository.unlock(source_id)
        second = write_event(context, stamp)
        session.rollback()
        changed = deletion.preview(source_id, stamp, stamp + timedelta(seconds=1))
        assert changed.event_count == preview.event_count
        assert changed.hot_bytes == preview.hot_bytes
        assert changed.selection_sha256 != preview.selection_sha256
        with pytest.raises(DomainError) as rejected:
            deletion.confirm(uuid4(), "same-count", preview)
        assert rejected.value.code == "archive_deletion_preview_stale"
        assert events.get(source_id, events.ids.encode(second))
        result = deletion.confirm(uuid4(), "new-preview", changed)
        assert result.status == "completed" and result.deleted_hot_count == 1
        assert deletion.preview(source_id, stamp, stamp + timedelta(seconds=1)).event_count == 0
    finally:
        session.close()


def test_two_copy_workers_serialize_the_same_source(context):
    database, source_id, _, root = context
    event_id = write_event(context, datetime(2026, 2, 6, tzinfo=UTC))
    first_session = database.session_factory()
    second_session = database.session_factory()
    first = SqlAlchemyEventArchiveRepository(first_session)
    second = SqlAlchemyEventArchiveRepository(second_session)
    try:
        assert first.try_lock(source_id)
        assert EventArchiveServiceImpl(second, ArchiveFileStore(root)).archive_next_page(source_id) == 0
        assert second.locator(source_id, event_id) is None
    finally:
        first.unlock(source_id)
    try:
        assert EventArchiveServiceImpl(second, ArchiveFileStore(root)).archive_next_page(source_id) == 1
        assert second.locator(source_id, event_id) is not None
        assert len(list(root.rglob("*.eca"))) == 1
        second_session.expire_all()
        assert second_session.get(SourceStorageTally, source_id).copied_events == 1
    finally:
        first_session.close()
        second_session.close()


def test_active_aggregate_blocks_release_and_manual_deletion(context):
    database, source_id, _, _ = context
    stamp = datetime(2026, 2, 7, tzinfo=UTC)
    old_stamp = stamp - timedelta(hours=1)
    old_id = write_event(context, old_stamp)
    event_id = write_event(context, stamp)
    session, archive, events, deletion = services(context, allow_release=True)
    try:
        assert copy_all(archive, source_id) == 2
        schedule_id, aggregate_id = uuid4(), uuid4()
        with database.session_factory.begin() as setup:
            setup.add(AggregateSchedule(
                id=schedule_id, source_identity=source_id, anchor_utc=stamp,
                duration_seconds=60, next_index=0, semantic_basis="event_time",
            ))
            setup.flush()
            setup.add(Aggregate(
                id=aggregate_id, schedule_id=schedule_id, name="Archive blocker",
                source_identity=source_id, source_name="Archive test", source_type="kafka",
                rule={"features": [{"key": "n", "name": "Count", "op": "count"}]},
                rule_hash="a" * 64, original_boundary=stamp.isoformat(), timezone="UTC",
                created_at=stamp, created_by=uuid4(), state="active",
                request_key=uuid4().hex, request_hash="b" * 64,
                semantic_basis="event_time", execution_mode="current",
            ))
            setup.flush()
            started = datetime.now(UTC)
            setup.add(AggregateWindowAttempt(
                schedule_id=schedule_id, aggregate_id=aggregate_id, attempt_id=uuid4(),
                execution_generation=0, window_index=0, origin="online", cohort_key=None,
                start_utc=stamp, end_utc=stamp + timedelta(minutes=1),
                started_at=started, deadline_at=started + timedelta(seconds=10),
                hard_budget_seconds=10, state="running",
            ))
        session.rollback()
        safe = deletion.preview(source_id, old_stamp, old_stamp + timedelta(seconds=1))
        assert deletion.confirm(uuid4(), "safe-old-window", safe).status == "completed"
        with pytest.raises(DomainError) as removed:
            events.get(source_id, events.ids.encode(old_id))
        assert removed.value.code == "event_deleted"
        assert events.get(source_id, events.ids.encode(event_id))
        with pytest.raises(DomainError) as release:
            archive.release_hot(source_id)
        assert release.value.code == "archive_release_blocked"
        preview = deletion.preview(source_id, stamp, stamp + timedelta(seconds=1))
        with pytest.raises(DomainError) as remove:
            deletion.confirm(uuid4(), "blocked", preview)
        assert remove.value.code == "archive_deletion_blocked"
        assert events.get(source_id, events.ids.encode(event_id))
        assert archive.repository.try_lock(source_id)
        try:
            with database.session_factory() as concurrent:
                assert not SqlAlchemyAggregateRepository(concurrent).try_archive_read_lock(source_id)
        finally:
            archive.repository.unlock(source_id)
        with database.session_factory.begin() as update:
            update.get(Aggregate, aggregate_id).state = "archived"
        session.rollback()
        assert archive.release_hot(source_id) == 1
        refreshed = deletion.preview(source_id, stamp, stamp + timedelta(seconds=1))
        assert deletion.confirm(uuid4(), "allowed", refreshed).status == "completed"
    finally:
        session.close()


def test_single_deletion_checks_selected_event_again_at_switch(context):
    database, source_id, _, root = context
    stamp = datetime(2026, 2, 8, tzinfo=UTC)
    unrelated = write_event(context, stamp)
    selected = write_event(context, stamp + timedelta(days=1))
    blocked = write_event(context, stamp + timedelta(days=2))
    invalid = write_event(context, None)
    session, archive, events, deletion = services(context, allow_release=True)
    try:
        assert copy_all(archive, source_id) == 4
        assert archive.release_hot(source_id, 256) == 4
        actor = uuid4()
        first = deletion.enqueue_single(actor, source_id, selected)
        schedule_id, aggregate_id = uuid4(), uuid4()
        with database.session_factory.begin() as setup:
            setup.add(AggregateSchedule(id=schedule_id, source_identity=source_id,
                anchor_utc=stamp, duration_seconds=60, next_index=0,
                semantic_basis="event_time"))
            setup.flush()
            setup.add(Aggregate(id=aggregate_id, schedule_id=schedule_id,
                name="Single deletion blocker", source_identity=source_id,
                source_name="Archive test", source_type="kafka",
                rule={"features": [{"key": "n", "name": "Count", "op": "count"}]},
                rule_hash="a" * 64, original_boundary=stamp.isoformat(), timezone="UTC",
                created_at=stamp, created_by=uuid4(), state="active",
                request_key=uuid4().hex, request_hash="b" * 64,
                semantic_basis="event_time", execution_mode="current"))
            setup.flush()
            started = datetime.now(UTC)
            setup.add(AggregateWindowAttempt(schedule_id=schedule_id, aggregate_id=aggregate_id,
                attempt_id=uuid4(), execution_generation=0, window_index=0,
                origin="online", cohort_key=None, start_utc=stamp,
                end_utc=stamp + timedelta(minutes=1), started_at=started,
                deadline_at=started + timedelta(seconds=10), hard_budget_seconds=10,
                state="running"))
        session.rollback()
        assert deletion.finish_next().status == "completed"
        assert deletion.status_by_id(source_id, first.operation_id).status == "completed"
        assert events.get(source_id, events.ids.encode(unrelated))
        with pytest.raises(DomainError) as unknown_time:
            deletion.enqueue_single(actor, source_id, invalid)
        assert unknown_time.value.code == "archive_deletion_blocked"
        assert events.get(source_id, events.ids.encode(invalid))
        with pytest.raises(DomainError) as removed:
            events.get(source_id, events.ids.encode(selected))
        assert removed.value.code == "event_deleted"

        queued = deletion.enqueue_single(actor, source_id, blocked)
        files_before = len(list(root.rglob("*.eca")))
        second_schedule, second_aggregate = uuid4(), uuid4()
        with database.session_factory.begin() as setup:
            setup.add(AggregateSchedule(id=second_schedule, source_identity=source_id,
                anchor_utc=stamp + timedelta(days=2), duration_seconds=60,
                next_index=0, semantic_basis="event_time"))
            setup.flush()
            setup.add(Aggregate(id=second_aggregate, schedule_id=second_schedule,
                name="Selected event blocker", source_identity=source_id,
                source_name="Archive test", source_type="kafka",
                rule={"features": [{"key": "n", "name": "Count", "op": "count"}]},
                rule_hash="a" * 64, original_boundary=stamp.isoformat(), timezone="UTC",
                created_at=stamp, created_by=uuid4(), state="active",
                request_key=uuid4().hex, request_hash="b" * 64,
                semantic_basis="event_time", execution_mode="current"))
            setup.flush()
            started = datetime.now(UTC)
            setup.add(AggregateWindowAttempt(schedule_id=second_schedule,
                aggregate_id=second_aggregate, attempt_id=uuid4(),
                execution_generation=0, window_index=0, origin="online",
                cohort_key=None, start_utc=stamp + timedelta(days=2),
                end_utc=stamp + timedelta(days=2, minutes=1), started_at=started,
                deadline_at=started + timedelta(seconds=10),
                hard_budget_seconds=10, state="running"))
        session.rollback()
        with pytest.raises(DomainError) as conflict:
            deletion.finish_next()
        assert conflict.value.code == "archive_deletion_failed"
        assert deletion.status_by_id(source_id, queued.operation_id).status == "failed"
        assert events.get(source_id, events.ids.encode(blocked))
        assert len(list(root.rglob("*.eca"))) == files_before
        with database.session_factory.begin() as update_session:
            update_session.get(Aggregate, second_aggregate).state = "archived"
        session.rollback()
        assert deletion.enqueue_single(actor, source_id, blocked).status == "pending"
        assert deletion.finish_next().status == "completed"
        with pytest.raises(DomainError) as gone:
            events.get(source_id, events.ids.encode(blocked))
        assert gone.value.code == "event_deleted"
    finally:
        session.close()


def test_new_event_during_copy_and_confirmed_delete_keeps_its_identity(context):
    _, source_id, _, root = context
    stamp = datetime(2026, 2, 8, tzinfo=UTC)
    first = write_event(context, stamp)
    session, archive, events, deletion = services(context)
    try:
        late_copy = None
        def while_copy(point):
            nonlocal late_copy
            if point == "before_catalog_commit" and late_copy is None:
                late_copy = write_event(context, stamp)
        archive.fault = while_copy
        assert archive.archive_next_page(source_id) == 1
        assert archive.repository.locator(source_id, first) is not None
        assert archive.repository.locator(source_id, late_copy) is None
        archive.fault = lambda _: None
        assert archive.archive_next_page(source_id) == 1
        assert archive.repository.locator(source_id, late_copy) is not None
        assert len(list((root / str(source_id)).rglob("*.eca"))) == 2
        preview = deletion.preview(source_id, stamp, stamp + timedelta(microseconds=1))
        assert preview.event_count == 2
        original = deletion.repository.complete_deletion
        after_start = None
        def while_deleting(*args):
            nonlocal after_start
            after_start = write_event(context, stamp)
            return original(*args)
        deletion.repository.complete_deletion = while_deleting
        result = deletion.confirm(uuid4(), "late-during-command", preview)
        assert result.status == "completed" and result.selected_count == 2
        session.rollback()
        assert events.get(source_id, events.ids.encode(after_start))
        with pytest.raises(DomainError) as removed:
            events.get(source_id, events.ids.encode(first))
        assert removed.value.code == "event_deleted"
        assert len(events.search(source_id, EventSearchRequest()).items) == 1
    finally:
        session.close()


def test_bulk_delete_rejects_copied_and_archive_only_events_across_sources(context):
    database, source_id, _, root = context
    stamp = datetime(2026, 2, 9, tzinfo=UTC)
    copied = write_event(context, stamp)
    other_source, other_connection = uuid4(), uuid4()
    with database.session_factory.begin() as setup:
        setup.add(KafkaConnection(id=other_connection, name=str(other_connection),
                                  bootstrap_servers=["kafka:9092"],
                                  cluster_identity=str(other_connection)))
        setup.flush()
        setup.add(Source(id=other_source, connection_id=other_connection,
                         name="Bulk hot source", topic_name=str(other_source), is_enabled=True))
    hot_context = database, other_source, other_connection, root
    hot = write_event(hot_context, stamp)
    session, archive, events, _ = services(context, allow_release=True)
    try:
        assert copy_all(archive, source_id) == 1
        same_source_hot = write_event(context, stamp + timedelta(days=1))
        bulk = bulk_service(session)
        with pytest.raises(DomainError) as mixed:
            bulk.delete_many(ParsedLogBulkDeleteRequest(source_id=source_id))
        assert mixed.value.code == "parsed_log_bulk_archive_conflict"
        assert mixed.value.status_code == 409
        assert "ECS @timestamp" in mixed.value.message
        assert "/events/sources/{source_id}/deletions/preview" in mixed.value.message
        assert session.get(ParsedLog, copied) is not None
        assert session.get(ParsedLog, same_source_hot) is not None
        assert events.get(source_id, events.ids.encode(copied))
        with pytest.raises(DomainError) as across_sources:
            bulk.delete_many(ParsedLogBulkDeleteRequest(
                processed_from=stamp, processed_to=datetime.now(UTC) + timedelta(days=1)))
        assert across_sources.value.code == "parsed_log_bulk_archive_conflict"
        assert session.get(ParsedLog, hot) is not None
        assert session.get(ParsedLog, same_source_hot) is not None
        assert archive.release_hot(source_id) == 1
        with pytest.raises(DomainError) as archive_only:
            bulk.delete_many(ParsedLogBulkDeleteRequest(source_id=source_id))
        assert archive_only.value.code == "parsed_log_bulk_archive_conflict"
        assert events.get(source_id, events.ids.encode(copied))
        assert session.get(ParsedLog, same_source_hot) is not None
        assert bulk.delete_many(ParsedLogBulkDeleteRequest(
            source_id=source_id,
            timestamp_from=stamp + timedelta(days=1),
            timestamp_to=stamp + timedelta(days=2),
        )).deleted_count == 1
        session.expire_all()
        tally = session.get(SourceStorageTally, source_id)
        assert (tally.copied_events, tally.released_hot, tally.deleted_events,
                tally.deleted_hot) == (1, 1, 1, 1)
        assert session.get(ParsedLog, same_source_hot) is None
        assert events.get(source_id, events.ids.encode(copied))
        assert bulk.delete_many(ParsedLogBulkDeleteRequest(source_id=other_source)).deleted_count == 1
        session.expire_all()
        other_tally = session.get(SourceStorageTally, other_source)
        assert (other_tally.deleted_events, other_tally.deleted_hot) == (1, 1)
        assert session.get(ParsedLog, hot) is None
    finally:
        session.close()


def test_preview_rejects_copy_that_changes_storage_and_bytes(context):
    _, source_id, _, _ = context
    stamp = datetime(2026, 2, 10, tzinfo=UTC)
    event_id = write_event(context, stamp)
    session, archive, events, deletion = services(context)
    try:
        before = deletion.preview(source_id, stamp, stamp + timedelta(seconds=1))
        assert before.hot_count == 1 and before.archive_only_count == 0
        assert copy_all(archive, source_id) == 1
        after = deletion.preview(source_id, stamp, stamp + timedelta(seconds=1))
        assert after.duplicate_count == 1 and after.archive_uncompressed_bytes > 0
        assert before.selection_sha256 != after.selection_sha256
        with pytest.raises(DomainError) as stale:
            deletion.confirm(uuid4(), "before-copy", before)
        assert stale.value.code == "archive_deletion_preview_stale"
        assert events.get(source_id, events.ids.encode(event_id))
    finally:
        session.close()


def test_invalid_ecs_timestamp_is_unknown_in_hot_and_archive_card(context):
    _, source_id, _, _ = context
    event_id = write_event(context, None)
    session, archive, events, _ = services(context, allow_release=True)
    try:
        opaque = events.ids.encode(event_id)
        hot = events.get(source_id, opaque)
        assert hot.event_timestamp is None
        assert hot.details.metadata.backend_processed_at is not None
        assert copy_all(archive, source_id) == 1
        assert archive.release_hot(source_id) == 1
        archived = events.get(source_id, opaque)
        assert archived.event_timestamp is None
        assert archived.details.metadata.backend_processed_at == hot.details.metadata.backend_processed_at
        assert events.get(source_id, opaque).event_timestamp is None
    finally:
        session.close()


def test_bulk_deletion_invalidates_only_affected_source_cursors(context, monkeypatch):
    database, source, connection_id, root = context
    other, untouched = uuid4(), uuid4()
    with database.session_factory.begin() as session:
        for identity in (other, untouched):
            session.add(Source(id=identity, connection_id=connection_id, name=str(identity),
                               topic_name=str(identity), is_enabled=True))
    start = datetime(2026, 2, 12, tzinfo=UTC)
    step = timedelta(minutes=1)
    events_by_source = {}
    cursors = {}
    for identity in (source, other, untouched):
        base = start + (10 * step if identity == untouched else timedelta())
        events_by_source[identity] = [write_event((database, identity, connection_id, root), base + i * step)
                                      for i in range(3)]
        session, _, events, _ = services(context)
        with session:
            page = events.search(identity, EventSearchRequest(limit=1, sort="asc"))
            assert events.ids.decode(page.items[0].id) == events_by_source[identity][0]
            assert page.next_cursor
            cursors[identity] = EventSearchRequest(limit=1, sort="asc", cursor=page.next_cursor)

    def check_cursors(lost):
        for identity, request in cursors.items():
            session, archive, events, _ = services(context)
            with session:
                if identity in lost:
                    with pytest.raises(DomainError) as stale:
                        events.search(identity, request)
                    assert (stale.value.status_code, stale.value.code) == (409, "archive_cursor_stale")
                    assert session.get(EventArchiveTombstone, events_by_source[identity][1]).event_time == start + step
                else:
                    page = events.search(identity, request)
                    assert events.ids.decode(page.items[0].id) == events_by_source[identity][1]
                assert archive.generation(identity) == int(identity in lost)

    bounds = {"timestamp_from": start + step, "timestamp_to": start + 2 * step}
    target = ParsedLogBulkDeleteRequest(source_id=source, **bounds)
    with database.session_factory() as session:
        bulk = bulk_service(session)
        assert bulk.delete_many(ParsedLogBulkDeleteRequest(source_id=untouched, **bounds)).deleted_count == 0

        def fail():
            session.flush()
            raise RuntimeError("transaction cancelled")

        monkeypatch.setattr(bulk.unit_of_work, "commit", fail)
        with pytest.raises(DomainError) as failure:
            bulk.delete_many(target)
        assert failure.value.code == "internal_error"
    check_cursors(set())
    with database.session_factory() as session:
        assert bulk_service(session).delete_many(target).deleted_count == 1
        assert bulk_service(session).delete_many(target).deleted_count == 0
    check_cursors({source})
    # One separate interval across two sources, including a second loss for the first.
    multi_start = start + timedelta(hours=12)
    for identity, offset in ((source, 0), (other, 0), (other, 1)):
        write_event((database, identity, connection_id, root), multi_start + offset * step)
    with database.session_factory() as session:
        assert bulk_service(session).delete_many(ParsedLogBulkDeleteRequest(
            timestamp_from=multi_start, timestamp_to=multi_start + 2 * step)).deleted_count == 3
        archive = SqlAlchemyEventArchiveRepository(session)
        assert [archive.generation(k) for k in (source, other, untouched)] == [2, 1, 0]
    session, _, events, _ = services(context)
    with session:
        with pytest.raises(DomainError) as stale:
            events.search(other, cursors[other])
        assert stale.value.code == "archive_cursor_stale"
        page = events.search(untouched, cursors[untouched])
        assert events.ids.decode(page.items[0].id) == events_by_source[untouched][1]


def test_cursor_keeps_old_snapshot_through_copy_and_release_but_stales_on_delete(context):
    _, source_id, _, _ = context
    stamp = datetime(2026, 2, 12, tzinfo=UTC)
    first = write_event(context, stamp)
    second = write_event(context, stamp + timedelta(minutes=1))
    write_event(context, stamp + timedelta(minutes=2))
    session, archive, events, deletion = services(context, allow_release=True)
    try:
        request = EventSearchRequest(limit=1, sort="asc")
        page = events.search(source_id, request)
        assert events.ids.decode(page.items[0].id) == first
        assert copy_all(archive, source_id) == 3
        after_copy = events.search(source_id, EventSearchRequest(
            limit=1, sort="asc", cursor=page.next_cursor))
        assert events.ids.decode(after_copy.items[0].id) == second
        assert archive.release_hot(source_id) == 3
        after_release = events.search(source_id, EventSearchRequest(
            limit=1, sort="asc", cursor=page.next_cursor))
        assert events.ids.decode(after_release.items[0].id) == second
        preview = deletion.preview(source_id, stamp, stamp + timedelta(seconds=1))
        assert deletion.confirm(uuid4(), "cursor-delete", preview).status == "completed"
        with pytest.raises(DomainError) as stale:
            events.search(source_id, EventSearchRequest(
                limit=1, sort="asc", cursor=page.next_cursor))
        assert stale.value.code == "archive_cursor_stale"
    finally:
        session.close()


def test_bulk_hot_only_unknown_response_does_not_create_archive_copy(context):
    _, source_id, _, _ = context
    event_id = write_event(context, datetime(2026, 2, 13, tzinfo=UTC))
    session, archive, _, _ = services(context)
    try:
        bulk = bulk_service(session)
        real_uow = bulk.unit_of_work

        class LostResponse:
            def commit(self):
                real_uow.commit()
                raise RuntimeError("lost response")

            def rollback(self):
                real_uow.rollback()

        bulk.unit_of_work = LostResponse()
        with pytest.raises(DomainError) as unknown:
            bulk.delete_many(ParsedLogBulkDeleteRequest(source_id=source_id))
        assert unknown.value.code == "internal_error"
        session.expire_all()
        assert session.get(ParsedLog, event_id) is None
        assert archive.repository.locator(source_id, event_id) is None
        assert bulk_service(session).delete_many(
            ParsedLogBulkDeleteRequest(source_id=source_id)).deleted_count == 0
    finally:
        session.close()


def test_removed_source_keeps_range_deletion_marker_and_direct_410(context):
    database, source_id, _, _ = context
    stamp = datetime(2026, 2, 14, tzinfo=UTC)
    event_id = write_event(context, stamp)
    session, archive, events, deletion = services(context, allow_release=True)
    try:
        assert copy_all(archive, source_id) == 1
        assert archive.release_hot(source_id) == 1
        preview = deletion.preview(source_id, stamp, stamp + timedelta(seconds=1))
        assert deletion.confirm(uuid4(), "remove-whole-history", preview).status == "completed"
        with database.session_factory.begin() as remove:
            remove.delete(remove.get(Source, source_id))
        session.rollback()  # A subsequent API request gets a fresh transaction.
        service = EventQueryServiceImpl(events.repository, {"kafka": events})
        response = Response()
        page = search_events(source_id, EventSearchRequest(), (), service, response)
        assert page.items == []
        assert response.headers["X-Event-History-Deleted"] == "true"
        with pytest.raises(DomainError) as deleted:
            get_event(source_id, events.ids.encode(event_id), (), service)
        assert deleted.value.code == "event_deleted" and deleted.value.status_code == 410
        with pytest.raises(DomainError) as unknown:
            search_events(uuid4(), EventSearchRequest(), (), service, Response())
        assert unknown.value.code == "source_not_found"
    finally:
        session.close()


def test_late_event_with_same_ecs_time_survives_range_deletion(context):
    _, source_id, _, _ = context
    stamp = datetime(2026, 2, 15, tzinfo=UTC)
    removed = write_event(context, stamp)
    session, archive, events, deletion = services(context)
    try:
        assert copy_all(archive, source_id) == 1
        preview = deletion.preview(source_id, stamp, stamp + timedelta(seconds=1))
        assert deletion.confirm(uuid4(), "delete-before-late", preview).status == "completed"
        late = write_event(context, stamp, raw="late event")
        session.rollback()
        service = EventQueryServiceImpl(events.repository, {"kafka": events})
        response = Response()
        page = search_events(source_id, EventSearchRequest(), (), service, response)
        assert [events.ids.decode(item.id) for item in page.items] == [late]
        assert response.headers["X-Event-History-Deleted"] == "true"
        assert get_event(source_id, events.ids.encode(late), (), service).details.raw == "late event"
        with pytest.raises(DomainError) as deleted:
            get_event(source_id, events.ids.encode(removed), (), service)
        assert deleted.value.code == "event_deleted"
    finally:
        session.close()


def test_removed_source_keeps_hot_only_unknown_time_deletion_marker(context):
    database, source_id, _, _ = context
    event_id = write_event(context, None)
    session, archive, events, _ = services(context)
    try:
        command = LocalEventDeletionService(
            events.repository, events.repository, events.ids,
            SqlAlchemyParsedLogRepository(session), SqlAlchemyUnitOfWork(session),
            archive.repository,
        )
        command.delete(source_id, events.ids.encode(event_id))
        with database.session_factory.begin() as remove:
            remove.delete(remove.get(Source, source_id))
        session.rollback()
        service = EventQueryServiceImpl(events.repository, {"kafka": events})
        response = Response()
        assert search_events(source_id, EventSearchRequest(), (), service, response).items == []
        assert response.headers["X-Event-History-Deleted"] == "true"
        with pytest.raises(DomainError) as deleted:
            get_event(source_id, events.ids.encode(event_id), (), service)
        assert deleted.value.code == "event_deleted" and deleted.value.status_code == 410
    finally:
        session.close()
