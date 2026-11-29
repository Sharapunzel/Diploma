"""Archive copy/read/delete against an isolated migrated PostgreSQL database."""

import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from fastapi import Response
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.engine import make_url

from app.adapters.event_archive_files import ArchiveFileError, ArchiveFileStore
from app.api.v1.endpoints.events import get_event, search_events
from app.core.errors import DomainError
from app.db import Database
from app.ecs import PackagedEcsCatalog
from app.models import (
    Aggregate,
    AggregateSchedule,
    AggregateWindowAttempt,
    EventArchiveEvent,
    KafkaConnection,
    ParsedLog,
    ProcessedKafkaRecord,
    Source,
)
from app.repositories.sqlalchemy import SqlAlchemyUnitOfWork
from app.repositories.sqlalchemy.aggregates import SqlAlchemyAggregateRepository
from app.repositories.sqlalchemy.event_archive import SqlAlchemyEventArchiveRepository
from app.repositories.sqlalchemy.events import SqlAlchemyEventQueryRepository
from app.repositories.sqlalchemy.parsed_logs import SqlAlchemyParsedLogRepository
from app.repositories.sqlalchemy.processing import SqlAlchemyProcessingRepository
from app.schemas.events import EventSearchRequest
from app.schemas.parsed_logs import ParsedLogBulkDeleteRequest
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


def write_event(context, stamp: datetime | None, *, raw="synthetic", action="login") -> UUID:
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
                               "network": {"bytes": 42}, "source": {"ip": "192.0.2.10"},
                               "process": {"entry_leader": {"same_as_process": True}},
                               "tags": ["alpha", "beta"]},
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
        mixed = events.search(source_id, request)
        assert [events.ids.decode(item.id) for item in mixed.items] == [
            events.ids.decode(item.id) for item in before.items
        ]
        assert events.get(source_id, events.ids.encode(first)).details.raw == "first"
        assert archive.release_hot(source_id) == 3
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
        assert deletion.status(actor, "retry").status == "completed"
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
        bulk = bulk_service(session)
        with pytest.raises(DomainError) as mixed:
            bulk.delete_many(ParsedLogBulkDeleteRequest(source_id=source_id))
        assert mixed.value.code == "parsed_log_bulk_archive_conflict"
        assert events.get(source_id, events.ids.encode(copied))
        with pytest.raises(DomainError) as across_sources:
            bulk.delete_many(ParsedLogBulkDeleteRequest(
                processed_from=stamp, processed_to=datetime.now(UTC) + timedelta(days=1)))
        assert across_sources.value.code == "parsed_log_bulk_archive_conflict"
        assert archive.release_hot(source_id) == 1
        with pytest.raises(DomainError) as archive_only:
            bulk.delete_many(ParsedLogBulkDeleteRequest(source_id=source_id))
        assert archive_only.value.code == "parsed_log_bulk_archive_conflict"
        assert events.get(source_id, events.ids.encode(copied))
        assert bulk.delete_many(ParsedLogBulkDeleteRequest(source_id=other_source)).deleted_count == 1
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
