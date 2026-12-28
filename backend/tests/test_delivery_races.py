"""An invisible event link becomes visible while the processing writer waits."""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, timedelta
from time import monotonic
from uuid import uuid4

import pytest
from pipeline_cost import REFERENCE, SOURCE, START, new_history, scan_pass, seed
from sqlalchemy import delete, text
from test_entity_detector_migration import migration

from app.aggregate_composition import build_aggregate_service
from app.aggregation.event_time import OperationBudget
from app.ecs import PackagedEcsCatalog
from app.models import (
    Aggregate,
    AggregateSchedule,
    EventArchiveEvent,
    EventArchiveFrame,
    EventArchivePart,
    ParsedLog,
    ProcessedKafkaRecord,
)
from app.services.implementations.delivery_history import refresh_history


def link(session, row, archive):
    if not archive:
        session.execute(ParsedLog.__table__.insert(), dict(row))
        return
    # Only the catalog is needed for evidence. No archive files or worker.
    part = uuid4()
    stamp = row.event_time_utc.replace(tzinfo=UTC)
    session.add(EventArchivePart(id=part, source_identity=row.source_identity, event_day=stamp.date(),
        relative_path="synthetic", format_version=1, event_count=1, min_event_time=stamp, max_event_time=stamp,
        uncompressed_bytes=64, file_bytes=32, index_bytes=64, file_sha256="a"*64, sealed_at=stamp))
    session.flush()
    session.add(EventArchiveFrame(part_id=part, ordinal=0, file_offset=24, compressed_bytes=8,
        uncompressed_bytes=64, event_count=1, raw_sha256="b"*64, min_event_time=stamp, max_event_time=stamp))
    session.flush()
    session.add(EventArchiveEvent(event_id=row.id, part_id=part, frame_ordinal=0, event_time=stamp,
        serialized_bytes=64, **{key: row[key] for key in ("source_id", "source_identity", "connection_id",
            "processed_record_id", "kafka_topic", "kafka_partition", "kafka_offset",
            "backend_processed_at", "created_at")}))
    session.flush()


def compare(api, row, correction, monkeypatch, *, certified):
    repo = api.repository
    budget = OperationBudget(10)

    def read():
        loaded = row.backend_processed_at
        return (list(repo.event_cohorts(SOURCE, START, START + timedelta(seconds=300), REFERENCE, budget, 65536)),
                repo.received_facts(SOURCE, loaded, loaded, REFERENCE, budget),
                repo.event_source_rows(SOURCE, budget), repo.scan_page(SOURCE, None, REFERENCE, budget))

    with api.uow.read_snapshot():
        actual = read()
        with monkeypatch.context() as patch:
            patch.setattr(repo, "_certified", lambda *_: None)
            assert actual == read()
        assert (repo._certified(SOURCE, budget) is not None) == certified
        groups, _, total, page = actual
        assert total == len(page) == 1 and page[0]["event_id"] == row.id
        assert len(groups) == int(correction != "failed")
        assert page[0]["reason"] == ("event_time_unknown_provenance" if correction == "failed" else None)
        assert page[0]["kafka_topic_identity"] == ("next" if correction == "next" else "generation")


def correction_after_link(db, first, correction, order):
    change = {"failed": "result_status='failed'", "next": "kafka_topic_identity='next'"}[correction]
    pid = first.scalar(text("SELECT pg_backend_pid()"))
    if order == "sequential":
        first.commit()  # Even B's first query must start after A has committed.
    with db.engine.connect() as second, ThreadPoolExecutor(max_workers=1) as pool:
        other = second.scalar(text("SELECT pg_backend_pid()"))
        second.execute(text("SET LOCAL statement_timeout='10s'"))

        def update():
            assert second.execute(text(f"UPDATE logs.processed_kafka_records SET {change}")).rowcount == 1
            if order == "rollback":
                second.rollback()
            else:
                second.commit()

        if order == "sequential":
            update()
            return
        future = pool.submit(update)
        try:
            deadline = monotonic() + 5
            blocked = text("SELECT :pid = ANY(pg_blocking_pids(:other))")
            while not first.scalar(blocked, {"pid": pid, "other": other}):
                assert monotonic() < deadline and not future.done(), "writer B did not wait for A"
            first.commit()
        finally:
            first.rollback()
        future.result(timeout=10)


def prepare(db, api, archive, correction, order):
    seed(db, 0, 1)
    card, _ = new_history(api, 300, "Race", expected_features=(1, 0))
    with db.engine.begin() as writer:
        row = writer.execute(delete(ParsedLog).returning(*ParsedLog.__table__.columns)).mappings().one()
    budget = OperationBudget(30)
    # Preview has already initialized all 256 ranges. Deleting the single
    # event dirties just its bucket, leaving 256 certified empty ranges.
    assert refresh_history(api.repository, api.uow, SOURCE, budget) == 1
    with api.uow.read_snapshot():
        assert api.repository._certified(SOURCE, budget).total == 0

    with db.session_factory() as first:
        link(first, row, archive)
        # Publish real coverage at A's version. Only B can invalidate it.
        repo = build_aggregate_service(first, PackagedEcsCatalog.load()).repository
        page = repo.coverage_page(card.id, SOURCE, card.schedule_id, card.execution_generation,
                                  None, REFERENCE, budget)
        assert len(page.rows) == 1
        repo.publish_coverage(first.get(Aggregate, card.id), first.get(AggregateSchedule, card.schedule_id),
                              page, REFERENCE, budget)
        first.flush()
        correction_after_link(db, first, correction, order)
    return row, card


@pytest.mark.parametrize("archive", [False, True], ids=["hot", "locator"])
@pytest.mark.parametrize("correction", ["failed", "next"])
@pytest.mark.parametrize("order", ["concurrent", "sequential", "rollback"])
def test_processing_change(isolated_migration_database, monkeypatch, archive, correction, order):
    _, db = isolated_migration_database
    with db.session_factory() as session:
        api = build_aggregate_service(session, PackagedEcsCatalog.load())
        row, card = prepare(db, api, archive, correction, order)
        committed = order != "rollback"
        effective = correction if committed else None
        compare(api, row, effective, monkeypatch, certified=not (archive or committed))
        assert refresh_history(api.repository, api.uow, SOURCE, OperationBudget(10)) == int(archive or committed)
        compare(api, row, effective, monkeypatch, certified=True)
        assert scan_pass(api, card)[0] == int(committed)
        assert scan_pass(api, card)[0] == 0
        assert session.scalar(text("SELECT count(*) FROM logs.aggregate_time_exclusions")) == int(effective == "failed")


def test_upgrade_discards_stale_proofs(isolated_migration_database, monkeypatch):
    url, db = isolated_migration_database
    assert migration(url, "downgrade", "0058_detector_replay").returncode == 0
    with db.session_factory() as session:
        api = build_aggregate_service(session, PackagedEcsCatalog.load())
        row, card = prepare(db, api, False, "failed", "concurrent")
        with api.uow.read_snapshot():
            assert api.repository._certified(SOURCE, OperationBudget(10)).exceptions == 0
        assert scan_pass(api, card)[0] == 0
        assert migration(url, "upgrade", "head").returncode == 0
        compare(api, row, "failed", monkeypatch, certified=False)
        assert scan_pass(api, card)[0] == 1
        assert refresh_history(api.repository, api.uow, SOURCE, OperationBudget(10)) == 256
        compare(api, row, "failed", monkeypatch, certified=True)
        assert scan_pass(api, card)[0] == 0


def test_locator_outlives_processing_record(isolated_migration_database, monkeypatch):
    _, db = isolated_migration_database
    with db.session_factory() as session:
        api = build_aggregate_service(session, PackagedEcsCatalog.load())
        row, card = prepare(db, api, True, "next", "rollback")
        repo = api.repository
        budget = OperationBudget(30)
        assert refresh_history(repo, api.uow, SOURCE, budget) == 1
        compare(api, row, None, monkeypatch, certified=True)
        assert scan_pass(api, card)[0] == 0
        table = ProcessedKafkaRecord.__table__
        with db.engine.begin() as writer:
            original = writer.execute(delete(table).returning(*table.columns)).mappings().one()
        with api.uow.read_snapshot():
            assert repo._certified(SOURCE, budget) is None
            assert repo.scan_page(SOURCE, None, REFERENCE, budget)[0]["reason"] == "event_time_unknown_provenance"
        assert refresh_history(repo, api.uow, SOURCE, budget) == 1
        assert scan_pass(api, card)[0] == 1
        assert scan_pass(api, card)[0] == 0
        with db.engine.begin() as writer:
            writer.execute(table.insert(), {**original, "kafka_topic_identity": "next"})
        compare(api, row, "next", monkeypatch, certified=False)
        assert refresh_history(repo, api.uow, SOURCE, budget) == 1
        compare(api, row, "next", monkeypatch, certified=True)
        assert scan_pass(api, card)[0] == 1
        assert scan_pass(api, card)[0] == 0
        assert session.scalar(text("SELECT count(*) FROM logs.aggregate_time_exclusions")) == 0
