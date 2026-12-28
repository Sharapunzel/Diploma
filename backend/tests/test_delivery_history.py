"""History publication races and rollback on a real PostgreSQL database."""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Event
from time import perf_counter
from uuid import UUID

import pytest
from pipeline_cost import SOURCE, START, new_history, scan_pass, seed
from sqlalchemy import text

from app.aggregate_composition import build_aggregate_service
from app.aggregation.event_time import OperationBudget
from app.ecs import PackagedEcsCatalog
from app.services.implementations.delivery_history import refresh_history


def test_incremental_hot_batches(isolated_migration_database, monkeypatch):
    _, db = isolated_migration_database
    seed(db, 0, 1)
    with db.session_factory() as session:
        api = build_aggregate_service(session, PackagedEcsCatalog.load())
        repo = api.repository
        budget = OperationBudget(60)
        assert refresh_history(repo, api.uow, SOURCE, budget) == 256
        seed(db, 1, 64, analyze=False)
        for offset in range(64, 1280, 64):
            seed(db, offset, offset + 64, analyze=False)
            assert refresh_history(repo, api.uow, SOURCE, budget) == 0
            with api.uow.read_snapshot():
                assert repo._certified(SOURCE, budget).total == offset+64

        reference = datetime.now(UTC)

        def exact():
            end = START + timedelta(seconds=300)
            groups = repo.event_cohorts(SOURCE, START, end, reference, budget, 65536)
            return sorted(groups, key=str)

        with api.uow.read_snapshot():
            observed = exact()
            with monkeypatch.context() as patch:
                patch.setattr(repo, "_certified", lambda *_: None)
                assert observed == exact()
        # Delete an extremum and then hit every bucket again. None of the
        # appends may turn that dirty range into an apparently current proof.
        with db.engine.begin() as writer:
            writer.execute(text("DELETE FROM logs.parsed_logs WHERE kafka_offset=0 AND kafka_partition=0"))
        for offset in range(1280, 5376, 1024):
            seed(db, offset, offset+1024, analyze=False)
        with api.uow.read_snapshot():
            assert repo._certified(SOURCE, budget) is None
            assert repo.event_source_rows(SOURCE, budget) == 5375
        assert refresh_history(repo, api.uow, SOURCE, budget) == 1
        with api.uow.read_snapshot():
            assert repo._certified(SOURCE, budget).total == 5375
            corrected = exact()
            with monkeypatch.context() as patch:
                patch.setattr(repo, "_certified", lambda *_: None)
                assert corrected == exact()


def test_rebuild_races(isolated_migration_database):
    _, database = isolated_migration_database
    seed(database, 0, 3000)
    with database.session_factory() as session:
        api = build_aggregate_service(session, PackagedEcsCatalog.load())
        repo = api.repository

        def rebuild():
            return refresh_history(repo, api.uow, SOURCE, OperationBudget(10))

        def candidate():
            with api.uow.read_snapshot():
                return repo.prepare_history(SOURCE, OperationBudget(10))

        def version():
            with database.engine.connect() as conn:
                return conn.scalar(text("SELECT version FROM logs.source_history"))

        def check(total):
            with api.uow.read_snapshot():
                assert session.scalar(text("SELECT sum(event_count) FROM logs.history_ranges")) == total
                assert session.scalar(text("SELECT count(*) FROM logs.history_ranges "
                    "WHERE built_version=version")) == 256
                assert session.scalar(text("SELECT sum(event_count) FROM logs.delivery_summaries")) == total
                assert repo.event_source_rows(SOURCE, OperationBudget(5)) == total
                assert len(repo.event_cohorts(SOURCE, START, START + timedelta(seconds=300),
                    datetime.now(UTC), OperationBudget(5), 65536)) == 3

        first = candidate()
        seed(database, 3000, 3001)
        assert repo.publish_history(first, OperationBudget(5)) == 255
        api.uow.commit()
        with api.uow.read_snapshot():
            assert repo._certified(SOURCE, OperationBudget(5)) is None
            assert repo.event_source_rows(SOURCE, OperationBudget(5)) == 3001
        assert rebuild() == 1
        check(3001)
        initial = version()
        delete = text("DELETE FROM logs.parsed_logs WHERE kafka_partition=0 AND kafka_offset=0")
        with database.engine.connect() as conn:
            conn.execute(delete)
            assert conn.scalar(text("SELECT version FROM logs.source_history")) > initial
            conn.rollback()
        assert version() == initial and rebuild() == 0
        with database.engine.begin() as conn:
            conn.execute(text("UPDATE logs.processed_kafka_records SET kafka_topic_identity='next' "
                              "WHERE kafka_partition=0 AND kafka_offset=0"))
        stale = candidate()
        with database.engine.begin() as conn:
            conn.execute(delete)
        assert repo.publish_history(stale, OperationBudget(5)) == 0
        api.uow.rollback()
        assert rebuild() == 1
        check(3000)
        with database.engine.begin() as conn:
            conn.execute(text("DELETE FROM logs.parsed_logs"))
        assert rebuild() > 0
        with api.uow.read_snapshot():
            assert session.scalar(text("SELECT count(*) FROM logs.delivery_summaries")) == 0
            assert repo.event_source_rows(SOURCE, OperationBudget(5)) == 0


def test_scan_proof_guards(isolated_migration_database, monkeypatch):
    _, db = isolated_migration_database
    seed(db, 0, 1000)
    with db.session_factory() as session:
        api = build_aggregate_service(session, PackagedEcsCatalog.load())
        repo = api.repository
        budget = OperationBudget(30)
        reference = datetime.now(UTC)

        def verify(eligible, stamp=reference):
            with api.uow.read_snapshot():
                assert (repo._uniform_provenance(SOURCE, stamp, budget) is not None) == eligible
                for kwargs in ({}, {"buckets": [0, 4, 17, 255]}):
                    page = repo.scan_page(SOURCE, None, stamp, budget, **kwargs)
                    with monkeypatch.context() as patch:
                        patch.setattr(repo, "_certified", lambda *_: None)
                        assert page == repo.scan_page(SOURCE, None, stamp, budget, **kwargs)

        assert refresh_history(repo, api.uow, SOURCE, budget) == 256
        verify(True)
        verify(False, START)
        for sql, eligible in (
            ("UPDATE logs.processed_kafka_records SET kafka_topic_identity='next' WHERE kafka_partition=1", False),
            ("UPDATE logs.processed_kafka_records SET kafka_topic_identity=NULL", True),
            ("UPDATE logs.parsed_logs SET processed_record_id=NULL WHERE kafka_offset=1", False),
        ):
            with db.engine.begin() as writer:
                writer.execute(text(sql))
            verify(False)
            assert refresh_history(repo, api.uow, SOURCE, budget)
            verify(eligible)


def test_summary_exact_same_snapshot(isolated_migration_database, monkeypatch):
    _, database = isolated_migration_database
    seed(database, 0, 3000)
    with database.engine.begin() as conn:
        conn.execute(text("""UPDATE logs.parsed_logs SET ecs_data='{"@timestamp":"bad"}'
            WHERE kafka_offset=5 AND kafka_partition=1"""))
        conn.execute(text("""UPDATE logs.processed_kafka_records SET kafka_topic_identity='next'
            WHERE kafka_offset>200 AND kafka_partition=0"""))
        conn.execute(text("""UPDATE logs.parsed_logs SET processed_record_id=NULL
            WHERE kafka_partition=1 AND kafka_offset=8"""))
    with database.session_factory() as session:
        api = build_aggregate_service(session, PackagedEcsCatalog.load())
        repo = api.repository
        budget = OperationBudget(30)
        assert refresh_history(repo, api.uow, SOURCE, budget) == 256

        def proof(reference):
            result = [repo.event_source_rows(SOURCE, budget)]
            for offset in (0, 60, 300, 86399, 86400, 86500):
                start = START + timedelta(seconds=offset)
                groups = repo.event_cohorts(SOURCE, start, start + timedelta(seconds=60),
                                            reference, budget, 65536)
                result.append(sorted(groups, key=str))
            for shift in (-1, 0, 1):
                load = datetime(2021, 1, 2, tzinfo=UTC) + timedelta(microseconds=shift)
                result.append(repo.received_facts(SOURCE, load, load, reference, budget))
            return result

        with api.uow.read_snapshot():
            reference = datetime.now(UTC)
            assert repo._summary_visible(SOURCE, reference, budget)
            assert not repo._summary_visible(SOURCE, START, budget)
            actual = proof(reference)
            assert actual[-2]["exclusions"] == {"event_time_invalid": 1, "event_time_unknown_provenance": 1}
            with monkeypatch.context() as patch:
                patch.setattr(repo, "_certified", lambda *_: None)
                assert proof(reference) == actual
            seed(database, 3000, 3001)
            # A correction forces the exact path even after an incremental insert.
            with database.engine.begin() as writer:
                writer.execute(text("UPDATE logs.parsed_logs SET created_at=created_at "
                    "WHERE kafka_partition=0 AND kafka_offset=1000"))
            assert proof(reference) == actual
        with api.uow.read_snapshot():
            assert repo._certified(SOURCE, budget) is None
            assert repo.event_source_rows(SOURCE, budget) == 3001
        assert refresh_history(repo, api.uow, SOURCE, budget) == 1
        with database.engine.begin() as conn:
            conn.execute(text("DELETE FROM logs.delivery_exceptions"))
        with api.uow.read_snapshot():
            assert repo._certified(SOURCE, budget) is None
            assert proof(reference)[-2] == actual[-2]


@pytest.mark.parametrize("reuse", [False, True])
def test_scan_while_writing(isolated_migration_database, capsys, monkeypatch, reuse):
    _, db = isolated_migration_database
    seed(db, 0, 3000)
    catalog = PackagedEcsCatalog.load()
    with db.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        cards = [new_history(api, n, str(n))[0] for n in (300, 900)]
    seen = {card.id: set() for card in cards}
    commits = []
    stop = Event()
    ready = Event()

    def write():
        offset = 3000
        while not stop.is_set():
            seed(db, offset, offset + 2, analyze=False)
            offset += 2
            commits.append(perf_counter())
            ready.set()
            stop.wait(.025)
        return offset

    def capture(repo):
        save = repo.save_scan_page
        if not reuse:
            from app.repositories.sqlalchemy.aggregate_coverage import CoveragePage

            def read(aggregate, source, schedule, generation, after, reference, budget):
                return CoveragePage(repo.schedule(schedule).scan_cycle, {}, [], {}, False,
                                    repo.scan_page(source, after, reference, budget))

            def publish(aggregate, schedule, page, reference, budget):
                repo.save_scan_page(aggregate, schedule, page.rows, reference, budget)
                schedule.scan_after = page.rows[-1]["event_id"] if len(page.rows) == 500 else None
                schedule.scan_cycle += int(len(page.rows) < 500)

            monkeypatch.setattr(repo, "coverage_page", read)
            monkeypatch.setattr(repo, "publish_coverage", publish)

        def observe(aggregate, schedule, rows, reference, budget):
            save(aggregate, schedule, rows, reference, budget)
            seen[aggregate.id].update(r["event_id"] for r in rows)

        monkeypatch.setattr(repo, "save_scan_page", observe)

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(write)
        try:
            assert ready.wait(5)
            for card in cards:
                # Resume from the committed cursor in a fresh session.
                started = perf_counter()
                with db.session_factory() as session:
                    api = build_aggregate_service(session, catalog)
                    capture(api.repository)
                    first = api._execution_service()._scan(card.id, UUID(SOURCE), card.schedule_id,
                                                           card.execution_generation, None)
                    assert first["records"] == 500
                with db.session_factory() as session:
                    api = build_aggregate_service(session, catalog)
                    capture(api.repository)
                    count, times = scan_pass(api, card)
                    assert 2500 <= count < 3000
                    assert len(times) <= 7
                    initial = perf_counter() - started
                    repeated, pages = scan_pass(api, card)
                    with capsys.disabled():
                        print("scan live", reuse, card.duration_seconds, count + 500, initial, repeated,
                              len(pages), sum(pages), len(commits), flush=True)
                    assert repeated < 3000 if reuse else repeated >= 3000
                assert sum(at > started for at in commits) >= 2
        finally:
            stop.set()
        total = future.result()
    with db.engine.connect() as conn:
        expected = set(conn.scalars(text("SELECT id FROM logs.parsed_logs")))
    assert len(expected) == total
    for card in cards:
        with db.session_factory() as session, capsys.disabled():
            api = build_aggregate_service(session, catalog)
            capture(api.repository)
            count, times = scan_pass(api, card)
            print("scan catchup", card.duration_seconds, total, len(commits), count, sum(times), flush=True)
            assert count < total if reuse else count == total
            assert seen[card.id] == expected
            if not reuse:
                continue
            assert scan_pass(api, card)[0] == 0
            # Insert new coordinates on both sides of any prior page.
            with db.engine.begin() as writer:
                writer.execute(text("""UPDATE logs.parsed_logs SET id=CASE WHEN kafka_partition=0
                    THEN '00000000-0000-0000-0000-000000000001'::uuid
                    ELSE 'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid END
                    WHERE kafka_offset=0 AND kafka_partition IN (0,1)"""))
            seen[card.id].clear()
            assert 2 <= scan_pass(api, card)[0] < total
            assert {UUID(int=1), UUID(int=2**128-1)} <= seen[card.id]
            assert scan_pass(api, card)[0] == 0
            with db.engine.begin() as writer:
                writer.execute(text("""UPDATE logs.parsed_logs SET id=md5('event'||kafka_partition)::uuid
                    WHERE kafka_offset=0 AND kafka_partition IN (0,1)"""))


def test_coverage_expires_without_writes(isolated_migration_database, monkeypatch):
    _, database = isolated_migration_database
    seed(database, 0, 600)
    with database.session_factory() as session:
        api = build_aggregate_service(session, PackagedEcsCatalog.load())
        card, _ = new_history(api, 300, "visibility")
        monkeypatch.setattr(api.repository, "now", lambda: START + timedelta(seconds=300))
        assert scan_pass(api, card)[0] == 600
        assert scan_pass(api, card)[0] == 0
        count = text("SELECT count(*) FROM logs.aggregate_time_exclusions WHERE aggregate_id=:id")
        assert session.scalar(count, {"id": card.id}) == 570
        monkeypatch.setattr(api.repository, "now", lambda: START + timedelta(days=1))
        assert scan_pass(api, card)[0] >= 570
        assert session.scalar(count, {"id": card.id}) == 0
        assert scan_pass(api, card)[0] == 0
