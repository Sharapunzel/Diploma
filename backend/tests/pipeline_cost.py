"""Opt-in short SQL series on reproducible data. Use backend-db --pytest."""

import json
from datetime import UTC, datetime, timedelta
from time import perf_counter
from uuid import UUID, uuid4

from sqlalchemy import event, text

from app.aggregate_composition import build_aggregate_service
from app.aggregation.event_time import MAX_MEMORY_BYTES, OperationBudget
from app.ecs import PackagedEcsCatalog
from app.schemas.aggregates import AggregatePreviewRequest, CreateAggregateRequest
from app.services.implementations.delivery_history import refresh_history

SOURCE = "28d365ba-cc82-4c7f-bbca-47dc01837e91"
CONNECTION = "6a0ad773-4a2f-4aa9-a149-0007d1436fd2"
START = datetime(2020, 1, 1, tzinfo=UTC)
REFERENCE = datetime(2025, 1, 1, tzinfo=UTC)


def seed(database, first, last, *, analyze=True, source=SOURCE, connection=CONNECTION):
    with database.engine.begin() as conn:
        args = {"s": source, "c": connection, "first": first, "last": last}
        if not first:
            conn.execute(text("""INSERT INTO app.kafka_connections(id,name,bootstrap_servers)
                VALUES (:c,'synthetic',ARRAY['isolated.invalid:9092'])"""), args)
            conn.execute(text("""INSERT INTO app.sources(id,name,connection_id,topic_name)
                VALUES (:s,'synthetic',:c,'cost')"""), args)
        conn.execute(text("""INSERT INTO logs.processed_kafka_records
            (id,source_id,connection_id,connection_identity,kafka_topic,kafka_topic_identity,
             kafka_partition,kafka_offset,result_status,backend_received_at,backend_processed_at)
            SELECT md5('record'||i)::uuid,:s,:c,:c,'cost','generation',i%3,i/3,
                   'complete','2021-01-01Z','2021-01-02Z'
            FROM generate_series(:first,:last-1) i"""), args)
        conn.execute(text("""INSERT INTO logs.parsed_logs
            (id,source_id,connection_id,normalizer_version,normalizer_name,source_name,
             connection_name,kafka_topic,kafka_partition,kafka_offset,deduplication_key,
             processed_record_id,fluent_bit_collected_at,backend_received_at,backend_processed_at,
             raw,ecs_data,created_at)
            SELECT md5('event'||i)::uuid,:s,:c,1,'cost','synthetic','synthetic','cost',
                i%3,i/3,'key'||i,md5('record'||i)::uuid,'2021-01-01Z','2021-01-01Z',
                '2021-01-02Z','synthetic',jsonb_build_object('@timestamp',
                    CASE WHEN i<30 THEN '2020-01-01T00:01:00Z' ELSE '2020-01-02T00:00:00Z' END,
                    'network',jsonb_build_object('bytes',i)), '2021-01-02Z'
            FROM generate_series(:first,:last-1) i"""), args)
        if analyze:
            conn.execute(text("ANALYZE logs.parsed_logs, logs.processed_kafka_records"))


def storage(database):
    with database.engine.connect() as conn:
        return conn.execute(text("""SELECT pg_current_wal_insert_lsn() - '0/0'::pg_lsn,
            pg_database_size(current_database()), sum(pg_indexes_size(oid))
            FROM pg_class WHERE relnamespace IN ('app'::regnamespace,'logs'::regnamespace)
              AND relkind='r'""")).one()


def write_sample(database, label, count, write):
    before = storage(database)
    start = perf_counter()
    write()
    elapsed = perf_counter() - start
    after = storage(database)
    print("write sample", label, count, elapsed, count / elapsed,
          *[int(b - a) for a, b in zip(before, after, strict=True)], flush=True)


def test_write_cost(isolated_migration_database, capsys):
    """Fixed UUID batches and separately the production normalizer + durable writer."""
    from test_durable_processing import _batch, _context, _service

    _, database = isolated_migration_database
    with capsys.disabled():
        for start in range(0, 6000, 1000):
            write_sample(database, "sql", 1000,
                         lambda start=start: seed(database, start, start + 1000, analyze=False))
        connection, source, _ = _context(database)
        records = _batch(connection, 640)
        with database.session_factory() as session:
            processor = _service(session)

            def submit(batch):
                result = processor.process_batch(source, batch)
                assert [item.outcome for item in result] == ["stored_complete"] * len(batch)

            for start in range(0, len(records), 64):
                write_sample(database, "processing", 64,
                             lambda start=start: submit(records[start:start + 64]))
            assert session.scalar(text("SELECT count(*) FROM logs.parsed_logs")) == 6640
            assert session.scalar(text("SELECT count(*) FROM logs.availability_markers")) == 640


def test_append_cost(isolated_migration_database, capsys):
    """Same nonempty event window as history grows under a stream of appends."""
    database = isolated_migration_database[1]
    with capsys.disabled(), database.session_factory() as session:
        catalog = PackagedEcsCatalog.load()
        api = build_aggregate_service(session, catalog)
        repo = api.repository
        start = 0
        for size in (30000, 200000):
            seed(database, start, size)
            refresh_history(repo, api.uow, SOURCE, OperationBudget(60))
            for offset in range(10):
                start = size + 64 * offset
                write_sample(database, "append", 64,
                             lambda start=start: seed(database, start, start+64, analyze=False))
            start += 64
            with api.uow.read_snapshot():
                print("proof after append", start, repo._certified(SOURCE, OperationBudget(5)) is not None)
            series(database, catalog, SOURCE, START, 300, start, REFERENCE)
            write_sample(database, "refresh", start, lambda: refresh_history(
                repo, api.uow, SOURCE, OperationBudget(60)))


def plan_nodes(plan):
    yield [plan["Node Type"], plan.get("Relation Name", plan.get("Index Name")),
           plan["Actual Rows"], plan["Actual Loops"], plan["Shared Hit Blocks"],
           plan["Shared Read Blocks"], plan["Temp Written Blocks"]]
    for child in plan.get("Plans", []):
        yield from plan_nodes(child)


def series(database, catalog, source, start, duration, count, reference, repeats=3):
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        repo = api.repository
        plans, samples = [], []
        end = start + timedelta(seconds=duration)

        def capture(conn, cursor, statement, params, ctx, many):
            if any(name in statement for name in ("parsed_logs", "delivery_summaries", "delivery_exceptions")) and statement.lstrip().startswith(("SELECT", "WITH")):
                plans.append((phase, statement, params))

        with api.uow.read_snapshot():
            event.listen(session.connection(), "before_cursor_execute", capture)
            for i in range(repeats):
                row = {}
                t = perf_counter()
                phase = "scan"
                page = repo.scan_page(source, None, reference, OperationBudget(1))
                row[phase] = perf_counter() - t
                assert len(page) == 500
                t = perf_counter()
                phase = "count"
                assert repo.event_source_rows(source, OperationBudget(720)) == count
                row[phase] = perf_counter() - t
                phase = "cohorts"
                t = perf_counter()
                groups = repo.event_cohorts(source, start, end, reference,
                                            OperationBudget(720), MAX_MEMORY_BYTES)
                row[phase] = perf_counter() - t
                assert len(groups) == 3
                phase = "facts"
                t = perf_counter()
                facts = repo.received_facts(source, min(g["load_start"] for g in groups),
                    max(g["load_end"] for g in groups) + timedelta(microseconds=1),
                    reference, OperationBudget(720), groups)
                assert not facts["exclusions"]
                row[phase] = perf_counter() - t
                samples.append(row)
                print("SQL sample", count, json.dumps(row), flush=True)
                if i == 0:
                    event.remove(session.connection(), "before_cursor_execute", capture)
            with session.connection().connection.driver_connection.cursor() as cursor:
                for phase, sql, params in plans:
                    cursor.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, params)
                    plan = cursor.fetchone()[0][0]
                    print("SQL plan", count, phase, plan["Execution Time"],
                          json.dumps(list(plan_nodes(plan["Plan"]))), flush=True)
        return samples


def test_manifest_cost(isolated_migration_database, capsys):
    """The streaming cursor must sort only the window, including on generic plans."""
    database = isolated_migration_database[1]
    with capsys.disabled(), database.session_factory() as session:
        seed(database, 0, 200_000, analyze=False)
        with database.engine.begin() as conn:
            conn.execute(text("""UPDATE logs.parsed_logs SET ecs_data=jsonb_set(
                ecs_data,'{@timestamp}',to_jsonb(to_char(timestamp '2020-01-01' +
                    (kafka_offset % 100)* interval '5 min','YYYY-MM-DD"T"HH24:MI:SS"Z"')))
                WHERE source_id=:s"""), {"s": SOURCE})
            conn.execute(text("ANALYZE logs.parsed_logs, logs.processed_kafka_records"))
        api = build_aggregate_service(session, PackagedEcsCatalog.load())
        with api.uow.read_snapshot():
            conn = session.connection()
            ids = list(session.scalars(text("""SELECT id FROM logs.parsed_logs WHERE
                source_id=:s AND event_time_utc>=timestamp '2020-01-01' AND
                event_time_utc<timestamp '2020-01-01 00:05' ORDER BY id"""), {"s": SOURCE}))
            assert len(ids) == 2001
            for mode in ("force_custom_plan", "force_generic_plan"):
                conn.exec_driver_sql("SET LOCAL plan_cache_mode=" + mode)
                plans = []

                def capture(connection, cursor, statement, params, ctx, many, plans=plans):
                    if "fingerprint" in statement and "ORDER BY" in statement and cursor.name:
                        plans.append((statement, params))

                times = []
                for i in range(5):
                    timings = {}
                    if not i:
                        event.listen(conn, "before_cursor_execute", capture)
                    result = api.repository.snapshot_events(UUID(SOURCE), START,
                        START+timedelta(seconds=300), REFERENCE, OperationBudget(30), timings=timings)
                    if not i:
                        event.remove(conn, "before_cursor_execute", capture)
                    assert [row["event_id"] for row in result[0]] == ids
                    times.append(timings["manifest"])
                assert len(plans) == 1
                sql, params = plans[0]
                with conn.connection.driver_connection.cursor() as cursor:
                    cursor.execute("EXPLAIN (FORMAT JSON) DECLARE manifest NO SCROLL CURSOR FOR "
                                   + sql, params)
                    plan = cursor.fetchone()[0][0]["Plan"]
                from test_event_time_optimization import plan_indexes
                print("manifest cost", mode, times, list(plan_indexes(plan)), flush=True)
                assert "ix_parsed_logs_history_uuid" not in set(plan_indexes(plan))
                assert "ix_parsed_logs_source_event_time" in set(plan_indexes(plan))


def test_synthetic_cost(isolated_migration_database, capsys):
    _, database = isolated_migration_database
    catalog = PackagedEcsCatalog.load()
    with capsys.disabled():
        first = 0
        for n in (3000, 30000):
            seed(database, first, n)
            with database.session_factory() as session:
                api = build_aggregate_service(session, catalog)

                def refresh(api=api):
                    assert refresh_history(api.repository, api.uow, SOURCE, OperationBudget(30)) == 256

                write_sample(database, "build", n, refresh)
                assert refresh_history(api.repository, api.uow, SOURCE, OperationBudget(30)) == 0
            series(database, catalog, SOURCE, START, 300, n, REFERENCE)
            first = n


def archive_selection(database, revision):
    from app.repositories.sqlalchemy.event_archive import SqlAlchemyEventArchiveRepository

    times = []
    with database.session_factory() as session:
        repo = SqlAlchemyEventArchiveRepository(session)
        expected = list(session.scalars(text("""SELECT id FROM logs.parsed_logs
            WHERE source_identity=:s ORDER BY created_at,id LIMIT 256"""), {"s": SOURCE}))
        assert len(expected) == 256
        for _ in range(5):
            start = perf_counter()
            page = repo.uncopied_page(UUID(SOURCE), 256)
            times.append(perf_counter()-start)
            assert [r.id for r, _ in page] == expected
            session.expunge_all()
        print("archive selection", revision, times, flush=True)
        return expected


def test_release_cost(isolated_migration_database, tmp_path, capsys):
    """Compare both selectors on the same hot prefix and genuine locators."""
    from app.adapters.event_archive_files import ArchiveFileStore
    from app.models import ParsedLog
    from app.repositories.sqlalchemy.event_archive import SqlAlchemyEventArchiveRepository
    from app.services.implementations.event_archive import EventArchiveServiceImpl

    _, db = isolated_migration_database
    seed(db, 0, 100_000)
    source = UUID(SOURCE)
    with db.session_factory() as session, capsys.disabled():
        repo = SqlAlchemyEventArchiveRepository(session)
        archive = EventArchiveServiceImpl(repo, ArchiveFileStore(tmp_path), allow_release=True)
        count = archive.archive_next_page(source)
        assert 0 < count <= 256
        session.execute(text("ANALYZE logs.event_archive_events, logs.event_archive_parts"))
        session.commit()
        conn = session.connection()
        queries = []

        def capture(conn, cursor, statement, params, ctx, many):
            queries.append((statement, params))

        event.listen(conn, "before_cursor_execute", capture)
        timings = {"original": [], "prefix": []}
        plans = {}
        for i in range(10):
            for label in (reversed(timings) if i % 2 else timings):
                queries.clear()
                start = perf_counter()
                if label == "original":
                    ids = repo._eligible_hot_ids(source, count, True, ParsedLog)
                else:
                    ids = repo.release_candidates(source, count)
                timings[label].append(perf_counter() - start)
                assert len(ids) == count and len(queries) == 1
                plans[label] = queries[0]
                if i == 0 and label == "original":
                    expected = ids
                assert ids == expected
        event.remove(conn, "before_cursor_execute", capture)
        for label, (statement, params) in plans.items():
            with conn.connection.driver_connection.cursor() as cursor:
                cursor.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + statement, params)
                plan = cursor.fetchone()[0][0]
                print("release", label, count, timings[label], plan["Execution Time"],
                      json.dumps(list(plan_nodes(plan["Plan"]))), flush=True)
        assert archive.release_hot(source, count) == count


def test_storage_migration(isolated_migration_database, capsys):
    from test_durable_processing import _run_alembic

    url, database = isolated_migration_database
    with capsys.disabled():
        _run_alembic(url, "downgrade", "0055_processed_topic_history")
        seed(database, 0, 30000)
        expected = archive_selection(database, "0055")
        for revision in ("0056_pipeline_storage", "head"):
            write_sample(database, revision, 30000, lambda revision=revision: _run_alembic(
                url, "upgrade", revision))
            assert archive_selection(database, revision) == expected
        with database.engine.begin() as conn:
            assert conn.scalar(text("SELECT count(*) FROM logs.parsed_logs")) == 30000
            assert conn.scalar(text("""SELECT count(*) FROM pg_index i JOIN pg_class c
                ON c.oid=i.indexrelid WHERE i.indisvalid AND c.relname IN
                ('ix_event_archive_history_uuid','ix_event_archive_processed_record',
                 'ix_parsed_logs_archive_order', 'ix_parsed_logs_history_uuid',
                 'ix_history_processing_failures')""")) == 5
            print("archive index", conn.scalar(text(
                "SELECT pg_relation_size('logs.ix_parsed_logs_archive_order')")), flush=True)
        _run_alembic(url, "downgrade", "0055_processed_topic_history")
        with database.engine.connect() as conn:
            assert conn.scalar(text("SELECT count(*) FROM logs.parsed_logs")) == 30000
            assert conn.scalar(text("SELECT to_regclass('logs.source_history')")) is None
            assert conn.scalar(text("SELECT to_regclass('logs.ix_parsed_logs_archive_order')")) is None
        _run_alembic(url, "upgrade", "head")


def new_history(api, duration, name, *, expected_features=(30, 435)):
    body = AggregatePreviewRequest(source_id=UUID(SOURCE), aggregate_rule={"features": [
        {"key": "n", "name": "Count", "op": "count"},
        {"key": "total", "name": "Total", "op": "sum", "field": "network.bytes"}]},
        schedule={"boundary": START, "timezone": "UTC", "duration_seconds": duration},
        window_start_utc=START, time_basis="event_time")
    actor = UUID(int=1)
    checked = api.validate(body)
    started = perf_counter()
    identity = api.start_preview(body, actor)["id"]
    for _ in range(10):
        api.advance_preview(identity)
        status = api.preview_status(identity, actor)
        assert not status["error"], status["error"]
        if status["state"] == "complete":
            break
    seconds = perf_counter() - started
    assert status["state"] == "complete"
    assert tuple(item.value for item in status["result"].features) == expected_features
    request = CreateAggregateRequest(**body.model_dump(), name=name, rule_hash=checked.rule_hash,
        preview_id=identity, auto_cleanup_enabled=False)
    card = api.create(request, actor, uuid4().hex)
    api.aggregate_command(card.id, actor, uuid4().hex, "start")
    return api.card(card.id), seconds


def test_closed_page_cost(isolated_migration_database, capsys):
    """500 candidate pairs against a populated permanent ledger. One UUID moved."""
    _, database = isolated_migration_database
    seed(database, 0, 3000)
    with database.session_factory() as session, capsys.disabled():
        api = build_aggregate_service(session, PackagedEcsCatalog.load())
        card, _ = new_history(api, 300, "closed page")
        ctx = {"a": card.id, "s": card.schedule_id, "src": SOURCE, "anchor": START}
        session.execute(text("""INSERT INTO logs.aggregate_closures
            (origin_point_id,aggregate_id,schedule_id,source_identity,window_index,start_utc,end_utc,
             time_basis,origin,snapshot_reference_at,closed_at,payload_state,point_kind)
            SELECT md5('closure'||i)::uuid,:a,:s,:src,i,:anchor+i*interval '5 min',
                :anchor+(i+1)*interval '5 min','event_time','initial_history',now(),now(),'present','working'
            FROM generate_series(0,499) i"""), ctx)
        session.execute(text("""INSERT INTO logs.aggregate_memberships (closure_id,event_id)
            SELECT md5('closure'||i)::uuid, md5('member'||i||'-'||j)::uuid
            FROM generate_series(0,499) i CROSS JOIN generate_series(0,499) j"""))
        session.execute(text("ANALYZE logs.aggregate_closures, logs.aggregate_memberships"))
        session.commit()
        ids = list(session.scalars(text("""SELECT md5('member'||i||'-0')::uuid
            FROM generate_series(0,499) i ORDER BY i""")))
        page = [{"event_id": ids[i], "reason": None,
                 "event_time": START+timedelta(seconds=300*(i or 1))} for i in range(500)]
        aggregate, schedule = api.repository.get(card.id), api.repository.schedule(card.schedule_id, True)
        conn = session.connection()
        plans = []

        def capture(conn, cursor, statement, params, ctx, many):
            if "from logs.aggregate_memberships" in statement.lower():
                plans.append((statement, params))

        times = []
        event.listen(conn, "before_cursor_execute", capture)
        for _ in range(5):
            started = perf_counter()
            api.repository.save_scan_page(aggregate, schedule, page, REFERENCE, OperationBudget(10))
            times.append(perf_counter()-started)
        event.remove(conn, "before_cursor_execute", capture)
        assert len(plans)==5
        with conn.connection.driver_connection.cursor() as cursor:
            sql, params = plans[0]
            cursor.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, params)
            plan = cursor.fetchone()[0][0]
        print("closed page", times, plan["Execution Time"], list(plan_nodes(plan["Plan"])), flush=True)
        assert list(session.scalars(text("SELECT event_id FROM logs.aggregate_late_events"))) == [ids[0]]
        session.rollback()


def test_unfinished_scan_waits(isolated_migration_database, capsys):
    """Measure worker backoff when all known windows close before discovery ends."""
    from threading import Event
    from time import monotonic, sleep

    from app.services.implementations.aggregate_worker import AggregateWorker

    _, database = isolated_migration_database
    seed(database, 0, 3000)
    with database.engine.begin() as conn:
        conn.execute(text("""UPDATE logs.parsed_logs SET ecs_data=jsonb_set(
            ecs_data,'{@timestamp}','"2020-01-01T00:06:00Z"'::jsonb)
            WHERE source_id=:s AND event_time_utc>=timestamp '2020-01-02'"""), {"s": SOURCE})
    catalog = PackagedEcsCatalog.load()
    with database.session_factory() as session, capsys.disabled():
        api = build_aggregate_service(session, catalog)
        worker = AggregateWorker(database.session_factory, build_aggregate_service, catalog, Event())
        for i in range(3):
            card, _ = new_history(api, 300, f"Discovery {i}")
            started = monotonic()
            waits = 0
            for step in range(50):
                result = worker._advance(card.id)
                state = result["state"]
                worker._finished(card.id, state)
                schedule = api.repository.schedule(card.schedule_id)
                complete = schedule.scan_cycle > 0
                api.uow.rollback()
                if complete:
                    break
                if state == "waiting":
                    waits += 1
                    sleep(max(0, worker.failures[card.id][1]-monotonic()))
            assert complete and step == 30
            elapsed = monotonic()-started
            assert state == "waiting"
            assert [api.point_at(card.id,n).event_count for n in range(2)] == [30, 2970]
            assert session.scalar(text("SELECT count(*) FROM logs.aggregate_late_events")) == 0
            print("unfinished scan", i, step+1, waits, elapsed, flush=True)
            assert waits == 0


def test_history_turns(isolated_migration_database, capsys):
    """Measure a common prefix of three delivery spans, including the scheduler's scan turns."""
    from collections import Counter

    _, database = isolated_migration_database
    seed(database, 0, 3000)
    catalog = PackagedEcsCatalog.load()
    with database.session_factory() as session, capsys.disabled():
        api = build_aggregate_service(session, catalog)
        assert refresh_history(api.repository, api.uow, UUID(SOURCE), OperationBudget(30)) == 256
        reference = None
        for i in range(3):
            card, _ = new_history(api, 300, f"Turns {i}")
            scan_pass(api, card)
            calls, times = Counter(), Counter()
            started = perf_counter()
            for _ in range(200):
                mark = perf_counter()
                state = api.advance(card.id)["state"]
                calls[state] += 1
                times[state] += perf_counter()-mark
                if calls["closed"] == 32:
                    break
            elapsed = perf_counter()-started
            assert calls["closed"]==32
            assert calls["already_closed"]==0
            assert list(session.scalars(text("SELECT next_index FROM logs.aggregate_history_spans "
                "WHERE aggregate_id=:a"), {"a":card.id})) == [32]*3
            points = [api.point_at(card.id,n) for n in range(32)]
            values = [(p.event_count,p.features,p.completeness,p.completeness_reason) for p in points]
            assert [p.event_count for p in points] == [30]+[0]*31
            if reference is not None:
                assert values==reference
            reference = values
            print("history turns", i, elapsed, json.dumps(calls), json.dumps(times), flush=True)


def test_window_cost(isolated_migration_database, capsys, monkeypatch):
    _, database = isolated_migration_database
    seed(database, 0, 30000)
    catalog = PackagedEcsCatalog.load()
    with database.session_factory() as session, capsys.disabled():
        api = build_aggregate_service(session, catalog)
        assert refresh_history(api.repository, api.uow, UUID(SOURCE), OperationBudget(30)) == 256
        reference = None
        for i in range(3):
            for mode in ("exact", "summary"):
                with monkeypatch.context() as patch:
                    hits = []
                    original = api.repository._certified

                    def check(*args, original=original, mode=mode, hits=hits):
                        proof = original(*args) if mode == "summary" else None
                        hits.append(proof is not None)
                        return proof

                    patch.setattr(api.repository, "_certified", check)
                    card, preview = new_history(api, 300, f"{mode}-{i}")
                    assert api.advance(card.id)["state"] == "scanned"
                    # The first UUID page need not contain the earliest event.
                    # Complete discovery before comparing window zero.
                    scan_pass(api, card)
                    start = perf_counter()
                    for _ in range(10):
                        result = api.advance(card.id)
                        if result["state"] == "closed":
                            break
                    elapsed = perf_counter() - start
                    assert result["state"] == "closed" and result["origin"] == "initial_history"
                    point = api.point_at(card.id, 0)
                    values = (point.event_count, point.features, point.completeness, point.completeness_reason)
                    if reference is None:
                        reference = values
                    assert values == reference and point.event_count == 30
                    assert hits and all(hit == (mode == "summary") for hit in hits)
                    print("window", mode, i, preview, elapsed, len(hits), sum(hits), flush=True)


def scan_pass(api, card):
    seen = 0
    times = []
    for _ in range(100):
        cursor = api.repository.schedule(card.schedule_id).scan_after
        api.uow.rollback()
        start = perf_counter()
        result = api._execution_service()._scan(card.id, UUID(SOURCE), card.schedule_id,
                                                card.execution_generation, cursor)
        times.append(perf_counter() - start)
        assert result["state"] == "scanned"
        seen += result["records"]
        if result["records"] < 500:
            return seen, times
    raise AssertionError("scan did not terminate")


def test_new_source_cost(isolated_migration_database, capsys):
    """Statistics describe an older source while an independent stream arrives."""
    from test_durable_processing import _context

    _, db = isolated_migration_database
    seed(db, 0, 100_000)
    connection, source, _ = _context(db)
    seed(db, 100_000, 108_000, analyze=False, source=source, connection=connection)
    with db.session_factory() as session, capsys.disabled():
        api = build_aggregate_service(session, PackagedEcsCatalog.load())
        repo = api.repository
        assert refresh_history(repo, api.uow, source, OperationBudget(30)) == 256
        with api.uow.read_snapshot():
            conn = session.connection()
            keys = list(conn.scalars(text("SELECT id FROM logs.parsed_logs WHERE source_id=:s ORDER BY id"),
                                     {"s": source}))
            assert len(keys) == 8000
            statements = []

            def capture(conn, cursor, statement, params, ctx, many):
                if "logs.parsed_logs" in statement:
                    statements.append((statement, params))

            event.listen(conn, "before_cursor_execute", capture)
            for label, after, options, expected in (
                ("page", keys[999], {}, keys[1000:1500]),
                ("recheck", None, {"identities": keys[::32], "check_summary": False}, keys[::32]),
            ):
                page = repo.scan_page(source, after, REFERENCE, OperationBudget(1), **options)
                assert [row["event_id"] for row in page] == expected
                assert all(row["reason"] is None for row in page)
                with conn.connection.driver_connection.cursor() as cursor:
                    sql, params = statements[-1]
                    cursor.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, params)
                    plan = cursor.fetchone()[0][0]
                    print("new source", label, plan["Execution Time"],
                          json.dumps(list(plan_nodes(plan["Plan"]))), flush=True)
            assert len(statements) == 2
            event.remove(conn, "before_cursor_execute", capture)


def test_coordinate_cost(isolated_migration_database, capsys):
    """Keep the UUID order and the three partitions fixed across plans."""
    _, db = isolated_migration_database
    seed(db, 0, 200_000)
    with db.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        conn.exec_driver_sql("VACUUM (ANALYZE) logs.parsed_logs, logs.processed_kafka_records")
    with db.session_factory() as session, capsys.disabled():
        api = build_aggregate_service(session, PackagedEcsCatalog.load())
        repo = api.repository
        assert refresh_history(repo, api.uow, UUID(SOURCE), OperationBudget(60)) == 256
        costs, statements = [], []

        def capture(conn, cursor, statement, params, ctx, many):
            if "logs.parsed_logs" in statement:
                statements.append((statement, params))

        for i in range(30):
            after = UUID(int=(2**128 * i)//30)
            with api.uow.read_snapshot():
                connection = session.connection()
                event.listen(connection, "before_cursor_execute", capture)
                start = perf_counter()
                rows = repo.scan_page(UUID(SOURCE), after, REFERENCE, OperationBudget(1))
                costs.append(perf_counter()-start)
                event.remove(connection, "before_cursor_execute", capture)
                assert len(rows) == 500 and rows[0]["event_id"] > after
                assert all(not r["reason"] and r["kafka_topic_identity"]=="generation" for r in rows)
                if not i:
                    with connection.connection.driver_connection.cursor() as cursor:
                        sql, params = statements[-1]
                        cursor.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, params)
                        plan = cursor.fetchone()[0][0]
                        print("coordinates plan", plan["Execution Time"],
                              json.dumps(list(plan_nodes(plan["Plan"]))),flush=True)
                    print("coordinate bytes",session.scalar(text(
                        "SELECT pg_relation_size('logs.ix_parsed_logs_history_uuid')")),flush=True)
        assert len(statements) == 30
        print("coordinate samples", json.dumps(costs), flush=True)


def test_scan_cost(isolated_migration_database, capsys):
    _, database = isolated_migration_database
    seed(database, 0, 3000)
    with database.session_factory() as session, capsys.disabled():
        api = build_aggregate_service(session, PackagedEcsCatalog.load())
        assert refresh_history(api.repository, api.uow, UUID(SOURCE), OperationBudget(30)) == 256
        for duration in (300, 900):
            card, _ = new_history(api, duration, f"grid-{duration}")
            for attempt in range(3):
                count, times = scan_pass(api, card)
                print("scan cycle", duration, attempt, count, sum(times), times, flush=True)
                assert count == (3000 if attempt == 0 else 0)
