"""Opt-in end-to-end aggregate benchmark, isolated PostgreSQL 18 only."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from threading import Event
from time import perf_counter
from uuid import UUID, uuid4

from sqlalchemy import func, select, text
from test_event_archive_db import context, copy_all, migrated, services

from app.adapters.aggregate_metrics import process_metrics
from app.adapters.event_archive_files import ArchiveFileStore
from app.aggregate_composition import build_aggregate_service
from app.ecs import PackagedEcsCatalog
from app.models import (
    AggregateClosure,
    AggregateMembership,
    AggregateRun,
    AggregateSchedule,
    EntityAggregatePoint,
    WorkingWindowPoint,
)
from app.schemas.aggregates import AggregatePreviewRequest, CreateAggregateRequest

__all__ = ["context", "migrated"]


@contextmanager
def memory_samples(database):
    """Sample this interval only. Dedicated PG18 test container has a separate cgroup."""
    stopped = Event()
    observations = []

    with database.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as monitor:
        # Docker Desktop can use either version of the memory controller.
        version = monitor.scalar(text("""
            SELECT CASE WHEN pg_read_file('/sys/fs/cgroup/memory.current',0,64,true) IS NOT NULL THEN 2
                        WHEN pg_read_file('/sys/fs/cgroup/memory/memory.usage_in_bytes',0,64,true) IS NOT NULL THEN 1
                        ELSE 0 END
        """))
        queries = {
            2: text("""SELECT pg_read_file('/sys/fs/cgroup/memory.current',0,64),
                              pg_read_file('/sys/fs/cgroup/memory.stat',0,16384)"""),
            1: text("""SELECT pg_read_file('/sys/fs/cgroup/memory/memory.usage_in_bytes',0,64),
                              pg_read_file('/sys/fs/cgroup/memory/memory.stat',0,16384)"""),
            0: text("""SELECT pg_read_file('/proc/' || pid || '/status',0,8192,true)
                       FROM pg_stat_activity WHERE pid IS NOT NULL"""),
        }

        def sample():
            rss = process_metrics()["process_rss_bytes"]
            assert rss
            if version:
                total, stat = monitor.execute(queries[version]).one()
                values = dict(line.split() for line in stat.splitlines())
                resident = int(values["anon" if version == 2 else "total_rss"])
                resident += int(values.get("shmem" if version == 2 else "total_shmem", 0))
            else:
                # Private anonymous RSS of server processes only. No double
                # counting of PostgreSQL shared buffers or OS page cache.
                statuses = monitor.scalars(queries[0])
                resident = sum(int(line.split()[1]) * 1024 for status in statuses if status
                               for line in status.splitlines() if line.startswith("RssAnon:"))
                total = None
            assert resident > 0
            observations.append((rss, int(total) if total else 0, resident, version))

        def poll():
            while not stopped.wait(.2):
                sample()

        sample()
        with ThreadPoolExecutor(max_workers=1) as pool:
            worker = pool.submit(poll)
            try:
                yield observations
            finally:
                stopped.set()
                worker.result()
                sample()


def test_load_monitor(context):
    with memory_samples(context[0]) as readings:
        assert readings[0][1] > 0


def populate(context, start, first, stop):
    database, source, connection, _ = context
    for low in range(first, stop, 25000):
        with database.engine.begin() as db:
            db.execute(text("""
                WITH records AS (
                    INSERT INTO logs.processed_kafka_records
                    (id,connection_id,connection_identity,kafka_topic_identity,source_id,kafka_topic,
                     kafka_partition,kafka_offset,result_status,backend_received_at,backend_processed_at)
                    SELECT uuidv7(),:connection,:connection,'generation',:source,'load',0,i,'complete',now(),now()
                    FROM generate_series(CAST(:low AS integer),CAST(:high AS integer)) g(i) RETURNING id,kafka_offset
                )
                INSERT INTO logs.parsed_logs
                (id,source_id,connection_id,normalizer_version,normalizer_name,source_name,
                 connection_name,kafka_topic,kafka_partition,kafka_offset,deduplication_key,processed_record_id,
                 fluent_bit_collected_at,backend_received_at,backend_processed_at,raw,ecs_data)
                SELECT uuidv7(),:source,:connection,1,'load','load','load','load',0,kafka_offset,
                    id::text,id,now(),now(),now(),'x',jsonb_build_object('@timestamp',CAST(:stamp AS text),
                     'network',jsonb_build_object('bytes',kafka_offset % 100),
                     'user',jsonb_build_object('name',(kafka_offset / 100 % 10)::text)) FROM records
            """), {"connection": connection, "source": source, "low": low, "high": min(stop, low+25000)-1,
                       "stamp": start.isoformat()})
    with database.engine.begin() as db:
        db.execute(text("ANALYZE logs.parsed_logs"))
        db.execute(text("ANALYZE logs.processed_kafka_records"))


def create(context, catalog, start, size):
    database, source, _, _ = context
    actor = uuid4()
    operations = ["count"] if size in (5_000_000, 10_000_000) else [
        "sum", "distinct_count", "median", "mode_count", "percentile"]
    features = [{"key": op, "name": op, "op": op, **({"field": "network.bytes"} if op != "count" else {}),
                 **({"percentile": .75} if op == "percentile" else {})} for op in operations]
    body = AggregatePreviewRequest(source_id=source, kind="entity" if size == 100_000 else "general",
        entity_field="user.name" if size == 100_000 else None,
        aggregate_rule={"features": features}, time_basis="event_time",
        schedule={"boundary": start - timedelta(hours=2), "duration_seconds": 7200, "timezone": "UTC"},
        window_start_utc=start - timedelta(hours=2))
    with database.session_factory() as session:
        service = build_aggregate_service(session, catalog)
        service.repository.archive.files = ArchiveFileStore(context[3])
        checked = service.validate(body)
        service.preview(body, actor=actor)
        service.repository.now = lambda: start + timedelta(seconds=1)
        card = service.create(CreateAggregateRequest(**body.model_dump(), name="Throughput",
            rule_hash=checked.rule_hash), actor, uuid4().hex)
        service.aggregate_command(card.id, actor, str(uuid4()), "start")
        assert card.next_index == 1
        return card


def test_published_windows(context, capsys):
    database, source, _, root = context
    assert database.engine.url.database.startswith("diploma_test_archive_")
    catalog = PackagedEcsCatalog.load()
    start = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=4)
    preparing = perf_counter()
    previous = 200
    populate(context, start, 0, previous)
    session, archive, _, _ = services(context, allow_release=True)
    with session:
        assert copy_all(archive, source) == previous
        assert archive.release_hot(source, previous) == previous
    sizes = [100_000, 1_000_000, 5_000_000, 10_000_000]
    cards = [create(context, catalog, start, size) for size in sizes]
    with capsys.disabled():
        print(f"archive_and_setup_s={perf_counter()-preparing:.3f}", flush=True)
    for size, card in zip(sizes, cards, strict=True):
        preparing = perf_counter()
        populate(context, start, previous, size)
        loading = perf_counter() - preparing
        with capsys.disabled():
            print(f"loaded={size} added={size-previous} loading_s={loading:.3f}", flush=True)
        previous = size

        def disk():
            with database.engine.begin() as db:
                return db.scalar(text("SELECT temp_bytes FROM pg_stat_database WHERE datname=current_database()"))

        before = disk()
        with memory_samples(database) as readings:
            began = perf_counter()
            for turns in range(32):
                with database.session_factory() as session:
                    service = build_aggregate_service(session, catalog)
                    service.repository.archive.files = ArchiveFileStore(root)
                    result = service.advance(card.id)
                    if result["state"] == "closed":
                        break
            elapsed = perf_counter() - began
        temporary = disk() - before
        with capsys.disabled():
            print(f"calculated={size} seconds={elapsed:.3f} rate={size/elapsed:.2f} "
                  f"initial={readings[0]} peaks={tuple(map(max, zip(*readings, strict=True)))} "
                  f"samples={len(readings)} temp_bytes={temporary}", flush=True)
        assert result["state"] == "closed" and result["calculation_status"] == "computed", result
        with database.session_factory() as session:
            point = session.get(WorkingWindowPoint, result["point_id"])
            assert point.event_count == size
            assert session.get(AggregateSchedule, card.schedule_id).next_index == 2
            assert session.scalar(select(func.count()).select_from(AggregateClosure).where(
                AggregateClosure.schedule_id == card.schedule_id)) == 1
            assert session.scalar(select(func.count()).select_from(AggregateMembership).where(
                AggregateMembership.closure_id == point.id, AggregateMembership.fingerprint.is_not(None))) == size
            groups = list(session.scalars(select(EntityAggregatePoint).where(EntityAggregatePoint.closure_id == point.id)))
            assert len(groups) == (10 if size == 100_000 else 0)
            n = size // (len(groups) or 1)
            expected = [n] if size in (5_000_000, 10_000_000) else [n*99//2, 100, 49.5, n//100, 74.25]
            for item in groups or [point]:
                assert [v["value"] for v in item.features] == expected
            run = session.get(AggregateRun, UUID(result["execution"]["attempt_id"]))
            assert run.prepared == run.position == size
            # Compare multisets outside the measured interval. The membership
            # PK and exact cardinality above also exclude extra events.
            session.execute(text("SET LOCAL enable_hashagg = off"))
            assert session.scalar(text("""
                SELECT NOT EXISTS (
                    SELECT e.event_id, e.fingerprint, e.event_time AT TIME ZONE 'UTC'
                    FROM logs.aggregate_run_events e
                    WHERE e.run_id=:run AND e.generation=:generation
                    EXCEPT ALL
                    SELECT m.event_id, m.fingerprint, m.event_time
                    FROM logs.aggregate_memberships m WHERE m.closure_id=:point
                )
            """), {"point": point.id, "run": run.id, "generation": run.generation})
            with capsys.disabled():
                print(f"rows={size} groups={len(groups)} archive=200 seconds={elapsed:.3f} "
                      f"turns={turns+1} staging={run.storage_bytes} temp_bytes={temporary} "
                      f"expected={expected} metrics={run.metrics} timings={result['timings']}", flush=True)


def test_catalog_first_open(context, capsys):
    """Cold, populated source. Intentionally opt in with this load module."""
    from test_event_archive_db import write_event

    database, source, _, _ = context
    assert database.engine.url.database.startswith("diploma_test_archive_")
    catalog = PackagedEcsCatalog.load()
    start = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=4)
    populate(context, start, 0, 500_000)
    with database.engine.connect() as db:
        size = db.scalar(text("""
            SELECT sum(octet_length(ecs_data::text)) FROM logs.parsed_logs WHERE source_identity=:source
        """), {"source": source})

    def search(query):
        with database.session_factory() as session:
            api = build_aggregate_service(session, catalog)
            began = perf_counter()
            result = api.field_catalog(source, query, 50, 0)
            elapsed = perf_counter() - began
            with capsys.disabled():
                print(f"cold_catalog={query} bytes={size} seconds={elapsed:.3f}", flush=True)
            assert result["normalizer"] is None and result["observation"]["complete"]
            assert [item["name"] for item in result["items"]] == [query]
            return result

    reads = [search("user.name") for _ in range(3)]
    assert len({page["catalog_hash"] for page in reads}) == 1
    assert all(page["observation"]["rows"] == 500_000 for page in reads)
    assert search("network.bytes")["catalog_hash"] == reads[0]["catalog_hash"]
    for size_case in (100_000, 1_000_000):
        card = create(context, catalog, start, size_case)
        assert card.kind == ("entity" if size_case == 100_000 else "general")
    write_event(context, start, extra_ecs={"host": {"name": "rare"}})
    rare = search("host.name")
    assert rare["catalog_hash"] != reads[0]["catalog_hash"]
    assert rare["observation"]["rows"] == 500_001


def test_hot_workspace_boundary(context):
    from test_aggregate_projection import feature, publish, request, rows, trial

    database, source, _, root = context
    catalog = PackagedEcsCatalog.load()
    start = datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=5)
    body = request(source, start, {"features": [feature("count")]})
    previous = 0
    for size in (8192, 8193):
        populate(context, start, previous, size)
        previous = size
        actor = uuid4()
        with database.session_factory() as session:
            api = build_aggregate_service(session, catalog)
            api.repository.archive.files = ArchiveFileStore(root)
            identity, result, _, _ = trial(api, body, actor)
            assert result.features[0].value == size
            point, run = publish(api, body, actor, identity, result)
            assert point.event_count == point.features[0]["value"] == size
            assert (run is None) == (size == 8192)
            if run:
                compact = rows(session, run.id)
                assert len(compact) == size and all(doc == {} for doc, _ in compact.values())


def test_archive_projection_keeps_full_members_without_duplicate_hot_copy(context):
    from test_aggregate_projection import feature, fingerprints, publish, request, rows, trial
    from test_event_archive_db import write_event

    database, source, _, root = context
    catalog = PackagedEcsCatalog.load()
    start = datetime.now(UTC).replace(microsecond=0) - timedelta(days=3)
    keys = [write_event(context, start, network_bytes=value, extra_ecs={
        "event": {"outcome": "failure", "original": "omit"}, "user": {"name": "a"}})
        for value in (1, 3)]
    session, archive, _, _ = services(context, allow_release=True)
    with session:
        hashes = fingerprints(session, source)
        session.rollback()
        assert copy_all(archive, source) == 2
        assert archive.release_hot(source, 1) == 1
    body = request(source, start, {"where": {"op": "eq", "field": "event.outcome", "value": "failure"},
                   "features": [feature("sum", "network.bytes")]}, True)
    actor = uuid4()
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        api.repository.archive.files = ArchiveFileStore(root)
        identity, result, _, _ = trial(api, body, actor)
        assert result.event_count == 2 and result.entity_total == 1
        point, run = publish(api, body, actor, identity, result)
        assert point.event_count == 2 and run.position == 2
        group = session.scalars(select(EntityAggregatePoint).where(EntityAggregatePoint.closure_id == point.id)).one()
        assert group.event_count == 2 and group.features[0]["value"] == 4
        expected = {key: ({"network": {"bytes": value}, "event": {"outcome": "failure"},
                          "user": {"name": "a"}}, hashes[key]) for key, value in zip(keys, (1, 3), strict=True)}
        assert rows(session, identity) == rows(session, run.id) == expected
        assert dict(session.execute(select(AggregateMembership.event_id, AggregateMembership.fingerprint)
            .where(AggregateMembership.closure_id == point.id)).all()) == hashes
