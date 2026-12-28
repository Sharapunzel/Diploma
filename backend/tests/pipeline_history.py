"""Opt-in BGL-003 history validation and import. No connection to the original source."""

import gzip
import hashlib
import json
import re
import shutil
from datetime import datetime
from pathlib import Path
from time import perf_counter
from uuid import UUID, uuid4

from psycopg import Error, sql
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError

from app.aggregate_composition import build_aggregate_service
from app.aggregation.event_time import EventTimeBudgetError, OperationBudget
from app.aggregation.rules import AggregateRule, compile_rule
from app.core.errors import DomainError
from app.ecs import PackagedEcsCatalog
from app.managed_identity import (
    INTERNAL_BOOTSTRAP,
    INTERNAL_CONNECTION_ID,
    INTERNAL_CONNECTION_NAME,
    INTERNAL_PROTOCOL,
)
from app.models import KafkaConnection, Normalizer, Source
from app.normalization.schema import RuleV1
from app.schemas.aggregates import AggregatePreviewRequest, CreateAggregateRequest
from app.services.implementations.delivery_history import refresh_history

ROOT = Path(__file__).resolve().parents[2]
HISTORY = ROOT / ".dev/bgl-003-full/history-pg18"
PROTOCOL = ROOT / "harness/experiments/003-bgl"
MANIFEST = "bd69a9636220a7b75588a0f11640475441f8a482a408176c61446f8eb31e90e6"
SOURCE = "4cf392ca-37b7-487f-b152-90dfe10ebdd9"
N = 4747963
TABLES = {
    "logs.processed_kafka_records": N,
    "logs.agent_deliveries": N,
    "logs.availability_markers": N,
    "logs.parsed_logs": N,
    "logs.kafka_operational_events": 0,
    "logs.source_interruptions": 7,
    "logs.source_kafka_checkpoints": 6087,
    "app.source_storage_tally": 1,
    "app.source_telemetry_state": 1,
    "app.source_telemetry_minute": 725,
    "app.source_telemetry_hour": 16,
}


def require(ok, label):
    if not ok:
        raise ValueError(f"History check failed: {label}")


def verify(path, digest, size=None):
    require(not path.is_symlink() and path.is_file(), path.name)
    if size is not None:
        require(path.stat().st_size == size, path.name)
    with path.open("rb") as stream:
        require(hashlib.file_digest(stream, "sha256").hexdigest() == digest, path.name)


def blocks(item):
    size = rows = 0
    digest = hashlib.sha256()
    with gzip.open(HISTORY / item["file"], "rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
            size += len(chunk)
            rows += chunk.count(b"\n")
            yield chunk
    require((size, rows, digest.hexdigest()) == (
        item["uncompressed_bytes"], item["rows"], item["uncompressed_sha256"]), item["table"])


def validate_history():
    start = perf_counter()
    manifest = (HISTORY / "manifest.json").read_bytes()
    require(hashlib.sha256(manifest).hexdigest() == MANIFEST, "manifest.json")
    data = json.loads(manifest)
    expected = {"version": 1, "postgres": 18, "revision": "0055_processed_topic_history",
                    "source_id": SOURCE, "source_rows": N, "archive_rows": 0, "processing_errors": 0,
                    "format": "COPY text", "compression": "gzip", "timezone": "UTC", "encoding": "UTF8",
                    "date_style": "ISO, YMD", "delimiter": "\t", "null": "\\N"}
    require(expected.items() <= data.items(), "format")
    copies = data["copies"]
    require([item["table"] for item in copies] == list(TABLES), "dependencies")
    files = [data["source"], *data["previews"], *copies]
    require({p.name for p in HISTORY.iterdir()} ==
            {"manifest.json", *(item["file"] for item in files)}, "file set")
    for item in files:
        verify(HISTORY / item["file"], item["sha256"], item["bytes"])
    source = json.loads((HISTORY / "source.json").read_bytes())
    require(source["id"] == SOURCE and source["is_enabled"] is False
            and source["is_archived"] is False, "source")
    rule = PROTOCOL / "normalizer-full.json"
    verify(rule, data["normalizer_protocol_sha256"])
    require(RuleV1.model_validate(source["normalizer_rule"]) ==
            RuleV1.model_validate_json(rule.read_bytes()), "normalizer")
    catalog = PackagedEcsCatalog.load()
    for preview in data["previews"]:
        rule = PROTOCOL / preview["protocol"]
        verify(rule, preview["protocol_file_sha256"])
        body = json.loads((HISTORY / preview["file"]).read_bytes())
        compiled = compile_rule(AggregateRule.model_validate(body["aggregate_rule"]), catalog)
        require(compiled.sha256 == preview["rule_sha256"], "compiled rule")
        require(body["source_id"] == SOURCE and body["kind"] == "general"
                and body["aggregate_rule"] == json.loads(rule.read_bytes())
                and body["schedule"] == {"boundary": data["controls"]["anchor_utc"],
                                             "timezone": "UTC", "duration_seconds": 900}, preview["file"])
    verify(HISTORY.parent / "input/BGL-full.jsonl", data["controls"]["input_bgl_jsonl_sha256"])
    for item in copies:
        require(item["rows"] == TABLES[item["table"]], "row count")
        for _ in blocks(item):
            pass
        print("verified", item["table"], item["rows"], flush=True)
    print("verified", MANIFEST, perf_counter() - start, flush=True)
    return data, source


def load_table(database, item, *, chunks=None, expected=None):
    """Keep deferred trigger queues bounded. The fixture discards failed imports."""
    table = item["table"]
    statement = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT text, ENCODING 'UTF8')").format(
        sql.Identifier(*table.split(".")),
        sql.SQL(", ").join(map(sql.Identifier, item["columns"])))
    pending = bytearray()
    copied = 0
    with database.engine.connect() as conn:
        def write(payload):
            nonlocal copied
            require(shutil.disk_usage(ROOT).free > 8 * 1024**3, "free disk reserve")
            with conn.begin():
                conn.exec_driver_sql("SET LOCAL TIME ZONE 'UTC'")
                conn.exec_driver_sql("SET LOCAL DateStyle TO 'ISO, YMD'")
                with conn.connection.driver_connection.cursor() as cursor:
                    try:
                        with cursor.copy(statement) as stream:
                            stream.write(payload)
                    except Error as error:
                        # PostgreSQL COPY context can contain original event data.
                        raise RuntimeError(f"COPY failed: {table}, {copied}, {error.sqlstate}") from None
                    copied += cursor.rowcount
                    if copied // 250000 != (copied - cursor.rowcount) // 250000:
                        print("progress", table, copied, flush=True)

        for chunk in blocks(item) if chunks is None else chunks:
            pending.extend(chunk)
            if len(pending) >= 16 * 1024**2:
                split = pending.rfind(b"\n") + 1
                require(split > 0, table)
                write(pending[:split])
                del pending[:split]
        if pending:
            write(pending)
        require(copied == (TABLES[table] if expected is None else expected), table)
        with conn.begin():
            conn.exec_driver_sql(f"ANALYZE {table}")
    print("loaded", table, copied, database_bytes(database), flush=True)


def database_bytes(database):
    with database.engine.connect() as conn:
        return conn.scalar(text("SELECT pg_database_size(current_database())"))


def initialize(database, source, *, managed=None):
    url = database.engine.url
    require(url.host == "127.0.0.1", "isolated loopback")
    if managed is None:
        require(url.database.startswith("diploma_test_migration_"), "isolated migration fixture")
        connection = {"bootstrap_servers": ["isolated.invalid:9092"]}
    else:
        require(url.database == managed["POSTGRES_DB"] == "diploma_test"
                and url == make_url(managed["TEST_DATABASE_URL"])
                and managed["POSTGRES_BIND"] == f"127.0.0.1:{url.port}:5432"
                and url.username == "diploma_user" and url.password == managed["POSTGRES_PASSWORD"]
                and re.fullmatch("diploma_t21_[a-f0-9]{10}", managed["COMPOSE_PROJECT_NAME"]),
                "isolated managed fixture")
        require(UUID(source["connection_id"]) == INTERNAL_CONNECTION_ID
                and source["connection_name"] == INTERNAL_CONNECTION_NAME
                and INTERNAL_BOOTSTRAP == ("kafka:9092",), "managed connection identity")
        # The managed connector has a reserved UUID. Keep it pointing only
        # at the disposable broker on the profile's private Compose network.
        connection = {"bootstrap_servers": list(INTERNAL_BOOTSTRAP),
                      "security_protocol": INTERNAL_PROTOCOL, "extra_config": {}}
    with database.session_factory.begin() as session:
        require(session.scalar(text("SHOW server_version_num")).startswith("18")
                and session.scalar(text("SELECT version_num FROM alembic_version")) == "0059_history_links"
                and session.scalar(text("SELECT current_database()")) == url.database, "database")
        for table in (*TABLES, "app.sources", "logs.aggregates", "logs.event_archive_events"):
            require(not session.scalar(text(f"SELECT EXISTS(SELECT FROM {table})")), table)
        session.add(KafkaConnection(id=source["connection_id"], name=source["connection_name"],
                    cluster_identity=source["cluster_identity"], **connection))
        session.add(Normalizer(id=source["normalizer_id"], name=source["normalizer_name"],
                    version=source["normalizer_version"], rule=source["normalizer_rule"]))
        session.flush()
        session.add(Source(**{key: source[key] for key in ("id", "name", "source_type",
            "is_archived", "is_enabled", "connection_id", "normalizer_id", "topic_name",
            "kafka_topic_identity")}, created_at=datetime.fromisoformat(source["created_at"]),
            updated_at=datetime.fromisoformat(source["updated_at"])))
        # The disabled-source trigger creates a new interruption here. Only
        # its own row exists in this fresh DB. Replay all seven originals.
        session.flush()
        created = session.execute(text("""DELETE FROM logs.source_interruptions
            WHERE source_identity=:source AND kind='source_disabled' AND ended_at IS NULL
            RETURNING id"""), {"source": SOURCE}).all()
        require(len(created) == 1, "source trigger")


def restore(database):
    data, source = validate_history()
    start = perf_counter()
    initialize(database, source)
    for item in data["copies"]:
        load_table(database, item)
    print("import seconds", perf_counter() - start, "bytes", database_bytes(database), flush=True)
    verify_database(database, data, source)


def verify_database(database, data, source):
    start = perf_counter()
    with database.engine.connect() as conn:
        # Keep the independent four-table verification within one backend,
        # including its temporary files, on the small PostgreSQL profile.
        conn.exec_driver_sql("SET LOCAL max_parallel_workers_per_gather=0")
        for table, count in TABLES.items():
            require(conn.scalar(text(f"SELECT count(*) FROM {table}")) == count, table)
        require(conn.scalar(text("""SELECT count(*) FROM logs.source_kafka_checkpoints
                WHERE source_identity=:source AND topic_identity=:topic"""),
                {"source": SOURCE, "topic": source["kafka_topic_identity"]}) == 6087,
                "Kafka checkpoints")
        rows = conn.execute(text("""
            SELECT e.kafka_partition, min(e.kafka_offset), max(e.kafka_offset), count(*)
            FROM logs.parsed_logs e
            JOIN logs.processed_kafka_records r ON e.processed_record_id = r.id
            JOIN logs.agent_deliveries d ON d.processed_record_id = r.id
            JOIN logs.availability_markers m ON m.event_id = e.id
            JOIN app.sources s ON s.id = e.source_id
            WHERE s.id = :source AND NOT s.is_enabled AND e.source_identity = s.id
              AND r.source_id = s.id AND d.source_id = s.id AND m.source_identity = s.id
              AND m.kind = 'event' AND r.result_status = 'complete' AND d.result_status = 'complete'
              AND e.normalization_status = 'complete' AND e.event_time_reason IS NULL
              AND e.event_time_utc IS NOT NULL AND e.ecs_data ? '@timestamp'
              AND e.connection_id = s.connection_id AND r.connection_identity = e.connection_id
              AND r.connection_id = e.connection_id AND e.normalizer_id = s.normalizer_id
              AND r.normalizer_id = e.normalizer_id AND r.kafka_topic_identity = s.kafka_topic_identity
              AND r.kafka_topic = s.topic_name AND e.kafka_topic = r.kafka_topic
              AND r.kafka_partition = e.kafka_partition AND r.kafka_offset = e.kafka_offset
              AND r.backend_processed_at = e.backend_processed_at
              AND r.backend_received_at = e.backend_received_at
            GROUP BY e.kafka_partition ORDER BY 1
        """), {"source": SOURCE}).all()
        controls = data["controls"]["partitions"]
        require(rows == [(p["kafka_partition"], p["first_offset"], p["last_offset"], p["n"])
                         for p in controls], "one-to-one delivery and marker coverage")
        state = conn.execute(text("""SELECT topic_identity, positions, counts
            FROM app.source_telemetry_state WHERE source_id=:source"""), {"source": SOURCE}).one()
        require(state.topic_identity == source["kafka_topic_identity"]
                and state.positions == {str(p["kafka_partition"]): p["n"] for p in controls}
                and state.counts["totals"] == {"complete": N}, "telemetry")
        require(conn.scalar(text("""SELECT baseline_complete AND copied_events=0 AND
            deleted_events=0 AND released_hot=0 FROM app.source_storage_tally""")), "storage tally")
        grid = conn.execute(text("""WITH windows AS (
            SELECT floor(extract(epoch FROM event_time_utc - timestamp '2005-06-03 22:45')/900) AS k,
                   count(*) AS n FROM logs.parsed_logs GROUP BY 1)
            SELECT sum(n) FILTER (WHERE k < 0), sum(n) FILTER (WHERE k >= 20613),
                   sum(n) FILTER (WHERE k = 0), max(n), count(*) FILTER (WHERE k BETWEEN 0 AND 20612),
                   sum(n) FILTER (WHERE k BETWEEN 0 AND 20612), count(*) FILTER (WHERE k BETWEEN 0 AND 1238),
                   count(*) FILTER (WHERE k BETWEEN 1239 AND 20612)
            FROM windows""")).one()
        require(tuple(grid) == (645, 8, 3785, 103213, 8621, 4747310, 512, 8109), "event grid")
        print("verified database", rows, tuple(grid), perf_counter() - start, flush=True)


def preview_pair(database, catalog, *, suffix=""):
    """Run the regular queued preview steps without a competing scheduler."""
    actor = uuid4()
    expected = [3785, 18, 2, 3783, 0, 0, 0, 0, 0, 0, 0, 18]
    cards = []
    for name, width in (("3A", 6), ("3B", 12)):
        body = AggregatePreviewRequest.model_validate_json((HISTORY / f"{name}.preview.json").read_bytes())
        with database.session_factory() as session:
            api = build_aggregate_service(session, catalog)
            checked = api.validate(body)
            start = perf_counter()
            identity = api.start_preview(body, actor)["id"]
            for _ in range(20):
                api.advance_preview(identity)
                status = api.preview_status(identity, actor)
                require(not status["error"], f"{name} preview")
                if status["state"] == "complete":
                    break
            elapsed = perf_counter() - start
            require(status["state"] == "complete", f"{name} completion")
            result = status["result"]
            require(result.rule_hash == checked.rule_hash and result.event_count == 3785
                    and [feature.value for feature in result.features] == expected[:width],
                    f"{name} control vector")
            request = CreateAggregateRequest(**body.model_dump(), name=name + suffix,
                rule_hash=checked.rule_hash, preview_id=identity, auto_cleanup_enabled=False)
            card = api.create(request, actor, uuid4().hex)
            api.aggregate_command(card.id, actor, uuid4().hex, "start")
            cards.append(api.card(card.id))
            print("preview", name, elapsed, checked.rule_hash, card.id, card.schedule_id,
                  api.repository.run(identity).proof["timings"], flush=True)
    require(len({c.id for c in cards}) == len({c.schedule_id for c in cards}) == 2, "fresh schedules")
    return cards


def scan_sample(database, catalog, card):
    """Time the real RR, lock, position update and commit for adjacent pages."""
    from sqlalchemy import event

    times = []
    after = None
    trace = []

    def observe(conn, cursor, statement, params, ctx, many):
        # No bind values, raw events, connection parameters or exception text.
        trace.append((perf_counter(), statement.strip().split()[0],
                      hashlib.sha256(statement.encode()).hexdigest()[:12],
                      [key for key in ("parsed_logs", "event_archive_events", "history_ranges",
                       "aggregate_coverage", "aggregate_schedules", "aggregate_closures",
                       "aggregate_membership", "aggregate_history_spans") if key in statement]))

    event.listen(database.engine, "before_cursor_execute", observe)
    try:
        with database.session_factory() as session:
            api = build_aggregate_service(session, catalog)
            for _ in range(30):
                execution = api._execution_service()
                trace.clear()
                start = perf_counter()
                try:
                    result = execution._scan(card.id, UUID(SOURCE), card.schedule_id,
                                             card.execution_generation, after)
                except (DBAPIError, DomainError, EventTimeBudgetError):
                    print("scan failed", card.name, len(times), times, perf_counter() - start,
                          [(at - start, *fields) for at, *fields in trace], flush=True)
                    raise
                times.append(perf_counter() - start)
                require(result["state"] == "scanned" and result["records"] == 500, "page")
                schedule = api.repository.schedule(card.schedule_id)
                require(schedule.scan_after and (after is None or schedule.scan_after > after), "progress")
                after = schedule.scan_after
                session.rollback()
    finally:
        event.remove(database.engine, "before_cursor_execute", observe)
    print("scan seconds", times, "p95", sorted(times)[28], flush=True)
    return times


def test_restore(isolated_migration_database, capsys):
    from pipeline_cost import series

    with capsys.disabled():
        database = isolated_migration_database[1]
        restore(database)
        catalog = PackagedEcsCatalog.load()
        with database.session_factory() as session:
            api = build_aggregate_service(session, catalog)
            started = perf_counter()
            rebuilt = refresh_history(api.repository, api.uow, UUID(SOURCE), OperationBudget(720))
            require(rebuilt == 256, "delivery summaries")
            print("history build seconds", perf_counter() - started, database_bytes(database), flush=True)
        failed = []
        try:
            series(database, catalog, UUID(SOURCE),
                   datetime.fromisoformat("2005-06-03T22:45:00Z"), 900, N,
                   datetime.fromisoformat("2026-12-24T10:44:29Z"), repeats=1)
        except (DBAPIError, DomainError, EventTimeBudgetError) as error:
            failed.append(("queries", type(error).__name__))
            print("failed", failed[-1], flush=True)
        for card in preview_pair(database, catalog):
            try:
                scan_sample(database, catalog, card)
            except (DBAPIError, DomainError, EventTimeBudgetError) as error:
                failed.append((card.name, type(error).__name__))
                print("failed", failed[-1], flush=True)
        require(not failed, failed)


if __name__ == "__main__":
    validate_history()
