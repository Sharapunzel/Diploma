"""TASK-49 fixed synthetic cohort: Events API reads and physical archive storage.

Called by the existing isolated end-to-end profile. The caller owns Compose and
run-directory cleanup. Hot release runs only in its disposable archive-worker.
"""

from __future__ import annotations

import hashlib
import json
import time
from datetime import timedelta
from pathlib import Path
from uuid import UUID

from generate_iis_test_log import DEFAULT_START, line_for
from ingest_baseline import (
    _Api,
    _create_admin,
    _database_snapshot,
    _docker_stats,
    _percentiles,
    _prepare_inputs,
    _start_agent,
    _stop_agent,
    _volume_sizes,
)
from sqlalchemy import create_engine, text

ROWS = (11200, 256, 256)
RELEASE = """\
import json,os
from uuid import UUID
from app.adapters.event_archive_files import ArchiveFileStore
from app.adapters.wal_bootstrap import read_setting
from app.config import settings
from app.db import Database
from app.repositories.sqlalchemy.event_archive import SqlAlchemyEventArchiveRepository
from app.services.implementations.event_archive import EventArchiveServiceImpl

sources=[UUID(value) for value in json.loads(os.environ['TASK49_SOURCES'])]
database=Database(read_setting('DATABASE_URL'))
totals={str(value):0 for value in sources}
try:
    for source in sources:
        while True:
            with database.session_factory() as session:
                service=EventArchiveServiceImpl(SqlAlchemyEventArchiveRepository(session),
                    ArchiveFileStore(settings.archive_root),allow_release=True)
                count=service.release_hot(source)
            totals[str(source)]+=count
            if not count:
                break
    print('TASK49_RELEASE '+json.dumps(totals,sort_keys=True),flush=True)
finally:
    database.dispose()
"""


def _write_input(path: Path, rows: int) -> None:
    with path.open("w", encoding="utf-8", newline="\n") as stream:
        for index in range(rows):
            stream.write(line_for(index, DEFAULT_START, 7200))


def _counts(engine, inputs) -> dict[str, dict[str, int]]:
    result = {}
    with engine.connect() as connection:
        for item in inputs:
            values = connection.execute(text("""
                SELECT (SELECT count(*) FROM logs.processed_kafka_records
                        WHERE source_id=:source AND result_status='complete'),
                       (SELECT count(*) FROM logs.processed_kafka_records
                        WHERE source_id=:source),
                       (SELECT count(*) FROM logs.parsed_logs
                        WHERE source_identity=:source AND normalization_status='complete'),
                       (SELECT count(*) FROM logs.parsed_logs
                        WHERE source_identity=:source),
                       (SELECT count(*) FROM logs.event_archive_events
                        WHERE source_identity=:source),
                       (SELECT count(*) FROM logs.event_archive_failures f
                        JOIN logs.parsed_logs p ON p.id=f.event_id
                        WHERE p.source_identity=:source)
            """), {"source": item.source_id}).one()
            result[item.name] = dict(zip(("durable", "durable_total", "hot", "hot_total",
                                          "archived", "failures"), values))
    return result


def _wait_counts(engine, inputs, *, archived: bool, timeout: int = 300) -> dict:
    deadline = time.monotonic() + timeout
    while True:
        counts = _counts(engine, inputs)
        if all(counts[item.name]["durable"] == rows and
               counts[item.name]["durable_total"] == rows and
               counts[item.name]["hot_total"] == rows and
               (not archived or counts[item.name]["archived"] == rows) and
               counts[item.name]["failures"] == 0
               for item, rows in zip(inputs, ROWS)):
            return counts
        if time.monotonic() >= deadline:
            raise RuntimeError(f"TASK-49 cohort did not drain: {counts}")
        time.sleep(2)


def _storage(engine, inputs, compose, env, command) -> dict:
    sizes = _database_snapshot(engine, inputs)["relations"]
    with engine.connect() as connection:
        catalog = connection.execute(text("""
            SELECT count(*), coalesce(sum(file_bytes),0),
                   coalesce(sum(uncompressed_bytes),0)
            FROM logs.event_archive_parts WHERE retired_at IS NULL
        """)).one()
        locators = connection.execute(text("""
            SELECT count(*), coalesce(sum(serialized_bytes),0)
            FROM logs.event_archive_events
        """)).one()
        hot = connection.execute(text("""
            SELECT count(*), coalesce(sum(octet_length(raw)+pg_column_size(ecs_data)),0)
            FROM logs.parsed_logs WHERE source_identity=ANY(:sources)
        """), {"sources": [UUID(item.source_id) for item in inputs]}).one()
        dead = connection.execute(text("""
            SELECT relname,n_dead_tup FROM pg_stat_user_tables
            WHERE schemaname='logs' AND relname IN ('parsed_logs','event_archive_events')
        """)).all()
        database_bytes = connection.execute(text("SELECT pg_database_size(current_database())")).scalar_one()
    return {"database_bytes": database_bytes, "relations": sizes,
            "hot_count": hot[0], "hot_column_bytes": hot[1],
            "catalog_locators": locators[0], "catalog_serialized_bytes": locators[1],
            "archive_parts": catalog[0], "archive_file_bytes": catalog[1],
            "archive_uncompressed_bytes": catalog[2],
            "compression_ratio": round(catalog[2] / catalog[1], 3) if catalog[1] else None,
            "dead_tuple_estimate": dict(dead),
            "volumes": _volume_sizes(compose, env, command)}


def _search(api: _Api, source: str, payload: dict) -> tuple[list[dict], list[float]]:
    records = []
    elapsed = []
    cursor = None
    for _ in range(20):
        query = {**payload, "cursor": cursor} if cursor else payload
        started = time.perf_counter()
        page = api.request("POST", f"/events/sources/{source}/search", query, timeout=20)
        elapsed.append((time.perf_counter() - started) * 1000)
        records.extend(page["items"])
        cursor = page.get("next_cursor")
        if not page["has_more"]:
            if cursor is not None:
                raise RuntimeError("Search returned a cursor without more results")
            return records, elapsed
        if not cursor:
            raise RuntimeError("Search omitted its next cursor")
    raise RuntimeError("TASK-49 query exceeded 20 cursor pages")


def _query_specs(inputs) -> dict[str, tuple[str, dict]]:
    at = DEFAULT_START + timedelta(seconds=720)
    return {
        "narrow": (inputs[0].source_id, {
            "timestamp_from": at.isoformat(),
            "timestamp_to": (at + timedelta(seconds=1)).isoformat(),
            "filters": [{"field": "message", "operator": "eq",
                         "value": line_for(100, DEFAULT_START, 7200).strip()}],
            "sort": "asc", "limit": 20}),
        "wide_cursor": (inputs[0].source_id, {
            "timestamp_from": at.isoformat(),
            "timestamp_to": (at + timedelta(minutes=60)).isoformat(),
            "sort": "desc", "limit": 100}),
        "filtered": (inputs[1].source_id, {
            "timestamp_from": DEFAULT_START.isoformat(),
            "timestamp_to": (DEFAULT_START + timedelta(minutes=30)).isoformat(),
            "filters": [{"field": "http.request.method", "operator": "eq", "value": "GET"}],
            "sort": "asc", "limit": 20}),
    }


def _cohort_identities(engine, inputs) -> dict[tuple[str, str], str]:
    identities = {}
    with engine.connect() as connection:
        for item, expected in zip(inputs, ROWS):
            rows = connection.execute(text("""
                SELECT id, ecs_data #>> '{url,query}'
                FROM logs.parsed_logs WHERE source_identity=:source
            """), {"source": item.source_id}).all()
            if len(rows) != expected:
                raise RuntimeError(f"Cohort identity count differs: {item.name}")
            for event_id, query in rows:
                key = (item.source_id, query)
                if (not isinstance(query, str) or not query.startswith("rid=") or
                    key in identities):
                    raise RuntimeError(f"Duplicate or missing cohort identity: {item.name}")
                identities[key] = str(event_id)
    return identities


def _stable_id(row: dict, source: str, identities: dict) -> str:
    query = row["fields"].get("url", {}).get("query")
    try:
        return identities[(source, query)]
    except (KeyError, TypeError) as error:
        raise RuntimeError(f"Events API returned an unknown cohort event: {source} {query}") from error


def _read_phase(api: _Api, inputs, identities: dict, baseline: dict | None) -> tuple[dict, dict]:
    results = {}
    signatures = {}
    for name, (source, payload) in _query_specs(inputs).items():
        observations = []
        first_opaque = None
        for _ in range(5):
            rows, durations = _search(api, source, payload)
            identity = [(_stable_id(row, source, identities), row["fields"],
                         row["event_timestamp"]) for row in rows]
            if len({entry[0] for entry in identity}) != len(rows):
                raise RuntimeError(f"Duplicate cohort identities in Events API: {name}")
            if name in signatures and signatures[name] != identity:
                raise RuntimeError(f"Unstable Events API page in {name}")
            signatures[name] = identity
            if first_opaque is None and rows:
                first_opaque = rows[0]["id"]
            observations.extend(durations)
        if baseline is not None and signatures[name] != baseline[name]:
            raise RuntimeError(f"Events API result changed across storage phases: {name}")
        if not signatures[name]:
            raise RuntimeError(f"Empty Events API result: {name}")
        opaque = first_opaque
        cards = []
        raw = None
        first_card = None
        for _ in range(5):
            started = time.perf_counter()
            card = api.request("GET", f"/events/sources/{source}/events/{opaque}")
            cards.append((time.perf_counter() - started) * 1000)
            if card["id"] != opaque or not card["details"]["raw"]:
                raise RuntimeError(f"Events API card changed: {name}")
            if raw is not None and card["details"]["raw"] != raw:
                raise RuntimeError(f"Events API card is unstable: {name}")
            stable_card = {**card, "id": _stable_id(card, source, identities)}
            if first_card is not None and stable_card != first_card:
                raise RuntimeError(f"Events API card content is unstable: {name}")
            raw = card["details"]["raw"]
            first_card = stable_card
            if baseline is not None and card["details"]["raw"] != baseline[name + "_raw"]:
                raise RuntimeError(f"Events API raw content changed: {name}")
            if baseline is not None and stable_card != baseline[name + "_card"]:
                raise RuntimeError(f"Events API card content changed: {name}")
        signatures[name + "_raw"] = raw
        signatures[name + "_card"] = first_card
        digest = hashlib.sha256(json.dumps(
            {"items": signatures[name], "raw": raw}, sort_keys=True,
            separators=(",", ":")).encode()).hexdigest()
        results[name] = {"events": len(signatures[name]), "pages_per_read": len(observations) // 5,
                         "search_ms": _percentiles(observations), "get_ms": _percentiles(cards),
                         "sha256": digest, "first_event_uuid": signatures[name][0][0],
                         "first_raw": card["details"]["raw"]}
    return results, signatures


def _frame_scope(engine, inputs) -> dict:
    result = {}
    with engine.connect() as connection:
        for name, (source, payload) in _query_specs(inputs).items():
            row = connection.execute(text("""
                SELECT count(DISTINCT f.part_id), count(*),
                       coalesce(sum(f.uncompressed_bytes),0)
                FROM logs.event_archive_frames f
                JOIN logs.event_archive_parts p ON p.id=f.part_id
                WHERE p.source_identity=:source AND p.retired_at IS NULL
                  AND f.max_event_time>=:start AND f.min_event_time<:stop
            """), {"source": source, "start": payload["timestamp_from"],
                   "stop": payload["timestamp_to"]}).one()
            result[name] = {"parts": row[0], "frames": row[1], "uncompressed_bytes": row[2]}
    return result


def run_archive_performance(compose, project, env, run, command) -> None:
    username, password = _create_admin(command, env)
    api = _Api(env)
    api.login(username, password)
    inputs = _prepare_inputs(api, run, project,
        [(f"cohort{index}", 0, False) for index in range(1, 4)], env, compose, command)
    engine = create_engine(env["TEST_DATABASE_URL"])
    report = {"project": project, "rows": dict(zip((item.name for item in inputs), ROWS)),
              "generator": {"start": DEFAULT_START.isoformat(), "interval_ms": 7200,
                            "sha256": hashlib.sha256((Path(__file__).parent /
                                "generate_iis_test_log.py").read_bytes()).hexdigest()},
              "script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
              "loopback": {"proxy": env["PROXY_BIND"], "postgres": env["POSTGRES_BIND"],
                           "kafka": env["KAFKA_TEST_BOOTSTRAP_SERVERS"]}}
    try:
        report["empty"] = _storage(engine, inputs, compose, env, command)
        for item in inputs:
            _start_agent(item, compose, project, env, command)
        for item, rows in zip(inputs, ROWS):
            _write_input(item.path, rows)
        report["hot_counts"] = _wait_counts(engine, inputs, archived=False)
        for item in inputs:
            _stop_agent(item, project, env, command)
        report["hot"] = _storage(engine, inputs, compose, env, command)
        identities = _cohort_identities(engine, inputs)
        report["cohort_identity_sha256"] = hashlib.sha256("\n".join(
            f"{source} {query} {event_id}" for (source, query), event_id in
            sorted(identities.items())).encode()).hexdigest()
        hot_before = _docker_stats(compose, inputs, env, command)
        report["hot_reads"], signatures = _read_phase(api, inputs, identities, None)
        report["hot_read_resources"] = {"before": hot_before,
                                         "after": _docker_stats(compose, inputs, env, command)}
        command([*compose, "--profile", "archive", "up", "-d", "--wait", "archive-worker"], env=env)
        from ingest_baseline import _version_metadata
        report["versions"] = _version_metadata(compose, inputs, env, command)
        if report["versions"]["container_limits"].get("archive-worker") != {
            "memory_bytes": 512 * 1024 * 1024, "nano_cpus": 1_000_000_000}:
            raise RuntimeError("Archive worker resource limits changed during cohort read")
        report["mixed_counts"] = _wait_counts(engine, inputs, archived=True)
        command([*compose, "--profile", "archive", "stop", "archive-worker"], env=env)
        report["mixed"] = _storage(engine, inputs, compose, env, command)
        report["frame_scope"] = _frame_scope(engine, inputs)
        mixed_before = _docker_stats(compose, inputs, env, command)
        report["mixed_reads"], _ = _read_phase(api, inputs, identities, signatures)
        report["mixed_read_resources"] = {"before": mixed_before,
                                           "after": _docker_stats(compose, inputs, env, command)}
        released = command([*compose, "--profile", "archive", "run", "--rm", "--no-deps",
            "-T", "--user", "10001:10001", "-e",
            f"TASK49_SOURCES={json.dumps([item.source_id for item in inputs])}",
            "archive-worker", "python", "-c", RELEASE], env=env, capture=True, timeout=1200)
        report["release"] = released.strip()
        report["archive_only"] = _storage(engine, inputs, compose, env, command)
        report["archive_only_counts"] = _counts(engine, inputs)
        if (report["archive_only"]["hot_count"] != 0 or
            any(report["archive_only_counts"][item.name]["archived"] != rows or
                report["archive_only_counts"][item.name]["durable"] != rows
                for item, rows in zip(inputs, ROWS))):
            raise RuntimeError("Test-only hot release changed cohort durability or left hot rows")
        with engine.connect() as connection:
            archived_ids = {str(row[0]) for row in connection.execute(text("""
                SELECT event_id FROM logs.event_archive_events
                WHERE source_identity=ANY(:sources)
            """), {"sources": [UUID(item.source_id) for item in inputs]})}
        if archived_ids != set(identities.values()):
            raise RuntimeError("Archive locators do not match the exact hot cohort IDs")
        archived_before = _docker_stats(compose, inputs, env, command)
        report["archive_only_reads"], _ = _read_phase(api, inputs, identities, signatures)
        report["archive_only_read_resources"] = {"before": archived_before,
            "after": _docker_stats(compose, inputs, env, command)}
        source = inputs[0].source_id
        broad = {"timestamp_from": DEFAULT_START.isoformat(),
                 "timestamp_to": (DEFAULT_START + timedelta(hours=23)).isoformat(),
                 "sort": "asc", "limit": 20}
        with engine.connect() as connection:
            scope = connection.execute(text("""
                SELECT count(DISTINCT f.part_id), count(*),
                       coalesce(sum(f.uncompressed_bytes),0)
                FROM logs.event_archive_frames f
                JOIN logs.event_archive_parts p ON p.id=f.part_id
                WHERE p.source_identity=:source AND p.retired_at IS NULL
                  AND f.max_event_time>=:start AND f.min_event_time<:stop
            """), {"source": source, "start": broad["timestamp_from"],
                   "stop": broad["timestamp_to"]}).one()
        report["broad_frame_scope"] = {"parts": scope[0], "frames": scope[1],
                                       "uncompressed_bytes": scope[2]}
        if scope[2] <= 16 * 1024 * 1024:
            raise RuntimeError("Synthetic broad query did not exceed the agreed 16 MiB budget")
        try:
            api.request("POST", f"/events/sources/{source}/search", broad, timeout=20)
        except RuntimeError as error:
            if "code=archive_query_budget_exceeded" not in str(error):
                raise
            report["broad_budget_error"] = str(error)
        else:
            raise RuntimeError("Archive-only over-budget search returned a partial page")
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
            connection.execute(text("VACUUM (ANALYZE) logs.parsed_logs"))
        report["after_vacuum"] = _storage(engine, inputs, compose, env, command)
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
            connection.execute(text("VACUUM FULL logs.parsed_logs"))
        report["after_vacuum_full"] = _storage(engine, inputs, compose, env, command)
        print("ARCHIVE_PERFORMANCE_RESULT " + json.dumps(report, default=str, separators=(",", ":")), flush=True)
    finally:
        for item in inputs:
            _stop_agent(item, project, env, command)
        engine.dispose()
