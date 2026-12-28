"""Audit only the owned PG18 copy and coordinate the standard archive service."""

import shutil
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

from app.aggregate_composition import build_aggregate_service
from app.aggregation.event_time import OperationBudget
from app.ecs import PackagedEcsCatalog
from app.services.implementations.delivery_history import refresh_history
from pipeline_feed import RESERVE, check, emit
from pipeline_history import SOURCE, N
from pipeline_reconcile import digest
from sqlalchemy import text

# Compare the full union even outside the analysis grid. Each UUID must have
# the same processing identity, event timestamp, receipt and Kafka position.
AUDIT = """
WITH hot AS (
    SELECT id, processed_record_id AS processed, event_time_utc AS stamp,
           backend_processed_at AS loaded,kafka_partition AS part,kafka_offset AS off
    FROM logs.parsed_logs WHERE source_identity=:history
), cold AS (
    SELECT e.event_id AS id, e.processed_record_id AS processed, e.event_time AT TIME ZONE 'UTC' AS stamp,
           e.backend_processed_at AS loaded,e.kafka_partition AS part,e.kafka_offset AS off,
           p.id IS NOT NULL AND p.retired_at IS NULL AND p.source_identity=:history AS active
    FROM logs.event_archive_events e LEFT JOIN logs.event_archive_parts p ON p.id=e.part_id
    WHERE e.source_identity=:history
), members AS (
    SELECT id, h.id IS NOT NULL AS hot, c.id IS NOT NULL AS cold,
           coalesce(h.stamp,c.stamp) AS stamp,coalesce(h.processed,c.processed) AS processed,
           coalesce(h.loaded,c.loaded) AS loaded,coalesce(h.part,c.part) AS part,coalesce(h.off,c.off) AS off,
           (c.id IS NULL OR c.active) AND (h.id IS NULL OR c.id IS NULL OR
               (h.processed,h.stamp,h.loaded,h.part,h.off) IS NOT DISTINCT FROM
               (c.processed,c.stamp,c.loaded,c.part,c.off)) AS consistent
    FROM hot h FULL JOIN cold c USING(id)
), signatures AS (
    SELECT *, stamp>=timestamp '2005-06-03 22:45' AND stamp<timestamp '2005-06-03 23:00' AS initial,
        uuid_send(id)||uuid_send(processed)||timestamp_send(stamp)||timestamptz_send(loaded)||
        int8send(part::bigint)||int8send(off::bigint) AS data FROM members
)
SELECT get_byte(uuid_send(id),0) AS bucket,
    encode(sha256(string_agg(data,''::bytea ORDER BY id)),'hex') AS signature,
    count(*) FILTER(WHERE hot AND NOT cold), count(*) FILTER(WHERE cold AND NOT hot),
    count(*) FILTER(WHERE hot AND cold),
    count(*) FILTER(WHERE initial AND hot AND NOT cold), count(*) FILTER(WHERE initial AND cold AND NOT hot),
    count(*) FILTER(WHERE initial AND hot AND cold), bool_and(consistent AND data IS NOT NULL)
FROM signatures GROUP BY 1 ORDER BY 1
"""


def audit(live, label, expected, *, total=N):
    start = time.monotonic()
    with live.db.engine.connect() as conn:
        conn.exec_driver_sql("SET LOCAL max_parallel_workers_per_gather=0")
        rows = list(conn.execute(text(AUDIT), {"history": SOURCE}))
        archive = conn.execute(
            text("""SELECT count(*),sum(file_bytes),sum(index_bytes),sum(uncompressed_bytes),
            sum(event_count) FROM logs.event_archive_parts
            WHERE source_identity=:s AND retired_at IS NULL"""),
            {"s": SOURCE},
        ).one()
    check(rows and all(r[8] for r in rows), "archive coordinates")
    counts = tuple(sum(r[i] for r in rows) for i in range(2, 8))
    key = digest([(r[0], r[1]) for r in rows])
    emit("storage", [label, counts, key, list(archive), time.monotonic() - start])
    check(
        sum(counts[:3]) == total and sum(counts[3:]) == 3785 and (archive[-1] or 0) == counts[1] + counts[2],
        "storage membership",
    )
    if expected == "hot":
        check(counts[0] == total, "hot source")
    elif expected == "archive":
        check(counts[1] == total, "cold source")
    elif expected == "mixed":
        check(all(counts), "mixed first window")
    else:
        check(counts[1] > 0 and counts[0] > 0, "confirmed transfer")
    return key


def copy_release(live, compose, command, amount, release):
    remaining = amount
    started = time.monotonic()
    while remaining:
        # Docker Desktop's volume and its host can report different reserves.
        free = shutil.disk_usage(live.run).free
        check(free > RESERVE + 1024**3, "archive host reserve")
        requested = min(remaining, 32_768) if release == "interleaved" else remaining
        _archive_batch(live, compose, command, requested, release)
        if release != "interleaved":
            return
        # A normal page ends at a day boundary or byte limit. Count actual
        # transfers so that a short page cannot shift the next batch.
        tally = live.rows(
            """SELECT copied_events, released_hot FROM app.source_storage_tally
               WHERE source_id=:history""",
            history=SOURCE,
        )[0]
        copied = tally["copied_events"]
        check(
            amount - remaining + requested <= copied <= amount and copied == tally["released_hot"],
            "durable archive progress",
        )
        remaining = amount - copied
        emit("archive_progress", [copied, remaining, time.monotonic() - started, free])


def _archive_batch(live, compose, command, amount, release):
    code = Path(__file__).with_name("pipeline_archive_probe.py").read_text(encoding="utf-8")
    command(
        [
            *compose,
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "archive-worker",
            "python",
            "-c",
            code,
            str(amount),
            str(release),
        ],
        env=live.env,
    )


def certify(live, total=N):
    start = time.monotonic()
    with live.db.engine.begin() as conn:
        conn.exec_driver_sql(
            "ANALYZE logs.parsed_logs, logs.event_archive_events, "
            "logs.event_archive_parts, logs.event_archive_frames"
        )
    with live.db.session_factory() as session:
        api = build_aggregate_service(session, PackagedEcsCatalog.load())
        changed = refresh_history(api.repository, api.uow, UUID(SOURCE), OperationBudget(720))
        with api.uow.read_snapshot():
            proof = api.repository._certified(UUID(SOURCE), OperationBudget(10))
            check(proof and proof.total == total, "archive delivery coverage")
    emit("archive_evidence", [changed, total, time.monotonic() - start])


def prepare(pair, compose, command):
    pair.storage = audit(pair.live, "original", "hot")
    if pair.mode in ("archive", "mixed"):
        amount, release = (N, "interleaved") if pair.mode == "archive" else (2048, 1024)
        copy_release(pair.live, compose, command, amount, release)
        certify(pair.live)
        check(audit(pair.live, "prepared", pair.mode) == pair.storage, "initial storage signature")


def transfer(pair, compose, command):
    before = pair.live.samples[-1]["complete"]
    initial = pair.histories()[0]
    started = datetime.now(UTC)
    copy_release(pair.live, compose, command, 2048, "all")
    finished = datetime.now(UTC)
    final = pair.histories()[0]
    after = pair.live.samples[-1]["complete"]
    emit("transfer", [started, finished, before, after, initial, final])
    pair.record(
        after > before
        and any(
            b["n"] > a["n"] or b["scan_after"] != a["scan_after"] for a, b in zip(initial, final, strict=True)
        ),
        "concurrent progress",
    )
