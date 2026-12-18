"""Short managed-development diagnostic, never enabled for timed comparisons."""

import json
import statistics
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime
from itertools import pairwise
from uuid import uuid4

from sqlalchemy import text

# Instrument only the disposable API process. No SQL, parameters or event IDs
# leave this process. Timings for SQL and normalization are nested in the batch.
_API_TRACE = """
import json, os, threading, time, uvicorn
from collections import Counter
from datetime import datetime, UTC
from sqlalchemy import event
from sqlalchemy.engine import Engine
from app.kafka import ConfluentKafkaConsumer
from app.services.implementations import consumers
from app.services.implementations.consumers import _SourceWorker
from app.services.implementations.ingest_timing import IngestTiming
from app.services.implementations.wal_guard import CaptureGuard

local = threading.local()
process = _SourceWorker._process_batch
record = IngestTiming.record
commit = ConfluentKafkaConsumer.commit
slots = consumers._PROCESSING_SLOTS
pool = consumers.ThreadPoolExecutor
status = CaptureGuard.status

def diagnostic_pool(*, max_workers, thread_name_prefix):
    # Only the first disposable managed topic has six partitions.
    if os.environ.get("TEST_SIX") == "1" and thread_name_prefix.startswith("ingest-"):
        max_workers = 6
    return pool(max_workers=max_workers, thread_name_prefix=thread_name_prefix)

class TimedSlots:
    def __enter__(self):
        begin = time.perf_counter_ns()
        slots.acquire()
        local.acquired = time.perf_counter_ns()
        local.times["slot_wait"] = local.acquired - begin

    def __exit__(self, *exc):
        local.released = time.perf_counter_ns()
        slots.release()

consumers.ThreadPoolExecutor = diagnostic_pool
consumers._PROCESSING_SLOTS = TimedSlots()

def emit(label, values):
    # One atomic pipe write, including the newline. Partition workers
    # otherwise interleave the two writes made by print().
    data = (label + " " + json.dumps(values) + chr(10)).encode("ascii")
    if len(data) > 4096 or os.write(1, data) != len(data):
        raise RuntimeError("Incomplete diagnostic line")

def timed_batch(worker, messages, config):
    first = messages[0]
    queued = (datetime.now(UTC) - first.received_at).total_seconds()
    local.times, local.counts = Counter(), Counter()
    begin = time.perf_counter_ns()
    try:
        result = process(worker, messages, config)
        local.times["batch"] = time.perf_counter_ns() - begin
        local.times["oldest_wait"] = int(queued * 1e9)
        emit("DENSE", [first.topic, first.partition, len(messages), local.times,
                       local.counts, local.acquired, local.released])
        return result
    finally:
        local.times = None

def timed_record(timing, stage, duration_ns):
    if getattr(local, "times", None) is not None:
        local.times[stage] += duration_ns
    return record(timing, stage, duration_ns)

def checked_guard(guard):
    observed = status(guard)
    if not observed.ready and getattr(local, "times", None) is not None:
        emit("GUARD_RETRY", observed.reason)
    return observed

def timed_commit(consumer, offsets, timeout):
    begin = time.perf_counter_ns()
    result = commit(consumer, offsets, timeout)
    if len(offsets) == 1:
        emit("CONFIRM", [offsets[0].topic, offsets[0].partition, time.perf_counter_ns()-begin])
    return result

@event.listens_for(Engine, "before_cursor_execute")
def before(conn, cursor, statement, params, ctx, many):
    if getattr(local, "times", None) is None:
        return
    sql = statement.lower()
    op = sql.split(None, 1)[0]
    if op == "select":
        if "processed_kafka_records" in sql:
            op = "positions"
        elif "agent_deliveries" in sql:
            op = "deliveries"
        elif "kafka_connections" in sql and "for share" in sql:
            op = "connection_share"
    local.counts[op] += 1
    ctx.dense = ("sql_" + op, time.perf_counter_ns())

@event.listens_for(Engine, "after_cursor_execute")
def after(conn, cursor, statement, params, ctx, many):
    if hasattr(ctx, "dense"):
        name, start = ctx.dense
        local.times[name] += time.perf_counter_ns() - start

_SourceWorker._process_batch = timed_batch
IngestTiming.record = timed_record
CaptureGuard.status = checked_guard
ConfluentKafkaConsumer.commit = timed_commit
uvicorn.run("app.main:app", host="0.0.0.0", port=8000, proxy_headers=True,
            forwarded_allow_ips=os.environ.get("FORWARDED_ALLOW_IPS", "172.30.0.10"))
"""

# Match a blocked cluster binding to the backend holding the corresponding
# shared transaction lock. Inspect only the current test DB, no query text output.
_WAIT = text("""
    SELECT a.query ILIKE '%FOR UPDATE%' AS exclusive, a.wait_event,
           EXISTS (
             SELECT 1 FROM pg_stat_activity h
             WHERE h.pid = ANY(pg_blocking_pids(a.pid))
               AND h.datname = current_database()
               AND h.xact_start < a.query_start
           ) AS older_transaction
    FROM pg_stat_activity a
    WHERE a.datname = current_database() AND a.wait_event_type = 'Lock'
      AND a.query ILIKE '%kafka_connections%' AND a.pid <> pg_backend_pid()
""")


_PROVISION = """
import runpy
from confluent_kafka import admin
original = admin.NewTopic
primary = None
def temporary_topic(name, **kwargs):
    global primary
    if name.startswith("managed.work."):
        primary = primary or name
        if name == primary:
            kwargs["num_partitions"] = 6
    return original(name, **kwargs)
admin.NewTopic = temporary_topic
runpy.run_module("app.agent_provisioner", run_name="__main__")
"""


def diagnostic_overlay(run, *, six=False):
    overlay = run / "dense.json"
    services = {
        "api": {"command": ["python", "-B", "-c", _API_TRACE],
                "environment": {"DIPLOMA_INGEST_TIMING": "1", "TEST_SIX": str(int(six))}},
    }
    if six:
        services["provisioner"] = {"command": ["python", "-B", "-c", _PROVISION]}
    overlay.write_text(json.dumps({"services": services}), encoding="utf-8")
    return overlay


def archive_counts(metrics):
    with metrics.database.engine.connect() as conn:
        conn.exec_driver_sql("SET TRANSACTION READ ONLY")
        return dict(conn.execute(text("""
            SELECT count(*) AS archived,
                   count(*) FILTER (WHERE h.id IS NULL) AS released
            FROM logs.event_archive_events e
            JOIN logs.event_archive_parts p ON p.id = e.part_id AND p.retired_at IS NULL
            LEFT JOIN logs.parsed_logs h ON h.id = e.event_id
            WHERE e.source_identity = :source
        """), {"source": metrics.source_id}).mappings().one())


@contextmanager
def observe_server(metrics, command):
    stop = threading.Event()
    waits, cpu, failures = Counter(), defaultdict(list), []
    project = metrics.env["COMPOSE_PROJECT_NAME"]

    def locks():
        with metrics.database.engine.connect() as conn:
            conn.execution_options(isolation_level="AUTOCOMMIT")
            while not stop.is_set():
                for exclusive, reason, older in conn.execute(_WAIT):
                    kind = "update" if exclusive else "share"
                    waits[f"{kind}_{reason}_older_{older}"] += 1
                waits["samples"] += 1
                stop.wait(0.05)

    def usage():
        services = ["api", "postgres", "archive-worker", "agent-ingest", "wal-decoder"]
        while not stop.is_set():
            result = command(["docker", "stats", "--no-stream", "--format", "{{json .}}",
                              *(f"{project}-{s}-1" for s in services)],
                             env=metrics.env, capture=True, timeout=30)
            for item in map(json.loads, result.splitlines()):
                cpu[item["Name"]].append(float(item["CPUPerc"].rstrip("%")))
            stop.wait(4)

    def guard(fn):
        try:
            fn()
        except Exception as exc:  # noqa: BLE001 - report thread failures without raw SQL
            failures.append(type(exc).__name__)

    threads = [threading.Thread(target=guard, args=(fn,)) for fn in (locks, usage)]
    for thread in threads:
        thread.start()
    try:
        yield
    finally:
        stop.set()
        for thread in threads:
            thread.join()
    if failures or not cpu or not waits:
        raise RuntimeError(f"Incomplete server samples {failures}")
    print("LOCK_SAMPLES", json.dumps(waits))
    print("SERVER_CPU", json.dumps({key: [len(v), statistics.mean(v), max(v)]
                                   for key, v in cpu.items()}))


def occupancy(intervals, start, end):
    changes = []
    elapsed = 0
    for left, right in intervals:
        left, right = max(left, start), min(right, end)
        if right > left:
            elapsed += right - left
            changes.extend(((left, 1), (right, -1)))
    peak = current = 0
    for _, delta in sorted(changes):
        current += delta
        peak = max(peak, current)
    return {"peak": peak, "mean": elapsed / (end - start),
            "share_of_six": elapsed / (6 * (end - start))}


@contextmanager
def concurrent_source(main, client, metrics, path, input_id):
    """Identical HTTPS load on an independent three-partition source in each comparison."""
    deliveries, records = {}, []
    with path.open("rb") as stream:
        for _ in range(1536):
            offset = stream.tell()
            deliveries[offset] = str(uuid4())
            records.append({"origin_offset": offset, "origin_path": str(path),
                            "delivery_id": deliveries[offset],
                            "log": stream.readline().decode().rstrip("\r\n")})
    if len(metrics.kafka()["partitions"]) != 3 or len(deliveries) != len(records):
        raise RuntimeError("Unexpected peer source")
    sent, saved, progress, checkpoints = {}, {}, [], []
    start = time.perf_counter()

    def send():
        # A burst enables the normal high-lag path. Follow with 16 paced groups.
        for i in range(17):
            time.sleep(max(0, start + i - time.perf_counter()))
            group = records[512 + (i-1)*64:512 + i*64] if i else records[:512]
            stamp = datetime.now(UTC).isoformat()
            for record in group:
                record["timestamp"] = stamp
                sent[record["origin_offset"]] = time.perf_counter()
            client.send(str(metrics.source_id), "work", group, input_id=input_id)

    def monitor():
        next_check = 3
        while time.perf_counter() - start < 180:
            with metrics.database.engine.connect() as conn:
                conn.exec_driver_sql("SET TRANSACTION READ ONLY")
                offsets = conn.scalars(text("""
                    SELECT origin_offset FROM logs.agent_deliveries
                    WHERE source_id = :source AND result_status = 'complete'
                """), {"source": metrics.source_id}).all()
            now = time.perf_counter()
            if len(offsets) > len(saved):
                for offset in offsets:
                    saved.setdefault(offset, now)
                progress.append((now, len(saved)))
            if now - start >= next_check or len(saved) == len(records):
                kafka = metrics.kafka()
                checkpoints.append((now - start, len(saved), kafka["committed"], kafka["lag"]))
                next_check = now - start + 3
                if len(saved) == len(records) and kafka["lag"] == 0:
                    return
            time.sleep(0.15)
        raise RuntimeError("Second source did not drain")

    with ThreadPoolExecutor(2) as pool:
        sending, watching = pool.submit(send), pool.submit(monitor)
        yield
        sending.result()
        watching.result()
    overlap = [n for t, n in progress if main.groups[0][0] <= t < main.ack_at[-1]]
    if not overlap or len(set(overlap)) < 2:
        raise RuntimeError("Missing simultaneous progress of the second source")
    latencies = [saved[k] - sent[k] for k in saved]
    elapsed = progress[-1][0] - start
    print("PEER", json.dumps({
        "seconds": elapsed, "rate": len(saved) / elapsed, "first": progress[0][0] - start,
        "max_pause": max(b[0] - a[0] for a, b in pairwise(progress)),
        "median_latency": statistics.median(latencies), "max_latency": max(latencies),
        "checkpoints": checkpoints, "during_main": [overlap[0], overlap[-1]],
        **metrics.verify(path, deliveries),
    }), flush=True)


def report_server(metrics, command, peer=None):
    from ingest_baseline import _timing_summary

    logs = command([*metrics.compose, "logs", "--no-color", "--no-log-prefix", "api"],
                   env=metrics.env, capture=True, timeout=60)
    timings, calls, commits, sizes = (defaultdict(Counter), defaultdict(Counter),
                                     defaultdict(list), defaultdict(list))
    intervals = defaultdict(list)
    retries = Counter()
    for line in logs.splitlines():
        if line.startswith("GUARD_RETRY "):
            retries[json.loads(line[12:])] += 1
        if line.startswith("DENSE "):
            topic, part, size, times, sql, begin, end = json.loads(line[6:])
            intervals[topic].append((begin, end))
            if topic != metrics.item.topic:
                continue
            sizes[part].append(size)
            timings[part].update(times)
            calls[part].update(sql)
        elif line.startswith("CONFIRM "):
            topic, part, elapsed = json.loads(line[8:])
            if topic == metrics.item.topic:
                commits[part].append(elapsed / 1e6)
    if not sizes:
        raise RuntimeError("No dense batch samples")
    print("GUARD_RETRIES", json.dumps(retries))
    main = intervals[metrics.item.topic]
    span = min(a for a, _ in main), max(b for _, b in main)
    other = intervals[peer.item.topic] if peer else []
    print("SLOTS", json.dumps({"duration": (span[1] - span[0]) / 1e9,
                               "main": occupancy(main, *span), "peer": occupancy(other, *span),
                               "combined": occupancy(main + other, *span)}))
    for part, values in sorted(sizes.items()):
        print("PARTITION", json.dumps({
            "partition": part, "batches": len(values), "rows": sum(values),
            "mean_rows": statistics.mean(values), "size_range": [min(values), max(values)],
            "mean_batch_ms": {k: round(v / len(values) / 1e6, 3) for k, v in timings[part].items()},
            "sql_calls": calls[part], "commits": len(commits[part]),
            "mean_kafka_commit_ms": statistics.mean(commits[part]),
        }))
    info = _timing_summary(metrics.compose, metrics.env, command, [metrics.item])
    stages = info["sources"][metrics.item.name]["stages"]
    print("TIMING", json.dumps({k: [v["count"], v["weighted_mean_ms"], v["max_ms"]]
                               for k, v in stages.items()}), flush=True)
