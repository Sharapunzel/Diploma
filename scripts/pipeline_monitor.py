"""Read-only sampling of the owned Compose project and the real Kafka group."""

import json
import shutil
import time
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from threading import Event, Thread

from confluent_kafka import Consumer, TopicPartition
from pipeline_feed import check, emit, stats


def ingest_timings(live, compose, command):
    """Keep only aggregated spans from the isolated API, never its raw logs."""
    logs = command([*compose, "logs", "--no-color", "api"], env=live.env, capture=True)
    samples = defaultdict(list)
    for line in logs.splitlines():
        _, marker, raw = line.partition("ingest_benchmark_timing ")
        if not marker:
            continue
        summary = json.loads(raw)
        if summary["source_id"] == live.source_id:
            for key, row in summary["stages"].items():
                samples[key].append(row["mean_ms"])
    for key, values in sorted(samples.items()):
        emit("ingest_stage", [key, stats(values)])
    check(samples, "ingest timings")


def write_report(live, before, after):
    from pipeline_writes import spans

    for name in sorted(before):
        scans, reads, hits = (a - b for a, b in zip(after[name], before[name], strict=True))
        if reads or scans:
            emit("write_index", [name, scans, reads, hits])
    batches = spans(live.db, live.source_id)
    durations = defaultdict(list)
    for row in batches:
        for key, start, end in (
            ("before_version", "started", "requested"),
            ("version_upsert", "requested", "acquired"),
            ("held_to_commit", "acquired", "committed"),
            ("positions", "started", "positions"),
            ("deliveries", "positions", "deliveries"),
            ("events", "deliveries", "events"),
            ("markers", "events", "markers"),
            ("commit_tail", "markers", "committed"),
            ("write_to_commit", "started", "committed"),
        ):
            if row[start] is not None and row[end] is not None:
                durations[key].append((row[end] - row[start]).total_seconds() * 1000)
    emit("write_batches", [len(batches), sum(r["n"] for r in batches), stats([r["n"] for r in batches])])
    for key, values in durations.items():
        emit("write_ms", [key, stats(values)])
    points = live.rows("""SELECT window_index,event_count,calculation_status,completeness,
        completeness_reason FROM logs.working_window_points WHERE schedule_id=:a ORDER BY window_index""")
    emit("write_windows", [list(r.values()) for r in points])
    check(batches and len(durations["held_to_commit"]) == len(batches), "missing commit clocks")


class Monitor:
    def __init__(self, live, compose, command, *, warming=False):
        self.live, self.compose, self.command = live, compose, command
        self.warming = warming
        self.stop = Event()
        self.samples = []
        self.metrics = defaultdict(list)
        self.after = {}
        self.table_counts = {}
        self.error = None
        self.thread = Thread(target=self._sample, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, typ, *_):
        self.stop.set()
        self.thread.join(60)
        for key in sorted(self.metrics):
            emit("worker_sample", [key, stats(self.metrics[key])])
        if typ is None:
            check(not self.thread.is_alive() and self.error is None, ("monitor", self.error))
            check(len(self.samples) >= 3, "resource samples")
            for i in range(3):
                n = len(self.samples)
                part = self.samples[i * n // 3 : (i + 1) * n // 3]
                emit(
                    "usage",
                    [
                        i,
                        len(part),
                        part[-1],
                        {k: stats([record["cpu"][k] for record in part]) for k in part[0]["cpu"]},
                    ],
                )
                partitions = part[0]["parts"]
                if self.warming:
                    partitions = set.intersection(*(set(item["parts"]) for item in part))
                for p in partitions:
                    emit(
                        "queue",
                        [
                            i,
                            p,
                            stats([item["parts"][p][0] for item in part]),
                            stats([item["parts"][p][1] for item in part]),
                        ],
                    )

    def _sample(self):
        env = self.live.env
        try:
            names = self.command(
                [*self.compose, "ps", "--status", "running", "--format", "{{.Name}}"],
                env=env,
                capture=True,
                timeout=10,
            ).splitlines()
            if self.live.tail.container:
                names.append(self.live.tail.container)
            prefix = env["COMPOSE_PROJECT_NAME"] + "-"
            check(all(n.startswith(prefix) for n in names), "resource scope")
            client = Consumer(
                {
                    "bootstrap.servers": env["KAFKA_TEST_BOOTSTRAP_SERVERS"],
                    "security.protocol": env["KAFKA_TEST_SECURITY_PROTOCOL"],
                    "sasl.mechanisms": "SCRAM-SHA-512",
                    "sasl.username": "diploma-kafka-admin",
                    "enable.auto.commit": False,
                    "enable.auto.offset.store": False,
                    "allow.auto.create.topics": False,
                    "sasl.password": Path(env["KAFKA_TEST_ADMIN_PASSWORD_FILE"]).read_text().strip(),
                    "group.id": f"diploma-source-{self.live.source_id}",
                }
            )
            try:
                while not self.stop.is_set():
                    started = time.monotonic()
                    parts = self._partitions(client) if self.live.detector or self.warming else {}
                    if self.warming:
                        emit("warming_queue", [datetime.now(UTC), parts])
                    for service in ("aggregate-worker", "detector-worker"):
                        self._worker(prefix, service)
                    lines = self.command(
                        ["docker", "stats", "--no-stream", "--format", "{{json .}}", *names],
                        env=env,
                        capture=True,
                        timeout=20,
                    )
                    rows = {r["Name"].removeprefix(prefix): r for r in map(json.loads, lines.splitlines())}
                    check(len(rows) == len(names), "running services")
                    size = self.live.rows("""SELECT pg_database_size(current_database()) AS bytes,
                        pg_current_wal_insert_lsn() AS wal, temp_bytes, blks_hit, blks_read,
                        (SELECT count(*) FROM logs.history_ranges WHERE source_id=:s
                         AND version=built_version) AS valid
                        FROM pg_stat_database WHERE datname=current_database()""")[0]
                    self.samples.append(
                        {
                            "at": datetime.now(UTC),
                            "parts": parts,
                            "db": dict(size),
                            "free": shutil.disk_usage(self.live.run).free,
                            "cpu": {k: float(r["CPUPerc"].rstrip("%")) for k, r in rows.items()},
                            "memory": {k: r["MemUsage"] for k, r in rows.items()},
                            "disk": {k: r["BlockIO"] for k, r in rows.items()},
                        }
                    )
                    if len(self.samples) % 6 == 1:
                        emit(
                            "health",
                            [
                                datetime.now(UTC),
                                dict(size),
                                parts,
                                self.live.samples[-1] if self.live.samples else None,
                            ],
                        )
                        self._table_reads()
                        self._database_activity(prefix, rows)
                    self.stop.wait(max(0, started + 10 - time.monotonic()))
            finally:
                client.close()
        except Exception as error:  # noqa: BLE001 - propagate thread failure at the measurement boundary
            self.error = str(error) if isinstance(error, RuntimeError) else type(error).__name__
            emit("monitor_error", self.error)

    def _database_activity(self, prefix, rows):
        sessions = self.live.rows("""SELECT state, wait_event_type, wait_event,
            extract(epoch FROM clock_timestamp()-query_start)::float AS age,
            substring(query from '^[[:space:]]*([A-Za-z]+)') AS operation,
            substring(query from 'logs[.]([a-z_]+)') AS relation,
            cardinality(pg_blocking_pids(pid)) AS blockers
            FROM pg_stat_activity WHERE datname=current_database() AND backend_type='client backend'
            AND pid<>pg_backend_pid() AND state<>'idle' ORDER BY query_start LIMIT 10""")
        status = self.command(
            [
                "docker",
                "exec",
                prefix + "aggregate-worker-1",
                "sh",
                "-ec",
                (
                    "if test -r /sys/fs/cgroup/memory.events; then cat /sys/fs/cgroup/memory.events; "
                    "else cat /sys/fs/cgroup/memory/memory.failcnt /sys/fs/cgroup/memory/memory.oom_control; fi"
                ),
            ],
            env=self.live.env,
            capture=True,
            timeout=5,
        )
        worker = rows["aggregate-worker-1"]
        emit(
            "activity",
            [
                worker["MemUsage"],
                worker["CPUPerc"],
                status.splitlines(),
                self.admission,
                self.latest,
                [dict(s) for s in sessions],
            ],
        )

    def _table_reads(self):
        counts = {}
        for r in self.live.rows("""SELECT t.relname, t.seq_tup_read, t.idx_tup_fetch,
                i.heap_blks_read, i.idx_blks_read, i.heap_blks_hit, i.idx_blks_hit
                FROM pg_stat_user_tables t JOIN pg_statio_user_tables i USING (relid)
                WHERE t.schemaname='logs'"""):
            counts[r["relname"]] = tuple(v or 0 for k, v in r.items() if k != "relname")
        if self.table_counts:
            delta = {
                key: [n - p for n, p in zip(row, self.table_counts[key], strict=True)]
                for key, row in counts.items()
                if key in self.table_counts
            }
            emit("reads", sorted(delta.items(), key=lambda item: sum(item[1]), reverse=True)[:12])
        self.table_counts = counts

    def _worker(self, prefix, service):
        status = json.loads(
            self.command(
                ["docker", "exec", prefix + service + "-1", "cat", "/tmp/" + service + ".json"],
                env=self.live.env,
                capture=True,
                timeout=5,
            )
        )
        steps = status["steps"]
        if service == "aggregate-worker":
            self.admission = status["admission"]
            self.latest = [[r["started_at"], r["state"], r.get("action")] for r in steps[-4:]]
        for row in steps:
            identity = row.get("aggregate_id") or row["detector_id"]
            if identity in self.after and row["started_at"] <= self.after[identity]:
                continue
            self.after[identity] = row["started_at"]
            action = row.get("action") or row.get("state") or row.get("result") or "unknown"
            for name in ("total_seconds", "queue_seconds", "records", "seconds", "state_seconds"):
                if row.get(name) is not None:
                    self.metrics[identity, action, name].append(row[name])
            for name, value in (row.get("transition") or {}).items():
                if type(value) in (int, float):
                    self.metrics[identity, action, name].append(value)
                elif name == "runtime" and isinstance(value, dict):
                    for phase, duration in value.items():
                        if type(duration) in (int, float):
                            self.metrics[identity, action, "runtime." + phase].append(duration)
            for name, value in (row.get("timings") or {}).items():
                if type(value) in (int, float):
                    self.metrics[identity, action, name].append(value)

    def _partitions(self, client):
        topic = self.live.topic
        # Explicit assignment without subscribing, storing or committing offsets.
        parts = client.committed([TopicPartition(topic, p) for p in range(3)], timeout=5)
        lag, missing = {}, {}
        for part in parts:
            if self.warming and part.offset < 0:
                continue
            low, high = client.get_watermark_offsets(part, timeout=5)
            check(low <= part.offset <= high and not part.error, "Kafka watermark")
            lag[part.partition] = [high - part.offset, 0, high, part.offset]
            if high > part.offset:
                missing[part.partition] = part
        if missing:
            client.assign(list(missing.values()))
            try:
                deadline = time.monotonic() + 5
                while missing:
                    check(time.monotonic() < deadline, "Kafka oldest record")
                    record = client.poll(0.2)
                    if record is None:
                        continue
                    check(not record.error(), "Kafka read")
                    part = missing.pop(record.partition(), None)
                    if part:
                        _, stamp = record.timestamp()
                        check(record.offset() == part.offset and stamp >= 0, "Kafka timestamp")
                        lag[part.partition][1] = time.time() - stamp / 1000
            finally:
                client.unassign()
        return lag
