"""Real-time controlled input and observations for the installed agent profile."""

import json
import shutil
import subprocess
import time
from datetime import UTC, datetime
from math import ceil
from threading import Event, Thread

from ingest_baseline import _kafka_positions
from sqlalchemy import text

WINDOW = 10
RESERVE = 8 * 1024**3


def check(ok, label):
    if not ok:
        raise RuntimeError(f"Pipeline check failed: {label}")


def emit(label, data):
    print("pipeline", label, json.dumps(data, default=str, separators=(",", ":")), flush=True)


def stats(values):
    if not values:
        return {"n": 0}
    ordered = sorted(values)
    n = len(values)
    return {
        "n": n,
        "first": values[0],
        "p50": ordered[ceil(0.5 * n) - 1],
        "p95": ordered[ceil(0.95 * n) - 1],
        "max": ordered[-1],
        "sum": sum(values),
    }


class Tail:
    """One persistent stream. No pre-dated input, accelerated clock or direct event inserts."""

    def __init__(self, container, env, rate):
        self.container, self.env = container, env
        self.rate = rate
        self.stop = Event()
        self.sent = 0
        self.error = None
        self.max_lag = 0.0
        self.thread = Thread(target=self._send, daemon=True)

    def start(self):
        check(isinstance(self.rate, int) and self.rate > 0, "fixed producer rate")
        self.pipe = subprocess.Popen(
            ["docker", "exec", "-i", self.container, "sh", "-c", "cat >> /tmp/managed-agent.log"],
            stdin=subprocess.PIPE,
            env=self.env,
        )
        self.started = time.monotonic()
        emit("producer_start", [datetime.now(UTC), self.rate, 10, 35])
        self.thread.start()

    def _send(self):
        try:
            while not self.stop.is_set():
                target = self.started + self.sent / self.rate
                if self.stop.wait(max(0, target - time.monotonic())):
                    break
                self.max_lag = max(self.max_lag, time.monotonic() - target)
                stamp = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")
                lines = "".join(
                    f"{stamp} p{i:010d} {100 + (i // 200 * 17 + i % 23) % 700:03d}\n"
                    for i in range(self.sent, self.sent + 10)
                )
                self.pipe.stdin.write(lines.encode("ascii"))
                self.pipe.stdin.flush()
                self.max_lag = max(self.max_lag, time.monotonic() - target)
                self.sent += 10
        except (OSError, ValueError) as error:
            self.error = type(error).__name__

    def finish(self):
        elapsed = time.monotonic() - self.started
        self.stop.set()
        self.thread.join(3)
        if self.thread.is_alive():
            self.pipe.kill()
            self.thread.join(3)
        self.pipe.stdin.close()
        try:
            result = self.pipe.wait(10)
        except subprocess.TimeoutExpired:
            self.pipe.kill()
            self.pipe.wait()
            raise
        check(not self.thread.is_alive() and self.error is None and result == 0, "producer")
        emit("producer", [self.sent, self.sent / elapsed, self.max_lag, self.rate, elapsed, datetime.now(UTC)])


class Live:
    def __init__(self, database, source, topic, env, run, container, rate=None):
        self.db, self.source_id = database, str(source)
        self.env, self.run = env, run
        self.topic, self.name = topic, "live"
        self.tail = Tail(container, env, rate)
        self.periods = []
        self.schedule = self.detector = None
        self.samples, self.windows, self.published = [], {}, {}
        self.positions = {}
        self.since = None
        self.saved = 0

    def rows(self, query, **params):
        with self.db.engine.connect() as conn:
            conn.exec_driver_sql("SET LOCAL statement_timeout='300s'")
            return (
                conn.execute(
                    text(query),
                    {"s": self.source_id, "t": self.topic, "a": self.schedule, "d": self.detector, **params},
                )
                .mappings()
                .all()
            )

    def counts(self):
        # A durable prefix per partition. The final reconciliation also checks
        # any duplicate Kafka coordinates against the unique delivery ledger.
        parts = self.rows("""SELECT p, coalesce((SELECT kafka_offset+1 FROM logs.processed_kafka_records
                WHERE connection_identity=s.connection_id AND kafka_topic_identity=s.kafka_topic_identity
                  AND kafka_partition=p ORDER BY kafka_offset DESC LIMIT 1),0) AS high,
                s.connection_id, s.kafka_topic_identity
            FROM app.sources s CROSS JOIN generate_series(0,2) p
            WHERE s.id=:s AND s.topic_name=:t""")
        check(len(parts) == 3, "live partition metadata")
        now = time.monotonic()
        for row in parts:
            p, high = row["p"], row["high"]
            first = self.positions.get(p, 0)
            if high == first:
                continue
            check(high > first, "live offset regression")
            # Keep the observer on the exact generation/partition interval
            # even before PostgreSQL has statistics for the new source.
            # Check ownership of the entire interval before advancing.
            result = self.rows(
                """SELECT count(*) n,
                    count(*) FILTER (WHERE result_status='complete' AND duplicate_of_id IS NULL) AS good
                FROM (SELECT source_id, result_status, duplicate_of_id FROM logs.processed_kafka_records
                    WHERE connection_identity=:connection AND kafka_topic_identity=:generation
                        AND kafka_partition=:p AND kafka_offset>=:first AND kafka_offset<:high OFFSET 0) delta
                WHERE source_id=:s""",
                connection=row["connection_id"],
                generation=row["kafka_topic_identity"],
                p=p,
                first=first,
                high=high,
            )[0]
            check(result["n"] == high - first, "live non-contiguous broker coordinates")
            self.saved += result["good"]
            self.positions[p] = high
        return now, self.saved

    def observe(self):
        check(shutil.disk_usage(self.run).free > RESERVE, "disk reserve")
        check(self.tail.error is None, "producer write")
        now, count = self.counts()
        state = self.rows("""SELECT clock_timestamp() AS at,
            extract(epoch FROM clock_timestamp()-measured_at)::float AS age, positions,
            counts->'totals' AS totals, checkpoint.partitions AS broker,
            extract(epoch FROM clock_timestamp()-checkpoint.observed_at)::float AS checkpoint_age
            FROM app.source_telemetry_state
            LEFT JOIN (SELECT partitions, observed_at FROM logs.source_kafka_checkpoints
                WHERE source_identity=:s ORDER BY observed_at DESC LIMIT 1) checkpoint ON true
            WHERE source_id=:s""")
        waiting = []
        due = None
        if self.detector:
            # First seen after commit is an upper bound on the time of publication.
            points = self.rows("""SELECT w.window_index AS i, w.event_count AS n, w.completeness AS quality,
                d.consumed_index, w.completeness_reason AS quality_reason,
                c.end_utc AS end, c.close_not_before_at AS due, c.closed_at, o.kind, o.reason,
                (o.data->>'actual_completed_at')::timestamptz AS scored, clock_timestamp() AS seen
                FROM logs.working_window_points w JOIN logs.aggregate_closures c ON c.origin_point_id=w.id
                JOIN logs.detectors d ON d.id=:d
                LEFT JOIN logs.detector_outcomes o ON o.working_point_id=w.id AND o.detector_id=:d
                WHERE w.schedule_id=:a ORDER BY w.window_index DESC LIMIT 12""")
            for row in points:
                self.published.setdefault(row["i"], row["seen"])
                if (
                    row["kind"] is None
                    and row["consumed_index"] is not None
                    and row["i"] > row["consumed_index"]
                ):
                    waiting.append(row["closed_at"])
                if row["kind"] and row["i"] not in self.windows:
                    self.windows[row["i"]] = {**row, "first_seen": self.published[row["i"]]}
            if points:
                latest = points[0]
                due = (latest["seen"] - latest["due"]).total_seconds()
                waiting = [len(waiting), (latest["seen"] - min(waiting)).total_seconds() if waiting else 0]
        sample = {
            "seconds": now - self.tail.started,
            "producer_lag": self.tail.max_lag,
            "sent": self.tail.sent,
            "complete": count,
            "telemetry": dict(state[0]) if state else None,
            "positions": dict(self.positions),
            "evaluations": len(self.windows),
            "waiting": waiting,
            "overdue": [int(due // WINDOW), max(0, due - WINDOW)] if due is not None else None,
        }
        self.samples.append(sample)
        return now, count

    def kickoff(self):
        self.tail.start()
        self.since = datetime.now(UTC)

    def drain(self):
        start = time.monotonic()
        self.tail.finish()
        while True:
            _, count = self.counts()
            if count == self.tail.sent:
                kafka = _kafka_positions([self], self.env)[self.name]["partitions"]
                if len(kafka) == 3 and all(
                    p["high"] == p["committed_next"] == self.positions.get(p["partition"], 0) for p in kafka
                ):
                    break
            check(time.monotonic() - start < 60, ("drain", count, self.tail.sent))
            time.sleep(0.5)
        drained = time.monotonic() - start
        emit("drain", [drained, count, kafka])
        check(drained <= 60, "drain deadline")
        # WAL capture is asynchronous and is checked separately from Kafka drain.
        while True:
            if (
                self.rows("""SELECT count(*) n FROM logs.availability_markers
                    WHERE source_identity=:s AND kind='event' AND availability_at IS NOT NULL""")[0]["n"]
                == count
            ):
                break
            check(time.monotonic() - start < 90, "availability capture")
            time.sleep(0.5)
        self.reconcile()

    def reconcile(self):
        # A just-started input is absent from the imported source's statistics.
        # Do this after the timed drain. Keep lookups tied to the exact event
        # even if the optimizer estimates only one row for the new source.
        with self.db.engine.begin() as conn:
            conn.exec_driver_sql("SET LOCAL statement_timeout='300s'")
            conn.exec_driver_sql(
                "ANALYZE app.sources, app.managed_topics, logs.parsed_logs, "
                "logs.agent_deliveries, logs.processed_kafka_records, logs.availability_markers"
            )
        row = self.rows("""SELECT count(*) AS n, count(DISTINCT e.ecs_data->>'message') AS distinct_ids,
            min(e.ecs_data->>'message') AS lo, max(e.ecs_data->>'message') AS hi,
            min(octet_length(e.raw)) AS min_bytes, max(octet_length(e.raw)) AS max_bytes,
            count(m.availability_at) AS captured
            FROM logs.parsed_logs e
            JOIN LATERAL (SELECT agent_id,source_id,result_status FROM logs.agent_deliveries
                WHERE processed_record_id=e.processed_record_id LIMIT 1) d ON true
            JOIN LATERAL (SELECT availability_at FROM logs.availability_markers
                WHERE event_id=e.id AND source_identity=e.source_id AND kind='event' LIMIT 1) m ON true
            JOIN LATERAL (SELECT source_id,duplicate_of_id,result_status,kafka_topic,kafka_topic_identity,
                kafka_offset,kafka_partition,connection_identity FROM logs.processed_kafka_records
                WHERE id=e.processed_record_id LIMIT 1) r ON true
            JOIN app.sources s ON s.id=e.source_id JOIN app.managed_topics t ON t.source_id=s.id
            WHERE e.source_id=:s AND r.source_id=:s AND d.source_id=:s AND r.duplicate_of_id IS NULL
              AND d.result_status='complete' AND e.normalization_status='complete' AND r.result_status='complete'
              AND e.kafka_topic=:t AND r.kafka_topic=:t AND s.kafka_topic_identity=t.topic_identity
              AND t.topic_identity=r.kafka_topic_identity AND t.agent_id=d.agent_id
              AND s.connection_id=r.connection_identity AND e.connection_id=s.connection_id
              AND e.kafka_offset=r.kafka_offset AND e.kafka_partition=r.kafka_partition
              AND e.event_time_reason IS NULL AND (e.ecs_data->>'message') ~ '^p[0-9]{10}$'""")[0]
        emit("identities", dict(row))
        check(
            row["n"] == row["distinct_ids"] == row["captured"] == self.tail.sent
            and row["lo"] == "p0000000000"
            and row["hi"] == f"p{self.tail.sent - 1:010d}",
            "input identities",
        )
        for label, since, until in self.periods or [("input", self.since, self.until)]:
            emit("latency_period", [label, since, until])
            self.latency(since, until)

    def latency(self, since, until):
        duration = until - since
        for i in range(3):
            lower = since + duration * i / 3
            upper = since + duration * (i + 1) / 3
            measures = self.rows(
                """SELECT count(*) AS n,
                percentile_disc(array[.5,.95,1]) within group (order by extract(epoch FROM
                  backend_received_at-fluent_bit_collected_at)) AS to_backend,
                percentile_disc(array[.5,.95,1]) within group (order by extract(epoch FROM
                  backend_processed_at-backend_received_at)) AS processing,
                percentile_disc(array[.5,.95,1]) within group (order by extract(epoch FROM
                  backend_processed_at-(event_time_utc AT TIME ZONE 'UTC'))) AS event_to_save,
                percentile_disc(array[.5,.95,1]) within group (order by extract(epoch FROM
                  m.availability_at-backend_received_at)) AS received_to_commit
                FROM logs.parsed_logs e JOIN LATERAL (SELECT availability_at FROM logs.availability_markers
                    WHERE event_id=e.id AND kind='event' AND source_identity=e.source_id LIMIT 1) m ON true
                WHERE source_id=:s AND backend_processed_at>=:lo
                    AND backend_processed_at<:hi""",
                lo=lower,
                hi=upper,
            )[0]
            emit("latency", [i, lower, upper, dict(measures)])
