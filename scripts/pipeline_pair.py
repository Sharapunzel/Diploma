"""Real queued previews, two aggregate histories and subsequent general RCFs."""

import json
import shutil
import time
from collections import deque
from datetime import UTC, datetime, timedelta

from pipeline_feed import RESERVE, check, emit, stats
from pipeline_history import HISTORY, SOURCE

ANCHOR = datetime.fromisoformat("2005-06-03T22:45:00Z")
DENSE = int((datetime.fromisoformat("2005-12-01T16:30:00Z") - ANCHOR).total_seconds() // 900)
LIMIT = 20613
CONTROLS = {
    0: [3785, 18, 2, 3783, 0, 0, 0, 0, 0, 0, 0, 18],
    1: [553, 19, 2, 551, 0, 0, 0, 0, 0, 0, 0, 88],
    2: [80, 48, 2, 40, 40, 0, 40, 0, 0, 0, 0.5, 21],
    DENSE: [103213, 51327, 1, 103209, 0, 0, 0, 0, 0, 0, 0, 468],
}


def report_progress(mode, stage, samples, rows, free, at):
    if stage == "coverage":
        count = sum(r["covered"] for r in rows)
        total, unit = len(rows) * 256, "ranges"
    elif stage == "aggregating":
        target = 1050 if mode == "prefix-probe" else LIMIT
        count = sum(min(r["n"], target) for r in rows)
        total, unit = len(rows) * target, "windows"
    elif stage == "detecting":
        # 0..1238 are warm-up inputs. Exclude the extra window and empty tail.
        count = sum(max(0, min(r["consumed_index"] or 0, LIMIT - 1) - 1238) for r in rows)
        total, unit = len(rows) * (LIMIT - 1239), "transitions"
    else:
        return
    samples.append((at, count))
    then, initial = samples[0]
    elapsed = (at - then).total_seconds()
    rate = (count - initial) / elapsed if elapsed > 0 else None
    left = total - count
    eta = at + timedelta(seconds=left / rate) if left and rate and rate > 0 else None
    emit("progress", [mode, stage, unit, then, initial, at, count, count - initial, rate, left, eta, free])


class Pair:
    def __init__(self, live, api, credentials, mode):
        self.live, self.api, self.credentials, self.mode = live, api, credentials, mode
        self.aggregates, self.detectors, self.first = {}, {}, {}
        self.checks = []
        self.activity = {}
        self.preview = {}

    def record(self, ok, reason):
        if not ok:
            self.checks.append(reason)
            emit("gate_failed", reason)

    def start(self):
        names = ("3A", "3B")
        inputs = {}
        for name in names:
            body = json.loads((HISTORY / f"{name}.preview.json").read_bytes())
            check(body["source_id"] == SOURCE != self.live.source_id, "separate sources")
            checked = self.api.request(
                "POST",
                "/aggregates/validate",
                {k: body[k] for k in ("source_id", "aggregate_rule", "kind", "schedule")},
            )
            inputs[name] = body, checked["rule_hash"]
        self.began = time.monotonic()
        emit("begin", [self.mode, datetime.now(UTC)])
        pending = {}
        for name in names:
            pending[name] = (
                time.monotonic(),
                self.api.request("POST", "/aggregates/previews", inputs[name][0])["id"],
            )
        while pending:
            for name, (start, identity) in list(pending.items()):
                job = self.api.request("GET", f"/aggregates/previews/{identity}")
                elapsed = time.monotonic() - start
                check(
                    job["state"] in ("queued", "running", "complete"),
                    ("history preview", name, job["state"], job["error"]),
                )
                check(elapsed < 300, "stalled history preview")
                if job["state"] != "complete":
                    continue
                result = job["result"]
                body, digest = inputs[name]
                check(
                    result["rule_hash"] == digest
                    and result["event_count"] == 3785
                    and [r["value"] for r in result["features"]]
                    == CONTROLS[0][: (6 if name == "3A" else 12)],
                    "control vector",
                )
                self.record(
                    elapsed <= (10 if self.mode in ("database", "analysis", "joint-probe") else 20),
                    (name, "preview", elapsed),
                )
                self.preview[name] = identity
                emit("history_preview", [name, elapsed, digest, identity, result["execution"]])
                del pending[name]
            if pending:
                time.sleep(0.075)
        for name in names:
            body, digest = inputs[name]
            card = self.api.request(
                "POST",
                "/aggregates",
                {
                    **body,
                    "name": name,
                    "rule_hash": digest,
                    "preview_id": self.preview[name],
                    "auto_cleanup_enabled": False,
                },
                idempotent=True,
            )
            self.aggregates[name] = card["id"]
            self.api.request("POST", f"/aggregates/{card['id']}/start", {}, idempotent=True)
        check(len(set(self.aggregates.values())) == 2, "independent aggregates")

    def progress(self, stage, name, token, active=False):
        now = time.monotonic()
        key = (stage, name)
        if key not in self.activity or self.activity[key][0] != token:
            self.activity[key] = (token, now)
        if not active:
            check(now - self.activity[key][1] < 300, ("stalled", stage, name, token))

    def histories(self):
        # The canonical point and membership are one transaction. Check the
        # permanent membership separately after the timed part.
        rows = self.live.rows(
            """SELECT a.name, a.id, s.id AS schedule, a.last_error,
            s.scan_after, s.scan_cycle, s.turn, s.paused,
            w.state AS attempt, w.window_index AS target, w.deadline_at,
            clock_timestamp()<w.deadline_at AND w.state='running' AS active,
            r.state AS workspace, r.prepared, r.position, r.elapsed, r.touched, r.error,
            (SELECT count(*) FROM logs.aggregate_closures c WHERE c.schedule_id=s.id
             AND c.window_index BETWEEN 0 AND 20612) AS n,
            (SELECT min(next_index) FROM logs.aggregate_history_spans h WHERE h.aggregate_id=a.id) AS cursor,
            (SELECT count(*) FROM logs.aggregate_coverage p WHERE p.aggregate_id=a.id AND p.complete
                AND p.execution_generation=s.execution_generation) AS covered
            FROM logs.aggregates a JOIN logs.aggregate_schedules s ON s.id=a.schedule_id
            LEFT JOIN logs.aggregate_window_attempts w ON w.schedule_id=s.id
            LEFT JOIN logs.aggregate_runs r ON r.id=w.attempt_id
            WHERE a.source_identity=:history AND a.id IN (:one,:two) ORDER BY a.name""",
            history=SOURCE,
            one=self.aggregates["3A"],
            two=self.aggregates["3B"],
        )
        check(len(rows) == 2, "aggregate identities")
        for r in rows:
            if r["n"] != LIMIT or not r["scan_cycle"]:
                self.progress(
                    "aggregate",
                    r["name"],
                    (
                        r["n"],
                        r["cursor"],
                        r["scan_after"] if not r["scan_cycle"] else None,
                        r["prepared"],
                        r["position"],
                    ),
                    r["active"],
                )
        if self.mode == "prefix-probe":
            return [dict(r) for r in rows], all(r["n"] >= 1050 for r in rows)
        return [dict(r) for r in rows], all(r["n"] == LIMIT and r["scan_cycle"] >= 1 for r in rows)

    def models(self):
        self.api.login(*self.credentials)
        configs = {}
        for name, identity in self.aggregates.items():
            body = {
                "aggregate_id": identity,
                "history_mode": "manual",
                "history_start_utc": ANCHOR.isoformat(),
                "history_end_utc": "2005-06-16T20:30:00Z",
                "include_empty_windows": False,
                "allow_warmup_gaps": True,
                "accelerated": False,
                "evaluation_mode": "after_warmup",
                "config": {"trees": 100, "sample_size": 256, "output_after": 256, "seed": 42},
            }
            times = []
            for _ in range(20):
                before = time.monotonic()
                result = self.api.request("POST", "/detectors/history-check", body)
                times.append(time.monotonic() - before)
                check(
                    result["status"] == "suitable" and result["eligible_windows"] == 512,
                    ("warmup", name, result["status"], result["eligible_windows"], result["reason"]),
                )
            emit("form", [name, stats(times)])
            self.record(stats(times)["p95"] <= 4, (name, "history deadline"))
            configs[name] = body
        for name, body in configs.items():
            saved = self.api.request("POST", "/detectors", {**body, "name": name}, idempotent=True)
            self.detectors[name] = saved["detector_id"]
        emit("pairs", [SOURCE, self.aggregates, self.detectors])
        self.detect = time.monotonic()
        for identity in self.detectors.values():
            self.api.request("POST", f"/detectors/{identity}/start", idempotent=True)

    def outcomes(self):
        rows = self.live.rows(
            """SELECT d.id,d.name,d.execution_state,d.failure_code,d.consumed_index,
            d.evaluated_index,r.sequence,r.snapshot_sequence,r.evaluations,d.updated_at
            FROM logs.detectors d LEFT JOIN logs.detector_replay r ON r.detector_id=d.id
            WHERE d.id IN (:one,:two) ORDER BY d.name""",
            one=self.detectors["3A"],
            two=self.detectors["3B"],
        )
        check(len(rows) == 2, "detector identities")
        for r in rows:
            check(r["execution_state"] != "failed", ("detector failed", dict(r)))
            if (r["consumed_index"] or 0) < LIMIT - 1:
                self.progress("detector", r["name"], r["consumed_index"])
            if r["evaluated_index"] is not None and r["name"] not in self.first:
                elapsed = time.monotonic() - self.detect
                self.first[r["name"]] = elapsed
                self.record(elapsed <= 60, (r["name"], "first evaluation", elapsed))
                emit("first_score", [r["name"], elapsed, dict(r)])
        return [dict(r) for r in rows], all((r["consumed_index"] or 0) >= LIMIT - 1 for r in rows)

    def tails(self):
        # The eight records after the comparison interval are in one further
        # historical window. Only the gap after that window can be skipped.
        rows = self.live.rows(
            """SELECT d.name,d.execution_state,d.failure_code,d.consumed_index,
            s.online_start_index,p.event_count,o.window_index,
            (o.data->>'first_index')::bigint AS first_index,o.data->>'start' AS start,
            o.data->>'end' AS stop,t.sequence,t.payload->>'reason' AS journal_reason
            FROM logs.detectors d JOIN logs.aggregates a ON a.id=d.aggregate_id
            JOIN logs.aggregate_schedules s ON s.id=a.schedule_id
            LEFT JOIN logs.working_window_points p ON p.schedule_id=s.id AND p.window_index=:last
            LEFT JOIN logs.detector_outcomes o ON o.detector_id=d.id AND o.working_point_id IS NULL
                AND o.reason='empty_history_tail'
            LEFT JOIN logs.detector_transitions t ON t.detector_id=d.id AND t.revision=o.revision
            WHERE d.id IN (:one,:two) ORDER BY d.name""",
            last=LIMIT,
            one=self.detectors["3A"],
            two=self.detectors["3B"],
        )
        check(len(rows) == 2, "one tail per detector")
        for r in rows:
            check(r["execution_state"] != "failed", ("tail failed", dict(r)))
            if r["window_index"] is None:
                self.progress("tail", r["name"], r["consumed_index"])
                continue
            check(
                r["event_count"] == 8
                and r["first_index"] == LIMIT + 1
                and r["window_index"] == r["online_start_index"] - 1
                and r["consumed_index"] >= r["window_index"]
                and r["journal_reason"] == "empty_history_tail",
                ("tail boundaries", dict(r)),
            )
        return [dict(r) for r in rows], all(r["window_index"] is not None for r in rows)

    def watch(self, stage, started, read, stop):
        emit_at = started
        samples = deque(maxlen=16)
        coverage = deque(maxlen=16)
        while not stop.is_set():
            rows, done = read()
            now = time.monotonic()
            if now >= emit_at or done:
                free = shutil.disk_usage(self.live.run).free
                check(free > RESERVE, "disk reserve")
                at = datetime.now(UTC)
                emit(stage, [at, now - started, free, rows])
                report_progress(self.mode, stage, samples, rows, free, at)
                if stage == "aggregating" and self.mode != "prefix-probe":
                    report_progress(self.mode, "coverage", coverage, rows, free, at)
                emit_at = now + 60
            if done:
                return now - started
            stop.wait(1 if stage == "aggregating" else 0.25)
        raise RuntimeError("Observation interrupted")

    def execute(self, stop):
        self.start()
        if self.mode == "moving":
            from pipeline_storage import transfer

            transfer(self, *self.archive)
        if self.mode == "joint-probe":
            while not stop.wait(10):
                emit("joint_probe", [time.monotonic() - self.began, self.histories()[0]])
            return
        self.aggregation = self.watch("aggregating", self.began, self.histories, stop)
        if self.mode == "prefix-probe":
            return
        self.record(
            self.aggregation <= (7200 if self.mode in ("database", "analysis") else 9360),
            ("aggregation", self.aggregation),
        )
        self.models()
        self.detection = self.watch("detecting", self.detect, self.outcomes, stop)
        self.record(self.detection <= 1800, ("detection", self.detection))
        emit("wall", [self.aggregation, self.detection, time.monotonic() - self.began, self.checks])
        self.watch("tail", time.monotonic(), self.tails, stop)
