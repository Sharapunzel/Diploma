"""Passive count on a resumed Windows file, restricted to the disposable profile."""

from __future__ import annotations

import os
import time
from itertools import pairwise
from math import isfinite
from pathlib import Path

from sqlalchemy import text
from windows_ingest_metrics import (
    BOUNDARIES,
    MIN_RATE,
    WindowsIngestMetrics,
    rates,
    require_test_profile,
)

# UNION collapses only the same ECS identity with the same durable origin.
# A second ECS for one delivery or a missing delivery invalidates coverage.
_EVENTS = """
    WITH copies AS (
        SELECT id AS event_id, processed_record_id FROM logs.parsed_logs
        WHERE source_identity = :source_id AND normalization_status = 'complete'
        UNION
        SELECT a.event_id, a.processed_record_id
        FROM logs.event_archive_events a
        JOIN logs.event_archive_parts p ON p.id = a.part_id
        WHERE a.source_identity = :source_id AND p.source_identity = :source_id
          AND p.retired_at IS NULL
    ), visible AS (
        SELECT c.event_id, d.delivery_id, d.origin_offset
        FROM copies c
        JOIN logs.processed_kafka_records r ON r.id = c.processed_record_id
        LEFT JOIN logs.agent_deliveries d ON d.processed_record_id = r.id
            AND d.source_id = :source_id AND d.result_status = 'complete'
        WHERE r.source_id = :source_id AND r.result_status = 'complete'
          AND r.duplicate_of_id IS NULL
          AND NOT EXISTS (SELECT 1 FROM logs.event_archive_tombstones t
                          WHERE t.event_id = c.event_id)
    )
"""

_COUNT = text(_EVENTS + """
    SELECT count(*) AS complete, count(DISTINCT event_id) AS identities,
           count(DISTINCT delivery_id) AS deliveries,
           count(DISTINCT origin_offset) AS offsets,
           count(*) FILTER (WHERE origin_offset < :cursor) AS history,
           (SELECT count(*) FROM logs.processed_kafka_records
            WHERE source_id = :source_id AND duplicate_of_id IS NULL) AS outcomes
    FROM visible
""")


def _snapshot(metrics: WindowsIngestMetrics, cursor: int) -> dict:
    # Each call obtains a new transaction. No long snapshot can hide later commits.
    with metrics.database.engine.connect() as connection:
        connection.exec_driver_sql("SET TRANSACTION READ ONLY")
        before = time.perf_counter()
        row = connection.execute(_COUNT, {"source_id": metrics.source_id,
                                          "cursor": cursor}).mappings().one()
        after = time.perf_counter()
    return {**row, "before": before, "after": after}


def _covered(point: dict, initial: int) -> bool:
    return (point["history"] == initial > 0
            and initial <= point["complete"] == point["identities"] == point["deliveries"]
            == point["offsets"] == point["outcomes"])


def _intervals(points: list[dict], start: float, bound: float, initial: int) -> dict:
    if [p["target"] for p in points] != list(BOUNDARIES):
        return {"passed": False, "reason": "missing_or_reordered_boundary"}
    for point in points:
        # Both endpoints of the SQL interval must be within 0.5 s of the
        # planned instant for every possible creation time in [start, bound].
        before, after = point["before"], point["after"]
        target = point["target"]
        if (not all(map(isfinite, (start, bound, before, after)))
                or not start <= bound <= start + 0.5
                or not start + target <= before <= after <= start + target + 0.5
                or before - bound < target - 0.5):
            return {"passed": False, "reason": "uncertain_time", "target": target}
        if not _covered(point, initial):
            return {"passed": False, "reason": "uncertain_coverage", "target": target}
    if any(b["complete"] < a["complete"] for a, b in pairwise(points)):
        return {"passed": False, "reason": "counter_regression"}
    midpoints = [{"ecs_at": (p["before"] + p["after"]) / 2,
                  "complete": p["complete"] - initial} for p in points]
    # Common uncertainty in the start cancels in each difference. The
    # slowest possible rate uses the earliest first and latest second read.
    lower = [(b["complete"] - a["complete"]) / (b["after"] - a["before"])
             for a, b in pairwise(points)]
    return {"passed": min(lower) >= MIN_RATE, "rates": rates(midpoints), "lower_rates": lower,
            "reason": None if min(lower) >= MIN_RATE else "speed_not_confirmed"}


def _identity(path: Path):
    info = path.stat()
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns


class PassiveObserver:
    """Prepare while paused, bind once to the resumed child, then sample four times."""

    def __init__(self, metrics: WindowsIngestMetrics, path: Path,
                 deliveries: dict[int, str], cursor_offset: int):
        require_test_profile(metrics.database, metrics.env, metrics.compose)
        self.identity = _identity(path)
        if not deliveries or not 0 < cursor_offset < path.stat().st_size:
            raise RuntimeError("Expected a complete nonempty file prefix at the paused cursor")
        with path.open("rb") as stream:
            stream.seek(cursor_offset - 1)
            if stream.read(1) != b"\n":
                raise RuntimeError("Expected a nonempty prefix ending at a line boundary")
        # Stand-only independent content and position check, including archive files.
        metrics.verify(path, deliveries, prefix_bytes=cursor_offset)
        with metrics.database.engine.connect() as connection:
            connection.exec_driver_sql("SET TRANSACTION READ ONLY")
            self.input_id = connection.execute(text(
                "SELECT id FROM app.managed_inputs WHERE source_id = :source_id AND state = 'paused'"
            ), {"source_id": metrics.source_id}).scalar_one()
        self.baseline = _snapshot(metrics, cursor_offset)
        if self.baseline["complete"] != len(deliveries) or not _covered(self.baseline, len(deliveries)):
            raise RuntimeError("Paused history does not match the test deliveries")
        self.metrics = metrics
        self.history = dict(deliveries)
        self.cursor = cursor_offset
        self.path = path
        self.process = None
        self.points = []

    def bind(self, fluent, witness: dict) -> dict:
        start, bound = witness["start_before"], witness["start_after"]
        if (self.process is not None or not self.baseline["after"] <= start <= bound <= start + 0.5
                or witness["observer_pid"] in (os.getpid(), fluent.pid)
                or witness["parent_pid"] != fluent.ppid()
                or witness["input"] != self.input_id or witness["pid"] != fluent.pid
                or fluent.create_time() != witness["created_utc_seconds"]
                or not start - 0.020 <= witness["created_monotonic"] <= bound + 0.020
                or not fluent.is_running() or self.identity != _identity(self.path)):
            raise RuntimeError("Cannot establish creation of this resumed Tail input")
        self.start, self.bound, self.process = start, bound, fluent
        return {"source": self.metrics.source_id, "cursor": self.cursor,
                "baseline": self.baseline, **witness}

    def snapshot(self, target: int) -> dict:
        if (self.process is None or not self.process.is_running()
                or self.identity != _identity(self.path)):
            raise RuntimeError("The resumed Tail instance is not running")
        point = _snapshot(self.metrics, self.cursor)
        point.update(target=target, added=point["complete"] - len(self.history),
                     earliest=point["before"] - self.bound, latest=point["after"] - self.start)
        self.points.append(point)
        return point

    def result(self, controls: dict, telemetry: dict,
               deliveries: dict[int, str], repeated: int) -> dict:
        """Call only after drain and full verification of the resumed test file."""
        api = (telemetry.get("audit_passed", False) and len(telemetry.get("rates", [])) == 3
               and len(telemetry.get("points", [])) == 4)
        report = {"method": "passive_sql", "api_confirmed": api, "controls": controls,
                  "method_confirmed": False, "telemetry_consistent": telemetry.get("audit_passed"),
                  "passed": False}
        if not controls.get("passed") or self.process is None:
            return {**report, "reason": "missing_controls_or_start"}
        old = {offset: value for offset, value in deliveries.items() if offset < self.cursor}
        if (old != self.history or repeated or self.cursor not in deliveries
                or self.identity != _identity(self.path)
                or len(set(deliveries.values())) != len(deliveries)
                or any(p["complete"] >= len(deliveries) for p in self.points)):
            return {**report, "reason": "history_or_continuation_mismatch"}
        intervals = _intervals(self.points, self.start, self.bound, len(self.history))
        return {**report, **intervals, "method_confirmed": "lower_rates" in intervals}


def check_controls(metrics: WindowsIngestMetrics, run: Path) -> dict:
    """Keep control writes out of the live observation path and the BGL source."""
    from windows_ingest_controls import check_archive

    return check_archive(metrics, run, _EVENTS, _COUNT)
