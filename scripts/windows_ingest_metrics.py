"""Read-only measurements for one Windows file source in managed-development."""

from __future__ import annotations

import hashlib
import json
import subprocess
import time
from datetime import datetime
from itertools import pairwise
from math import isfinite
from pathlib import Path, PureWindowsPath
from typing import TYPE_CHECKING
from uuid import UUID

from ingest_baseline import _Api, _Input, _kafka_positions
from managed_ingest_performance import _CONTROL_COMPLETE
from sqlalchemy import text
from windows_ingest_telemetry import (
    audit_source,
    confirm,
    sample_source,
    telemetry_summary,
)

if TYPE_CHECKING:
    from app.db import Database

# The hot and released rows in the TASK-53 count and the physical Kafka
# outcomes must all use the same PostgreSQL statement snapshot.
_COUNTERS = text(f"""
    SELECT ({_CONTROL_COMPLETE.text}) AS complete,
           count(*) AS records,
           count(*) FILTER (WHERE duplicate_of_id IS NOT NULL) AS duplicates,
           count(*) FILTER (WHERE result_status <> 'complete') AS errors
    FROM logs.processed_kafka_records
    WHERE source_id = :source_id
""")

# The source is fresh and never deletes events. Inspect both copies when
# release is in progress, while counting a shared event ID only once.
_DELIVERIES = text("""
    SELECT d.delivery_id, d.origin_path, d.origin_offset, d.processed_record_id,
           p.id AS hot_id, p.raw, a.event_id AS archive_id
    FROM logs.agent_deliveries d
    JOIN app.managed_inputs i ON i.source_id = d.source_id AND i.agent_id = d.agent_id
    JOIN logs.processed_kafka_records r ON r.id = d.processed_record_id
         AND r.source_id = d.source_id AND r.duplicate_of_id IS NULL
    LEFT JOIN logs.parsed_logs p ON p.processed_record_id = r.id
         AND p.source_identity = d.source_id AND p.normalization_status = 'complete'
    LEFT JOIN logs.event_archive_events a ON a.processed_record_id = r.id
         AND a.source_identity = d.source_id
    WHERE d.source_id = :source_id AND d.result_status = 'complete'
      AND r.result_status = 'complete' AND r.kafka_topic = :topic
""")

_FRAMES = text("""
    SELECT p.relative_path, p.id, p.file_bytes, p.index_bytes, f.ordinal, f.file_offset,
           f.compressed_bytes, f.uncompressed_bytes, f.event_count, f.raw_sha256
    FROM logs.event_archive_parts p JOIN logs.event_archive_frames f ON f.part_id = p.id
    WHERE p.source_identity = :source_id AND p.retired_at IS NULL
""")

# Run inside the profile's API container where the archive is mounted read-only.
# Only frame references enter stdin. No raw records or credentials leave it.
_ARCHIVE_DIGEST = """
import hashlib, json, os, sys
from pathlib import Path
from uuid import UUID
from app.adapters.event_archive_files import ArchiveFileStore
from app.event_archive_types import FrameInfo

store = ArchiveFileStore(Path(os.environ["ARCHIVE_ROOT"]))
entries = []
for name, part, size, index_size, *values in json.load(sys.stdin):
    frame = FrameInfo(*values, None, None)
    for row in store.read_frame(name, UUID(part), frame, size, index_size):
        if row["source_identity"] != sys.argv[1] or row["normalization_status"] != "complete":
            raise RuntimeError("unexpected archived event")
        entries.append(UUID(row["id"]).bytes + UUID(row["processed_record_id"]).bytes
                       + hashlib.sha256(row["raw"].encode("utf-8")).digest())
print(hashlib.sha256(b"".join(sorted(entries))).hexdigest())
"""


BOUNDARIES = (30, 70, 110, 150)
MIN_RATE = 200


def rates(points: list[dict]) -> list[float]:
    if len(points) != len(BOUNDARIES):
        raise ValueError("Four monotonic boundaries are required")
    result = []
    for a, b in pairwise(points):
        elapsed = b["ecs_at"] - a["ecs_at"]
        if not isfinite(elapsed) or elapsed <= 0 or b["complete"] < a["complete"]:
            raise ValueError("Non-monotonic measurement")
        result.append((b["complete"] - a["complete"]) / elapsed)
    return result


def speed_result(boundaries: list[dict], start: float) -> dict:
    """Bound each elapsed time by the earliest first and latest second snapshot."""
    if len(boundaries) != len(BOUNDARIES):
        return {"passed": False, "reason": "missing_boundary"}
    for row, target in zip(boundaries, BOUNDARIES, strict=True):
        if not {"ecs_before", "ecs_after", "ecs_at", "complete"} <= row.keys():
            return {"passed": False, "reason": "incomplete_boundary", "target": target}
        before, after = row["ecs_before"], row["ecs_after"]
        if (not isfinite(start) or not start + target <= before <= row["ecs_at"]
                <= after <= start + target + 0.5):
            return {"passed": False, "reason": "uncertain_time", "target": target}
        if (type(row["complete"]) is not int or row["complete"] < 0 or row.get("errors")
                or ("records" in row and row["records"] - row["duplicates"] != row["complete"])):
            return {"passed": False, "reason": "uncertain_coverage", "target": target}
    try:
        estimated = rates(boundaries)
    except ValueError:
        return {"passed": False, "reason": "counter_regression"}
    lower = [(b["complete"] - a["complete"]) / (b["ecs_after"] - a["ecs_before"])
             for a, b in pairwise(boundaries)]
    passed = min(lower) >= MIN_RATE
    return {"passed": passed, "rates": estimated, "lower_rates": lower,
            "reason": None if passed else "speed_not_confirmed"}


def telemetry_windows(samples: list[dict], started: datetime) -> dict:
    """First confirmed observation at or after each target, with a 10 s limit."""
    points = []
    previous = started
    for target in BOUNDARIES:
        for sample in samples:
            if (sample["input_state"] != "active" or sample["processing"] != "known"
                    or sample["pending"] != "known" or not sample["observed_at"]
                    or not sample["measured_at"] or sample["complete"] is None):
                continue
            observed = datetime.fromisoformat(sample["observed_at"])
            measured = datetime.fromisoformat(sample["measured_at"])
            seconds = (observed - started).total_seconds()
            if (seconds >= target and measured > previous and observed <= measured
                    and (measured - started).total_seconds() <= target + 10):
                if sample["expected_complete"] is None:
                    return {"missing_coverage": target}
                if (sample["complete"] != sample["expected_complete"]
                        or (points and (seconds <= points[-1]["ecs_at"]
                                        or sample["complete"] < points[-1]["complete"]))):
                    return {"inconsistent_boundary": target}
                points.append({"ecs_at": seconds, "complete": sample["complete"]})
                previous = measured
                break
        else:
            return {"missing_coverage": target}
    audit = telemetry_summary(samples)
    if audit["mismatches"] or audit["regressions"]:
        return {"invalid_telemetry": True, "mismatches": audit["mismatches"],
                "regressions": audit["regressions"]}
    return {"points": points, "rates": rates(points)}


def _check_rows(path: Path, deliveries: dict[int, str], rows, *,
                prefix_bytes: int | None = None) -> tuple[dict, str]:
    """Compare by start byte, preserving equal texts at different offsets."""
    expected = {}
    offset = 0
    if prefix_bytes is not None and (
            type(prefix_bytes) is not int or not 0 < prefix_bytes <= path.stat().st_size):
        raise RuntimeError("Invalid byte cursor")
    with path.open("rb") as stream:
        while prefix_bytes is None or offset < prefix_bytes:
            line = stream.readline(-1 if prefix_bytes is None else prefix_bytes - offset)
            if not line and prefix_bytes is None:
                break
            if not line.endswith(b"\n"):
                raise RuntimeError("Truncated input or cursor inside a line")
            expected[offset] = line[:-1].removesuffix(b"\r")
            offset += len(line)
    if not expected or expected.keys() != deliveries.keys():
        raise RuntimeError("Forward offsets do not match line boundaries")
    distinct = len(set(expected.values()))
    events = set()
    ids = set()
    archive = []
    hot = 0
    for row in rows:
        offset = row.origin_offset
        if (offset not in expected or not row.origin_path
                or PureWindowsPath(row.origin_path) != PureWindowsPath(path)
                or str(row.delivery_id) != str(deliveries[offset]) or row.delivery_id in ids):
            raise RuntimeError("Invalid or repeated file position or delivery ID")
        ids.add(row.delivery_id)
        raw = expected.pop(offset)
        event_id = row.hot_id or row.archive_id
        if event_id is None or event_id in events:
            raise RuntimeError("Missing or repeated ECS event")
        events.add(event_id)
        if row.hot_id:
            if row.raw.encode("utf-8") != raw:
                raise RuntimeError(f"Hot raw record mismatch at byte {offset}")
            hot += 1
        if row.archive_id:
            if row.archive_id != event_id:
                raise RuntimeError("Archive and hot copy disagree on ECS ID")
            archive.append(event_id.bytes + row.processed_record_id.bytes
                           + hashlib.sha256(raw).digest())
    if expected:
        raise RuntimeError(f"Missing durable deliveries: {len(expected)}")
    return ({"unique_events": len(events), "unique_deliveries": len(ids),
             "distinct_texts": distinct, "hot": hot, "archived": len(archive),
             "released": len(events) - hot},
            hashlib.sha256(b"".join(sorted(archive))).hexdigest())


def require_test_profile(database, env: dict[str, str], compose: list[str]) -> None:
    project = env["COMPOSE_PROJECT_NAME"]
    if (database.engine.url.database != "diploma_test"
            or database.engine.url.host != "127.0.0.1"
            or not project.startswith("diploma_t21_")
            or compose[compose.index("-p") + 1] != project):
        raise RuntimeError("Windows measurement requires the isolated test profile")


class WindowsIngestMetrics:
    """Use only the disposable database, API and broker verified by the profile."""

    def __init__(self, database: Database, source_id: UUID, topic: str,
                 env: dict[str, str], api: _Api, compose: list[str]):
        require_test_profile(database, env, compose)
        self.database = database
        self.source_id = source_id
        self.env = env
        self.api = api
        self.compose = compose
        self.item = _Input("windows", 0, True, topic, str(source_id), "", "", "",
                           Path(), Path(), Path())

    def counters(self) -> dict:
        with self.database.engine.connect() as connection:
            connection.exec_driver_sql("SET TRANSACTION READ ONLY")
            start = time.perf_counter()
            counts = connection.execute(_COUNTERS, {"source_id": self.source_id}).mappings().one()
            end = time.perf_counter()
        return {**counts, "ecs_at": (start + end) / 2, "ecs_query_seconds": end - start,
                "ecs_before": start, "ecs_after": end,
                "telemetry": self.telemetry()}

    def kafka(self) -> dict:
        start = time.perf_counter()
        result = _kafka_positions([self.item], self.env)[self.item.name]
        end = time.perf_counter()
        parts = result["partitions"]
        if not parts or any(part["low"] or (part["committed_next"] or 0) > part["high"]
                            for part in parts):
            raise RuntimeError("Missing or inconsistent test topic offsets")
        high = sum(part["high"] for part in parts)
        committed = sum(part["committed_next"] or 0 for part in parts)
        return {"high": high, "committed": committed, "lag": high - committed,
                "kafka_at": (start + end) / 2, "kafka_query_seconds": end - start,
                "partitions": parts}

    def telemetry(self, *, timeout: float = 20, deadline_at=None) -> dict:
        return sample_source(self, timeout, deadline_at=deadline_at)

    def audit_source(self, current: dict, start: float, end: float, *, deadline_at=None) -> dict:
        return audit_source(self, current, start, end, deadline_at=deadline_at)

    def confirm_telemetry(self, samples: list[dict], *, expected: int, start: float,
                          read_end: float | None = None, initial: int = 0,
                          read_before: float | None = None, began: float | None = None) -> dict:
        return confirm(self, samples, expected, start, read_end, initial, read_before, began=began)

    def verify(self, path: Path, deliveries: dict[int, str], *,
               prefix_bytes: int | None = None) -> dict:
        kafka = self.kafka()
        params = {"source_id": self.source_id, "topic": self.item.topic}
        with self.database.engine.connect() as connection:
            connection.execution_options(isolation_level="REPEATABLE READ")
            counts = connection.execute(_COUNTERS, params).one()
            if (kafka["lag"] or kafka["high"] != counts.records or counts.errors
                    or counts.records - counts.duplicates != counts.complete
                    or counts.complete != len(deliveries)):
                raise RuntimeError("Incomplete drain or inconsistent Kafka and ECS totals")
            frames = [tuple(row) for row in connection.execute(_FRAMES, params)]
            rows = connection.execution_options(yield_per=1000).execute(_DELIVERIES, params)
            checked, digest = _check_rows(path, deliveries, rows, prefix_bytes=prefix_bytes)
        if frames or checked["archived"]:
            result = subprocess.run(
                [*self.compose, "exec", "-T", "api", "python", "-B", "-c",
                 _ARCHIVE_DIGEST, str(self.source_id)],
                env=self.env, input=json.dumps(frames, default=str).encode("utf-8"),
                capture_output=True, timeout=180, check=False,
            )
            if result.returncode or result.stdout.strip() != digest.encode("ascii"):
                raise RuntimeError("Failed to verify archived raw records and event IDs")
        return {**checked, "complete": counts.complete, "duplicates": counts.duplicates,
                "errors": counts.errors, "kafka_lag": kafka["lag"]}
