"""Reconcile Windows profile API observations with the consumer's durable prefix."""

from __future__ import annotations

import time
from collections import Counter
from contextlib import contextmanager
from datetime import datetime
from itertools import pairwise
from math import ceil
from urllib.error import URLError

from app.services.implementations.ingest_telemetry import (
    CHECKPOINT_STALE_AFTER_SECONDS,
    MAX_SOURCE_OFFSETS_PER_PASS,
)
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

# Read the *reported* immutable Kafka checkpoint, not a possibly newer
# materialized API state. Count physical records to check for missing offsets
# as well as unique processing outcomes to verify retries do not contribute.
_COVERAGE = text("""
    SELECT k.topic_identity, k.partitions, totals.*
    FROM app.sources s
    JOIN logs.source_kafka_checkpoints k
      ON k.source_identity = s.id AND k.topic_identity = s.kafka_topic_identity
    CROSS JOIN LATERAL (
        SELECT count(*) AS records,
            count(*) FILTER (WHERE r.duplicate_of_id IS NULL AND r.result_status = 'complete')
                AS expected_complete,
            count(*) FILTER (WHERE r.duplicate_of_id IS NULL AND r.result_status = 'partial')
                AS expected_partial,
            count(*) FILTER (WHERE r.duplicate_of_id IS NULL AND r.result_status = 'failed')
                AS expected_failed
        FROM jsonb_each(k.partitions) AS part(partition_key, bounds)
        JOIN logs.processed_kafka_records r ON r.kafka_partition = CAST(part.partition_key AS integer)
          AND r.kafka_offset < (part.bounds ->> 'committed')::bigint
        WHERE r.source_id = s.id AND r.connection_identity = s.connection_id
          AND r.kafka_topic_identity = k.topic_identity
    ) totals
    WHERE s.id = :source_id AND k.observed_at = :observed_at
""")


def remaining(deadline_at: float) -> float:
    seconds = deadline_at - time.perf_counter()
    if seconds <= 0:
        raise TimeoutError("Telemetry verification deadline reached")
    return seconds


@contextmanager
def read_connection(metrics, deadline_at=None):
    if deadline_at is not None:
        remaining(deadline_at)
    with metrics.database.engine.connect() as connection:
        if deadline_at is not None:
            remaining(deadline_at)
        connection.exec_driver_sql("SET TRANSACTION READ ONLY")
        if deadline_at is not None:
            milliseconds = max(1, int(1000 * remaining(deadline_at)))
            connection.exec_driver_sql(f"SET LOCAL statement_timeout = {milliseconds}")
            remaining(deadline_at)
        try:
            yield connection
        except DBAPIError as exc:
            if deadline_at is not None and getattr(exc.orig, "sqlstate", None) == "57014":
                raise TimeoutError("Telemetry query timed out") from exc
            raise


def get_card(api, path, timeout, deadline_at=None):
    if deadline_at is not None:
        timeout = min(timeout, remaining(deadline_at))
    try:
        return api.request("GET", path, timeout=timeout)
    except URLError as exc:
        if isinstance(exc.reason, TimeoutError):
            raise TimeoutError("Telemetry GET timed out") from exc
        raise


def sample_source(metrics, timeout: float, *, deadline_at=None) -> dict:
    start = time.perf_counter()
    current = get_card(metrics.api, f"/ingest-telemetry/sources/{metrics.source_id}", timeout, deadline_at)
    return audit_source(metrics, current, start, time.perf_counter(), deadline_at=deadline_at)


def storage_counts(evidence: dict) -> dict:
    """Keep the five counts together with the time and status of that exact snapshot."""
    state = evidence.get("state")
    value = evidence.get("value")
    counts = value if state == "known" and isinstance(value, dict) else {}
    return {"storage": state, "storage_reason": evidence.get("reason"),
            "storage_observed_at": evidence.get("observed_at"),
            "available": counts.get("unique_available_events"),
            "hot_copies": counts.get("hot_copies"), "archived_copies": counts.get("archived_copies"),
            "released_hot_copies": counts.get("released_hot_copies"),
            "unarchived_events": counts.get("unarchived_events")}


def storage_mismatch(row: dict, *, expected: int | None = None,
                     max_available: int | None = None) -> bool:
    """Check a Windows profile with no deletions. Missing evidence is counted separately."""
    if row.get("storage") != "known":
        return False
    counts = (row.get("available"), row.get("hot_copies"), row.get("archived_copies"),
              row.get("released_hot_copies"), row.get("unarchived_events"))
    if any(type(n) is not int or n < 0 for n in counts):
        return True
    available, hot, archived, released, unarchived = counts
    # Each event is hot until release. Archived copies can overlap with hot
    # copies, and in this fixture all released copies must still be archived.
    if (hot + released != available or archived + unarchived != available
            or released > archived or (expected is not None and available != expected)
            or (max_available is not None and available > max_available)):
        return True
    # Only use the prefix belonging to this snapshot. Records committed to
    # PostgreSQL but not yet acknowledged to Kafka can already be in storage.
    checkpoint = row.get("observed_at")
    stored = row.get("storage_observed_at")
    if stored and checkpoint and datetime.fromisoformat(stored) < datetime.fromisoformat(checkpoint):
        return False
    minimum = row.get("storage_floor")
    if minimum is None and row.get("expected_partial") is not None and comparable(row):
        minimum = row["expected_complete"] + row["expected_partial"]
    return minimum is not None and available < minimum


def audit_source(metrics, current: dict, start: float, end: float, *, deadline_at=None) -> dict:
    """Reconcile the exact response, including a source nested in the agent card."""
    if current["source_id"] != str(metrics.source_id):
        raise RuntimeError("Unexpected telemetry source")
    pending = current["pending"]
    processing = current["processing"]
    observed = pending["observed_at"]
    history = current.get("history") or {}
    row = {"api_at": (start + end) / 2, "api_after": end,
           "history": history.get("code"), "history_reason": history.get("reason"),
           "input_state": current["input_state"], "measured_at": current["measured_at"],
           "observed_at": observed, "processing": processing["state"],
           "pending": pending["state"], "pending_count": pending["value"],
           "pending_reason": pending.get("reason"), "processing_reason": processing.get("reason"),
           **storage_counts(current["storage"]),
           "expected_complete": None}
    totals = (processing["value"] or {}).get("totals")
    for key in ("complete", "partial", "failed"):
        row[key] = totals.get(key) if isinstance(totals, dict) else None
    if not observed or pending["state"] != "known" or current["input_state"] != "active":
        return row
    with read_connection(metrics, deadline_at) as connection:
        proof = connection.execute(_COVERAGE, {
            "source_id": metrics.source_id, "observed_at": datetime.fromisoformat(observed),
        }).mappings().one_or_none()
    if proof is None:
        return row
    parts = proof["partitions"]
    positions = {key: part["committed"] for key, part in parts.items()}
    row.update(topic_identity=proof["topic_identity"], positions=positions,
               expected_pending=sum(p["high"] - p["committed"] for p in parts.values()))
    if (not positions or any(part["low"] != 0 for part in parts.values())
            or sum(positions.values()) != proof["records"]):
        return row
    row["storage_floor"] = proof["expected_complete"] + proof["expected_partial"]
    if processing["state"] == "known":
        for key in ("complete", "partial", "failed"):
            expected = proof["expected_" + key]
            row["expected_" + key] = expected
            # The collector stores a sparse histogram. An absent key can mean
            # zero only for an independently covered prefix with no such outcome.
            if expected == 0 and isinstance(totals, dict) and key not in totals:
                row[key] = 0
    return row


def comparable(row: dict) -> bool:
    return (row["input_state"] == "active" and row["pending"] == "known"
            and row["processing"] == "known" and bool(row["measured_at"])
            and bool(row["observed_at"]) and row["expected_complete"] is not None)


def _fresh(row: dict) -> bool:
    if not comparable(row):
        return False
    age = datetime.fromisoformat(row["measured_at"]) - datetime.fromisoformat(row["observed_at"])
    return 0 <= age.total_seconds() <= CHECKPOINT_STALE_AFTER_SECONDS


def _processing_mismatch(row: dict) -> bool:
    if "expected_pending" in row and row["expected_pending"] != row["pending_count"]:
        return True
    if not comparable(row):
        return False
    return any("expected_" + key in row and row[key] != row["expected_" + key]
               for key in ("complete", "partial", "failed"))


def _mismatch(row: dict, *, expected: int | None = None) -> bool:
    return storage_mismatch(row, expected=expected) or _processing_mismatch(row)


def telemetry_summary(samples: list[dict], *, max_available: int | None = None) -> dict:
    """Audit every comparable prefix, including observations between boundaries."""
    measurements, positions, ages = [], [], []
    compared = mismatches = regressions = 0
    storage_known = storage_mismatches = 0
    reasons = Counter()
    previous = {}
    for row in samples:
        bad_storage = False
        if row.get("storage") == "known":
            storage_known += 1
            bad_storage = storage_mismatch(row, max_available=max_available)
            storage_mismatches += bad_storage
        else:
            reasons[row.get("storage_reason") or row.get("storage") or "missing"] += 1
        # A storage contradiction must not disappear behind missing processing
        # coverage. Count a row with two contradictory fields only once.
        mismatches += bad_storage or _processing_mismatch(row)
        if not row["measured_at"]:
            continue
        measured = datetime.fromisoformat(row["measured_at"])
        if not measurements or measurements[-1] != measured:
            measurements.append(measured)
        if (row["input_state"] != "active" or not row["observed_at"]
                or row["pending"] != "known"):
            continue
        observed = datetime.fromisoformat(row["observed_at"])
        if row["processing"] == "known" and (not positions or positions[-1] != observed):
            positions.append(observed)
        if comparable(row):
            compared += 1
            ages.append((measured - observed).total_seconds())
        # A catching-up collector may still have a valid broker checkpoint.
        # Check each partition, even if the total has increased.
        if not row.get("positions") and not comparable(row):
            continue
        generation = row.get("topic_identity")
        prior = previous.get(generation)
        offsets = row.get("positions") or {}
        last_offsets = {}
        if prior:
            last_measurement, last_seen, last_offsets, last_total = prior
            if measured < last_measurement:  # an older materialization, not a new claim
                continue
            if (observed < last_seen
                    or any(key in offsets and offsets[key] < value
                           for key, value in last_offsets.items())
                    or (comparable(row) and last_total is not None
                        and row["expected_complete"] < last_total)):
                regressions += 1
        previous[generation] = (measured, observed, last_offsets | offsets, row["expected_complete"])
    gaps = [(b - a).total_seconds() for a, b in pairwise(positions)]
    return {"polls": len(samples), "measurements": len(measurements),
            "known_positions": len(positions), "compared": compared,
            "storage_known": storage_known, "storage_unconfirmed": len(samples) - storage_known,
            "storage_mismatches": storage_mismatches, "storage_reasons": dict(reasons),
            "mismatches": mismatches, "regressions": regressions,
            "max_position_gap_s": max(gaps, default=None),
            "max_position_age_s": max(ages, default=None)}


def progress(samples: list[dict], start: float, read_end: float, initial: int,
             read_before: float | None = None, *, max_available: int | None = None) -> dict:
    """Time visible increases in verified unique results, not API refreshes."""
    # A GET between the last non-EOF and first EOF polls may have finished
    # after reading ended. Keep the upper bound for computing gaps only.
    cutoff = read_end if read_before is None else read_before
    if not start <= cutoff <= read_end:
        raise ValueError("Invalid EOF observation interval")
    times = [start]
    storage_times = [start]
    known = unconfirmed = invalid = 0
    latest = initial
    last = None
    for row in samples:
        seen = row.get("api_after", row.get("api_at"))
        if seen is None or not start <= seen <= cutoff:
            continue
        if row.get("storage") == "known":
            known += 1
            if storage_mismatch(row, max_available=max_available):
                invalid += 1
            else:
                storage_times.append(seen)
        else:
            unconfirmed += 1
        if _fresh(row) and not _processing_mismatch(row) and row["complete"] > latest:
            latest = row["complete"]
            times.append(seen)
            last = row
    times.append(read_end)
    storage_times.append(read_end)
    return {"read_seconds": read_end - start, "read_before_seconds": cutoff - start,
            "storage_known": known, "storage_unconfirmed": unconfirmed, "storage_mismatches": invalid,
            "max_storage_gap_s": max(b - a for a, b in pairwise(storage_times)),
            "advances": len(times) - 2,
            "first_gap_s": times[1] - start, "last_gap_s": read_end - times[-2],
            "max_progress_gap_s": max(b - a for a, b in pairwise(times)),
            "last_before_eof": last}


def confirmation_budget(physical_offsets: int) -> int:
    # Three 5 s checkpoint periods, plus 2 s between collections, up to 2 s
    # idle sleep and 1 s polling margin per 30k *physical* offsets.
    return 15 + 5 * ceil(physical_offsets / MAX_SOURCE_OFFSETS_PER_PASS)


def confirm(metrics, samples: list[dict], expected: int, start: float,
            read_end: float | None, initial: int, read_before: float | None = None,
            *, began: float | None = None) -> dict:
    """Wait after timing stops. Only a new checkpoint at the final offsets counts."""
    if began is None:
        began = time.perf_counter()
    kafka = metrics.kafka()
    target = {str(p["partition"]): p["high"] for p in kafka["partitions"]}
    if kafka["lag"] or kafka["high"] < expected:
        return {"passed": False, "reason": "not_drained"}
    budget = confirmation_budget(kafka["high"])
    deadline = began + budget
    final = None
    last = None
    try:
        # Use the checkpoint database's own clock, independent of host clock skew.
        with read_connection(metrics, deadline) as connection:
            drained_at = connection.scalar(text("SELECT clock_timestamp()"))
        while time.perf_counter() < deadline:
            last = metrics.telemetry(timeout=min(remaining(deadline), 5), deadline_at=deadline)
            samples.append(last)
            if (_fresh(last) and last.get("positions") == target
                    and datetime.fromisoformat(last["observed_at"]) >= drained_at
                    and last["storage"] == "known" and last.get("storage_observed_at")
                    and datetime.fromisoformat(last["storage_observed_at"]) >= drained_at
                    and time.perf_counter() <= deadline):
                final = last
                break
            time.sleep(max(0, min(1, deadline - time.perf_counter())))
    except TimeoutError:
        pass
    elapsed = time.perf_counter() - began
    summary = telemetry_summary(samples, max_available=expected)
    reading = (progress(samples, start, read_end, initial, read_before, max_available=expected)
               if read_end is not None else None)
    verified = bool(final and final["pending_count"] == 0 and final["complete"] == expected
                    and final["partial"] == final["failed"] == 0
                    and not _mismatch(final, expected=expected))
    consistent = not summary["mismatches"] and not summary["regressions"]
    advancing = bool(reading["advances"]) if reading is not None else None
    covered = (reading["storage_known"] > reading["storage_mismatches"]
               if reading is not None else None)
    return {**summary, "without_coverage": len(samples) - summary["compared"],
            "progress": reading, "deadline_s": budget, "deadline_at": deadline, "wait_s": elapsed,
            "reason": "insufficient_coverage" if final is None and consistent else None,
            "physical": kafka["high"], "expected": expected, "last": last,
            "final_confirmed": verified, "consistent": consistent,
            "storage_during_reading": covered,
            "passed": verified and consistent and advancing is not False and covered is not False}
