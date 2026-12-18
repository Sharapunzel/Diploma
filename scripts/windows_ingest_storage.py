"""Cross-check the Windows fixture's materialized storage and both final API cards."""

import time
from collections import Counter
from datetime import datetime
from itertools import pairwise

from sqlalchemy import text
from windows_ingest_telemetry import (
    comparable,
    read_connection,
    remaining,
    storage_counts,
    storage_mismatch,
    telemetry_summary,
)

# One statement snapshot. This short-lived source has only a few buckets.
_SAVED = text("""
    SELECT 'current' AS kind, s.current->>'measured_at' AS stamp, s.current->'storage' AS storage,
           s.current->'processing'->'value'->'totals' AS totals
    FROM app.source_telemetry_state s WHERE s.source_id = :source_id
    UNION ALL
    SELECT 'minute', m.values->>'measured_at', m.values->'storage',
           m.values->'processing'->'value'->'totals'
    FROM app.source_telemetry_minute m WHERE m.source_id = :source_id
    UNION ALL
    SELECT 'hour', h.values->>'measured_at', h.values->'storage_end', NULL
    FROM app.source_telemetry_hour h WHERE h.source_id = :source_id
""")

# Only after timing stops. The fixture never deletes events. A release therefore
# leaves exactly one archive-only ID, and overlap contributes just one unique ID.
_PHYSICAL = text("""
    WITH hot AS (
        SELECT id FROM logs.parsed_logs WHERE source_identity = :source_id
    ), archive AS (
        SELECT e.event_id FROM logs.event_archive_events e
        JOIN logs.event_archive_parts p ON p.id = e.part_id AND p.retired_at IS NULL
        WHERE e.source_identity = :source_id
    )
    SELECT statement_timestamp() AS started_at, clock_timestamp() AS checked_at,
           count(*) AS available, count(hot.id) AS hot_copies,
           count(archive.event_id) AS archived_copies,
           count(*) FILTER (WHERE hot.id IS NULL) AS released_hot_copies,
           count(*) FILTER (WHERE archive.event_id IS NULL) AS unarchived_events
    FROM hot FULL JOIN archive ON hot.id = archive.event_id
""")
_FIELDS = ("available", "hot_copies", "archived_copies", "released_hot_copies", "unarchived_events")


def _read(metrics, statement, deadline_at):
    with read_connection(metrics, deadline_at) as connection:
        return connection.execute(statement, {"source_id": metrics.source_id}).mappings().all()


def physical(metrics, *, deadline_at=None):
    return dict(_read(metrics, _PHYSICAL, deadline_at)[0])


def materialized(metrics, *, deadline_at=None):
    saved = _read(metrics, _SAVED, deadline_at)
    floors = {row["stamp"]: totals.get("complete", 0) + totals.get("partial", 0)
              for row in saved if (totals := row["totals"]) is not None}
    result = []
    for row in saved:
        counts = storage_counts(row["storage"] or {})
        stamp = row["stamp"] or counts["storage_observed_at"]
        if stamp:
            counts["storage_floor"] = floors.get(row["stamp"])
            result.append((row["kind"], datetime.fromisoformat(stamp), counts))
    return result


def _counts(row):
    return {key: row.get(key) for key in _FIELDS}


def finish_storage(metrics, saved, samples, audit, before, read_cards, *, require_history=False):
    """Wait for both cards inside one stable interval within the original time limit."""
    budget = audit["deadline_s"]
    deadline = audit.get("deadline_at")
    if deadline is None:
        deadline = time.perf_counter() + budget - audit["wait_s"]
    expected = audit["expected"]
    attempts = 0
    intervals = []
    cards = {}
    result = None
    while audit["passed"] and time.perf_counter() < deadline:
        try:
            attempts += 1
            start = len(samples)
            read_cards(deadline_at=deadline)
            agent, source = samples[start:]
            cards = {"agent": agent, "source": source}
            remaining(deadline)
            saved.append(materialized(metrics, deadline_at=deadline))
            remaining(deadline)
            after = physical(metrics, deadline_at=deadline)
            remaining(deadline)
        except TimeoutError:
            result = None
            break
        result = check_storage(saved, samples, cards, before, after, expected,
                               intervals=intervals, require_history=require_history)
        audit.update(telemetry_summary(samples, max_available=expected))
        if result["passed"] or result["mismatches"] or audit["mismatches"] or audit["regressions"]:
            break
        # Preserve evidence from earlier attempts, including a late arrival with
        # an earlier storage timestamp. Only a physical change resets the left edge.
        intervals.append((before, after))
        if not result["stable"]:
            before = after
        left = deadline - time.perf_counter()
        if left <= 0:
            break
        time.sleep(min(2, left))

    if result is None:
        # Even if the last read timed out, do not lose an already observed error.
        result = check_storage(saved, samples, cards, before, None, expected,
                               intervals=intervals, require_history=require_history)
        audit.update(telemetry_summary(samples, max_available=expected))
    audit["without_coverage"] = len(samples) - audit["compared"]
    audit["consistent"] = audit.get("consistent", True) and not (
        audit["mismatches"] or audit["regressions"] or result["mismatches"])
    now = time.perf_counter()
    audit["passed"] = audit["passed"] and audit["consistent"] and result["passed"] and now <= deadline
    reason = None
    if not audit["passed"]:
        reason = "insufficient_coverage" if audit["consistent"] else "mismatch"
    return {**result, "attempts": attempts, "passed": audit["passed"], "reason": reason,
            "first_confirmation_s": audit["wait_s"] if audit.get("final_confirmed", True) else None,
            "total_wait_s": budget + (now - deadline), "deadline_s": budget}


def _instant(row):
    stamp = row.get("storage_observed_at")
    return datetime.fromisoformat(stamp) if stamp and row["storage"] == "known" else None


def _covers(left, right, instant):
    # The physical snapshots occurred during their respective queries. Exclude
    # both uncertain query durations from the interval guaranteed by the pair.
    return (instant is not None and left["checked_at"] <= instant
            <= right.get("started_at", right["checked_at"]))


def _precedes(left, right):
    # No deliveries or deletions after drain. Copies and releases can only grow.
    return (left["available"] == right["available"]
            and left["archived_copies"] <= right["archived_copies"]
            and left["released_hot_copies"] <= right["released_hot_copies"]
            and left["hot_copies"] >= right["hot_copies"]
            and left["unarchived_events"] >= right["unarchived_events"])


def _consistent_order(measurements):
    # Responses can arrive late. Only the storage clock orders the observations.
    ordered = sorted(measurements, key=lambda point: point[0])
    for (start, left), (end, right) in pairwise(ordered):
        if start == end:
            if _counts(left) != _counts(right):
                return False
        elif not _precedes(left, right):
            return False
    return True


def check_storage(saved, samples, cards, before, after, expected, *, intervals=(), require_history=False):
    """Check all known values against the physical intervals covering their storage time."""
    bounds = list(intervals)
    if after is not None:
        bounds.append((before, after))
    timelines = [(a, b, []) for a, b in bounds]
    physical_checks = Counter()

    def contradicted(kind, row):
        instant = _instant(row)
        covering = [(a, b, points) for a, b, points in timelines if _covers(a, b, instant)]
        if not covering:
            return False
        physical_checks[kind] += 1
        if storage_mismatch(row, expected=expected):
            return True
        for a, b, points in covering:
            if not _precedes(a, row) or not _precedes(row, b):
                return True
            points.append((instant, row))
        return False

    rows = {}
    mismatches = sum(
        storage_mismatch({**left, "storage": "known"}, expected=expected)
        or storage_mismatch({**right, "storage": "known"}, expected=expected)
        or not _precedes(left, right)
        for left, right in bounds
    )
    for snapshot in saved:
        by_key = {(kind, stamp): row for kind, stamp, row in snapshot}
        for kind, stamp, row in snapshot:
            if kind == "current":
                mismatches += any(by_key.get((k, stamp)) != row for k in ("minute", "hour"))
            if (kind, stamp) in rows:
                mismatches += rows[kind, stamp] != row
            else:
                mismatches += contradicted(kind, row) or storage_mismatch(row, max_available=expected)
            rows[kind, stamp] = row
    known = Counter()
    unknown = Counter()
    matches = Counter()
    examples = {}
    measured = {}
    for (kind, stamp), row in rows.items():
        if row["storage"] != "known":
            unknown[kind] += 1
            continue
        known[kind] += 1
        if (instant := _instant(row)) is not None:
            measured[kind, instant] = row
        if kind == "current" and not storage_mismatch(row, max_available=expected):
            for case, present in (("overlap", row["archived_copies"] > row["released_hot_copies"]),
                                  ("release", row["released_hot_copies"] > 0)):
                if present and case not in examples:
                    examples[case] = {"measured_at": stamp.isoformat(), **_counts(row)}
    extra_cards = [card for card in cards.values() if card not in samples]
    for sample in [*samples, *extra_cards]:
        if (instant := _instant(sample)) is None:
            continue
        mismatches += contradicted("api", sample)
        for kind in ("current", "minute", "hour"):
            stored = measured.get((kind, instant))
            if stored is not None:
                matches[kind] += 1
                mismatches += _counts(stored) != _counts(sample)

    mismatches += any(not _consistent_order(points) for _, _, points in timelines)
    # After drain, archive copies and releases only increase. Equal physical
    # endpoints prove a constant set of counts throughout the bracket.
    stable = after is not None and _counts(before) == _counts(after)
    confirmed = {}
    for name, card in cards.items():
        history_ok = not require_history or (card.get("history") == "complete"
                                            and card.get("history_reason") is None
                                            and card.get("history_verified") is True)
        confirmed[name] = bool(stable and _covers(before, after, _instant(card)) and history_ok
                               and comparable(card) and card["pending_count"] == 0
                               and card["complete"] == expected and card["partial"] == card["failed"] == 0
                               and not storage_mismatch(card, expected=expected)
                               and _counts(card) == _counts(after))
    return {"known": dict(known), "unknown": dict(unknown), "aligned_api": dict(matches),
            "examples": examples, "physical": _counts(after or before), "stable": stable,
            "physical_checks": dict(physical_checks),
            "storage_observed_at": {name: card.get("storage_observed_at") for name, card in cards.items()},
            "history": {name: card.get("history") for name, card in cards.items()},
            "history_reason": {name: card.get("history_reason") for name, card in cards.items()},
            "history_verified": {name: card.get("history_verified") for name, card in cards.items()},
            "confirmed": confirmed, "mismatches": mismatches,
            "passed": not mismatches and len(matches) == 3 and confirmed == {"agent": True, "source": True}}
