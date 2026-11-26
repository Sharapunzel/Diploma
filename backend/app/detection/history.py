"""UTC-only bounded warmup planning."""

from datetime import datetime, timedelta

from ..aggregation.event_time import MAX_MODEL_CANDIDATES
from .contracts import DetectionError

WARMUP_WAITING_REASONS = frozenset({
    "warmup_history_pending", "warmup_canonical_coverage_missing", "warmup_membership_source_unavailable",
})


def evaluation_start_index(context, plan):
    detector, schedule = context["detector"], context["schedule"]
    cutoff = datetime.fromisoformat(plan["cutoff"])
    accepted = detector.get("start_requested_at") or context.get("now")
    mode = detector.get("evaluation_mode", "legacy")
    moment = cutoff
    if mode == "now":
        moment = detector.get("first_start_requested_at") or accepted
        if moment is None or moment < cutoff:
            raise DetectionError("evaluation_before_warmup")
    elif mode == "custom":
        moment = detector.get("evaluation_start_utc")
        if moment is None or moment < cutoff:
            raise DetectionError("evaluation_before_warmup")
        if accepted is None or moment > accepted:
            raise DetectionError("evaluation_in_future")
    elif mode not in {"legacy", "after_warmup"}:
        raise DetectionError("invalid_evaluation_mode")
    duration = timedelta(seconds=schedule["duration_seconds"])
    index = -((schedule["anchor_utc"] - moment) // duration)
    return max(index, schedule["online_start_index"]) if mode == "legacy" else index


def plan_windows(plan):
    first = datetime.fromisoformat(plan["first_start"])
    step = timedelta(seconds=plan["step"])
    starts = plan.get("window_starts")
    if starts is None:
        starts = (first + i * step for i in range(plan["count"]))
    else:
        starts = map(datetime.fromisoformat, starts)
    duration = timedelta(seconds=plan["duration"])
    for start in starts:
        yield start, start + duration


def coverage_seconds(windows):
    total, previous = 0, None
    for left, right in sorted(windows):
        total += max(0, (right - max(left, previous or left)).total_seconds())
        previous = max(previous or right, right)
    return total


def base_indices(windows, anchor, duration):
    unit = timedelta(seconds=duration)
    indices = set()
    for left, right in windows:
        first = (left - anchor) // unit
        last = (right - anchor - timedelta(microseconds=1)) // unit
        indices.update(range(first, last + 1))
    return sorted(indices)


def sparse_search_base(detector, schedule, last):
    """The oldest base that a future bounded search may need before it has a plan."""
    if last is None:
        return 0
    duration = schedule["duration_seconds"]
    anchor = schedule["anchor_utc"]
    unit = timedelta(seconds=duration)
    start, end = detector.get("history_start_utc"), detector.get("history_end_utc")
    if end is None and detector.get("evaluation_mode") == "now":
        end = detector.get("first_start_requested_at")
    if end is not None:
        last = min(last, (end - anchor) // unit - 1)
    lookback = timedelta(seconds=(MAX_MODEL_CANDIDATES - 1) * detector["step_seconds"])
    earliest = last - (lookback // unit) - bool(lookback % unit)
    return max(0, earliest, (start - anchor) // unit if start is not None else 0)


def quality_warnings(inputs):
    return [{"start_utc": item["start"], "end_utc": item["end"], "reasons": item["warning_reasons"]}
            for item in inputs if item.get("warning_reasons")]


def warmup_summary(attempt, detector):
    """Derive diagnostics solely from durable immutable inputs, never live events."""
    inputs = attempt["inputs"]
    eligible = [item for item in inputs if "ml_input" in item and not item.get("quality_reason")
                and (item["completeness"] == "complete" or item.get("warning_reasons"))]
    def coverage(items):
        return coverage_seconds((datetime.fromisoformat(item["start"]), datetime.fromisoformat(item["end"]))
                                for item in items)
    return {"planned_windows": attempt["plan"]["count"], "materialized_windows": len(inputs),
            "feature_valid_windows": sum("exact" in i and not i.get("quality_reason") for i in inputs),
            "eligible_windows": len(eligible), "ineligible_windows": len(inputs) - len(eligible),
            "materialized_coverage_seconds": coverage(inputs),
            "eligible_coverage_seconds": coverage(eligible),
            "warnings": quality_warnings(inputs), "zeroed_windows": sum(bool(i.get("zeroed_features")) for i in inputs),
            "readiness": detector["state"], "reason": detector["reason"]}
