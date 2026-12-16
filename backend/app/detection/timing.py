"""Shared inclusive deadlines for live queues and recovery ranges."""
from datetime import UTC, timedelta

from ..aggregation.event_time import close_deadline


def window_start(schedule, index):
    # PostgreSQL may return the same instant in the connection's local zone.
    # Adding a timedelta there would advance the wall clock across DST.
    return schedule["anchor_utc"].astimezone(UTC) + timedelta(seconds=index * schedule["duration_seconds"])


def next_detector_index(detector):
    consumed = detector["consumed_index"]
    if detector.get("kind") == "entity" and detector.get("consumed_entity_key") is not None:
        return consumed
    return consumed + 1 if consumed is not None else detector["evaluation_start_index"]


def historical_index(context, index):
    online = context["schedule"]["online_start_index"]
    return (context["aggregate"]["execution_mode"] == "current"
            and context["detector"]["evaluation_mode"] != "legacy"
            and online is not None and index < online)


def queue_timing(context, index, start, closure):
    """First deadline uses the saved closure. Later windows follow their own grid."""
    if index is None:
        return None, None, None, None
    schedule, now = context["schedule"], context["now"].astimezone(UTC)
    duration = schedule["duration_seconds"]
    unit = timedelta(seconds=duration)
    nominal = start.astimezone(UTC) + unit
    current = context["aggregate"]["execution_mode"] == "current"
    historical = historical_index(context, index)
    saved = closure["close_not_before_at"] if closure else None
    deadline = saved.astimezone(UTC) if saved is not None else (
        close_deadline(nominal, duration) if current and not historical else nominal)
    if now < deadline:
        return nominal, deadline, 0, 0
    history = schedule["online_start_index"] - index - 1 if historical else 0
    following = min(history, max(0, (now - nominal) // unit))
    delay = timedelta(seconds=min(duration, 300) if current else 0)
    following += max(0, (now - nominal - delay) // unit - history)
    return nominal, deadline, 1 + following, (now - deadline).total_seconds()


def recovery_range(context, index, closure):
    start = window_start(context["schedule"], index)
    _, _, count, _ = queue_timing(context, index, start, closure)
    return (index, index + count - 1) if count else None
