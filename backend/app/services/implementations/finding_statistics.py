"""Bounded investigation of one immutable finding through the event search cursor."""

import json
from collections import Counter
from time import monotonic

from ...schemas.events import EventSearchRequest
from ...schemas.findings import FindingCard, FindingStatistics
from ..protocols.events import EventQueryService


def _values(document, prefix=""):
    for name, value in document.items():
        field = f"{prefix}.{name}" if prefix else name
        if isinstance(value, dict):
            yield from _values(value, field)
        elif name != "@timestamp":
            for item in value if isinstance(value, list) else [value]:
                if isinstance(item, (str, bool, int, float)):
                    yield field, json.dumps(item, ensure_ascii=False)


def statistics(card: FindingCard, events: EventQueryService) -> FindingStatistics:
    if card.event_range_reason == "empty_window":
        return FindingStatistics(status="empty", count=0)
    if not card.event_range or not card.window_start or not card.window_end or not card.source_id:
        return FindingStatistics(status="unavailable")
    duration = card.window_end - card.window_start
    if duration.total_seconds() <= 0 or card.time_basis != "event_time":
        return FindingStatistics(status="unavailable")
    request = EventSearchRequest(finding_id=card.id, **card.event_range.model_dump(), limit=100)
    deleted = events.has_deleted_history(card.source_id, request)
    counts, frequencies = [0] * 30, Counter()
    deadline = monotonic() + 8
    remaining = 16 * 1024 * 1024
    complete = False
    for _ in range(100):
        page = events.search(card.source_id, request)
        for event in page.items:
            if event.participation != "participant":
                continue
            index = ((event.event_timestamp - card.window_start) * len(counts)) // duration
            if not 0 <= index < len(counts):
                return FindingStatistics(status="unavailable", deleted=deleted)
            counts[index] += 1
            for field, value in _values(event.fields):
                remaining -= 128 + 4 * (len(field) + len(value))
                frequencies[field, value] += 1
        if not page.has_more:
            complete = True
            break
        if remaining <= 0 or monotonic() >= deadline or not page.next_cursor:
            break
        request = request.model_copy(update={"cursor": page.next_cursor})
    count = sum(counts)
    if not count or (card.event_count is not None and count > card.event_count):
        return FindingStatistics(status="unavailable", deleted=deleted)
    return FindingStatistics(
        status="complete" if complete and count == card.event_count else "partial",
        count=count, per_minute=count * 60 / duration.total_seconds(),
        counts=counts, deleted=deleted,
        frequent=[{"field": field, "value": value, "count": n}
                  for (field, value), n in frequencies.most_common(10)],
    )
