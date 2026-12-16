from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

from app.schemas.findings import FindingEventRange
from app.services.implementations.finding_statistics import statistics


def test_participant_distribution_is_independent_of_page_and_late_arrivals():
    start = datetime(2026, 12, 1, 23, 55, tzinfo=UTC)
    end = start + timedelta(minutes=10)
    card = SimpleNamespace(id=uuid4(), source_id=uuid4(), time_basis="event_time",
        window_start=start, window_end=end, event_count=120, event_range_reason=None,
        event_range=FindingEventRange(timestamp_from=start, timestamp_to=end))

    def measure(indices, *, deleted=False):
        items = [SimpleNamespace(event_timestamp=start + timedelta(seconds=index * 20),
            fields={"event": {"action": "login"}, "sequence": n}, participation="participant")
            for n, index in enumerate(indices)]
        items.extend(SimpleNamespace(participation=state) for state in ("late", "unconfirmed"))

        def search(source_id, query):
            assert source_id == card.source_id and query.finding_id == card.id
            offset = int(query.cursor or 0)
            stop = offset + query.limit
            return SimpleNamespace(items=items[offset:stop], has_more=stop < len(items), next_cursor=str(stop))

        return statistics(card, SimpleNamespace(search=search, has_deleted_history=lambda *_: deleted))

    steady = measure(list(range(30)) * 4)
    bursts = measure([0, 10, 29] * 40)
    for result in (steady, bursts):
        assert result.status == "complete"
        assert result.count == sum(result.counts) == 120
        assert result.per_minute == 12
        assert result.frequent[0].model_dump() == {"field": "event.action", "value": '"login"', "count": 120}
    assert steady.counts == [4] * 30
    assert bursts.counts == [40 if index in (0, 10, 29) else 0 for index in range(30)]
    partial = measure([0, 10, 29], deleted=True)
    assert partial.deleted and partial.status == "partial" and sum(partial.counts) == 3
    unavailable = measure([], deleted=True)
    assert unavailable.deleted and unavailable.status == "unavailable" and unavailable.count is None


def test_one_second_activity_uses_half_open_microsecond_bins():
    start = datetime(2026, 12, 1, 23, 55, 0, 987654, tzinfo=UTC)
    end = start + timedelta(seconds=1)
    offsets = (0, 33_333, 33_334, 33_500, 66_666, 66_667, 966_666, 966_667, 999_999)
    card = SimpleNamespace(
        id=uuid4(), source_id=uuid4(), time_basis="event_time",
        window_start=start, window_end=end, event_count=len(offsets), event_range_reason=None,
        event_range=FindingEventRange(timestamp_from=start, timestamp_to=end),
    )
    items = [
        SimpleNamespace(event_timestamp=start + timedelta(microseconds=offset),
            fields={}, participation="participant")
        for offset in offsets
    ]
    events = SimpleNamespace(
        search=lambda *_: SimpleNamespace(items=items, has_more=False),
        has_deleted_history=lambda *_: False,
    )
    result = statistics(card, events)
    assert result.status == "complete"
    assert result.counts == [2, 3, 1] + [0] * 25 + [1, 2]
    assert sum(result.counts) == result.count == len(offsets)
