from datetime import UTC, datetime, timedelta
from math import isfinite
from uuid import UUID

from ...core.errors import DomainError
from ...repositories.protocols.findings import FindingRepository
from ...schemas.findings import (
    FindingCard,
    FindingContribution,
    FindingEventRange,
    FindingFeature,
    FindingListQuery,
    FindingPage,
    FindingRow,
)


def _date(value: str | None) -> datetime | None:
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
            if parsed.tzinfo is not None:
                return parsed.astimezone(UTC)
        except (ValueError, OverflowError):
            pass
    return None


def _at(values, index):
    return values[index] if isinstance(values, list) and index < len(values) else None


def _exact(value):
    return (
        str(value) if not isinstance(value, bool) and isinstance(value, (str, int, float)) else None
    )


def _feature_attribution(value):
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            if value >= 0 and isfinite(value):
                return value
        except OverflowError:
            pass
    return None


def _top_contributions(keys, names, attributions):
    if (not isinstance(keys, list) or not isinstance(attributions, list)
            or len(attributions) < len(keys)):
        return []
    entries = []
    for index, (key, value) in enumerate(zip(keys, attributions)):
        weight = _feature_attribution(value)
        if not isinstance(key, str) or weight is None:
            return []
        if weight:
            name = _at(names, index)
            entries.append((key, name if isinstance(name, str) and name.strip() else key, weight))
    entries.sort(key=lambda item: item[2], reverse=True)
    if not entries:
        return []
    largest = entries[0][2]
    total = sum(weight / largest for _, _, weight in entries)
    return [FindingContribution(key=key, name=name, share=(weight / largest) / total)
            for key, name, weight in entries[:3]]


def _features(data):
    for index, key in enumerate(data.get("feature_keys") or []):
        attribution = _at(data.get("attribution"), index)
        yield FindingFeature(
            key=key,
            name=_at(data.get("feature_names"), index) or key,
            actual=_exact(_at(data.get("exact_values"), index)),
            expected=_exact(_at(data.get("expected"), index)),
            attribution=_feature_attribution(attribution),
        )


def _event_range(data, source_id):
    if data.get("event_count") == 0 or data.get("event_range_reason") == "empty_window":
        return None, "empty_window"
    lower, upper = (_date(data.get(key)) for key in ("event_time_min", "event_time_max"))
    if source_id is None or lower is None or upper is None or lower > upper:
        return None, "unavailable"
    try:
        exclusive = upper + timedelta(microseconds=1)
    except OverflowError:
        return None, "unrepresentable"
    return FindingEventRange(timestamp_from=lower, timestamp_to=exclusive), None


class FindingServiceImpl:
    def __init__(self, repository: FindingRepository):
        self.repository = repository

    def page(self, query: FindingListQuery, include_contributions: bool = True) -> FindingPage:
        page = self.repository.page(query, include_contributions)
        if page is None:
            raise DomainError("finding_not_found", "Finding not found in the selected period", 404)
        return FindingPage(
            items=[FindingRow(**row, top_contributions=_top_contributions(
                row.get("feature_keys"), row.get("feature_names"), row.get("attribution")))
                for row in page.items],
            total=page.total,
            limit=page.limit,
            offset=page.offset,
        )

    def detectors(self):
        return self.repository.detectors()

    def card(self, finding_id: UUID) -> FindingCard:
        snapshot = self.repository.snapshot(finding_id)
        if snapshot is None:
            raise DomainError("finding_not_found", "Finding not found", 404)
        detector_id, late, data = snapshot
        source_id = UUID(data["source_id"]) if data.get("source_id") else None
        event_range, reason = _event_range(data, source_id)
        return FindingCard(
            id=finding_id,
            detector_id=detector_id,
            late=late,
            detector_name=data.get("detector_name") or None,
            source_name=data.get("source_name"),
            aggregate_name=data.get("aggregate_name"),
            source_id=source_id,
            window_start=_date(data.get("start")),
            window_end=_date(data.get("end")),
            time_basis=data.get("time_basis") or "availability_at",
            grade=data.get("grade"),
            confidence=data.get("confidence"),
            accelerated_used=data.get("accelerated_used") is True,
            event_range=event_range,
            event_range_reason=reason,
            expected_origin=data.get("expected_origin"),
            features=list(_features(data)),
            aggregation_started_at=_date(data.get("aggregation_started_at")),
            aggregation_completed_at=_date(data.get("aggregation_completed_at")),
            evaluation_started_at=_date(data.get("evaluation_started_at")),
            evaluation_completed_at=_date(data.get("evaluation_completed_at")),
        )
