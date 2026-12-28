from datetime import UTC, datetime, timedelta
from math import isfinite
from time import monotonic
from uuid import UUID

from ...core.errors import DomainError
from ...repositories.protocols.findings import FindingRepository
from ...schemas.events import EventSearchRequest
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
            or len(attributions) != len(keys)):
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


def _coordinate(data, field, key):
    return next((entry for entry in data.get(field) or [] if entry.get("key") == key), {})


def _weights(data):
    if data.get("kind") == "entity":
        return [_coordinate(data, "coordinate_attribution", key).get("value")
                for key in data.get("feature_keys") or []]
    return data.get("attribution")


def _original(data):
    names = {item["key"]: item["name"] for item in
             (data.get("aggregate_rule") or {}).get("features", [])}
    for index, item in enumerate(data.get("original_features") or []):
        key = item["key"]
        yield FindingFeature(key=key, name=names.get(key, key),
            actual=_exact(_at(data.get("original_feature_values"), index)) or _exact(item.get("value")),
            expected=None, attribution=None)


def _features(data):
    entity = data.get("kind") == "entity"
    weights = _weights(data)
    for index, key in enumerate(data.get("feature_keys") or []):
        attribution = _at(weights, index)
        reason = (_coordinate(data, "attribution_unavailable", key).get("reason")
                  if attribution is None else None)
        reference = _coordinate(data, "expected_model_coordinates", key)
        yield FindingFeature(
            key=key,
            name=_at(data.get("feature_names"), index) or key,
            actual=_exact(_at(data.get("prepared_input" if entity else "exact_values"), index)),
            model_input=_exact(_at(data.get("ml_input"), index)),
            expected_origin=reference.get("origin") if entity else data.get("expected_origin"),
            expected=_exact(reference.get("value") if entity else _at(data.get("expected"), index)),
            attribution=_feature_attribution(attribution),
            attribution_reason=reason if reason == "rcf_small_negative_sum" else None,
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

    def page(self, query: FindingListQuery, include_contributions: bool = True, *, include_live: bool = False, events=None) -> FindingPage:
        page = self.repository.page(query, include_contributions)
        if page is None:
            raise DomainError("finding_not_found", "Finding not found in the selected period", 404)
        return FindingPage(
            items=[FindingRow(**row, top_contributions=_top_contributions(
                row.get("feature_keys"), row.get("feature_names"), _weights(row)))
                for row in page.items],
            total=page.total,
            limit=page.limit,
            offset=page.offset,
            overview=None if include_contributions else self.repository.overview(
                query, include_live=include_live, matches=self._confirmed_inputs(query, events)),
        )

    def _confirmed_inputs(self, query, events):
        """Recheck filtered inputs with the same bounded hot/archive cursor as the card."""
        matches = {}
        deadline = monotonic() + 8
        pages = 100
        windows = self.repository.filtered_windows(query)
        if len(windows) > pages:
            return None
        for closure, identity, expected in windows:
            if expected == 0:
                matches[closure] = set()
                continue
            if events is None:
                return None
            try:
                card = self.card(identity)
                if not card.event_range or not card.source_id:
                    return None
                request = EventSearchRequest(finding_id=identity, **card.event_range.model_dump(), limit=100)
                matches[closure] = set()
                while True:
                    if not pages or monotonic() >= deadline:
                        return None
                    pages -= 1
                    ids, cursor = events.participant_page(card.source_id, request)
                    matches[closure].update(ids)
                    if not cursor:
                        break
                    request = request.model_copy(update={"cursor": cursor})
            except DomainError:
                return None
        return matches

    def detectors(self):
        return self.repository.detectors()

    def statistics(self, finding_id, events):
        from .finding_statistics import statistics
        return statistics(self.card(finding_id), events)

    def card(self, finding_id: UUID) -> FindingCard:
        snapshot = self.repository.snapshot(finding_id)
        if snapshot is None:
            raise DomainError("finding_not_found", "Finding not found", 404)
        detector_id, late, data = snapshot
        source_id = UUID(data["source_id"]) if data.get("source_id") else None
        event_range, reason = _event_range(data, source_id)
        entity = data.get("kind") == "entity"
        if entity and not all(data.get(k) for k in ("entity_key", "entity_field", "entity_value_json")):
            event_range, reason = None, "unavailable"
        quality = data.get("quality") or {}
        return FindingCard(
            kind="entity" if entity else "general",
            entity_field=data.get("entity_field"), entity_key=data.get("entity_key"),
            entity_value_type=data.get("entity_value_type"), entity_value_json=data.get("entity_value_json"),
            original_features=list(_original(data)),
            initial_norm=data.get("initial_norm"), current_norm_before=data.get("current_norm_before"),
            midpoint_utc=_date(data.get("midpoint_utc")), timezone=data.get("timezone"),
            event_count=data.get("event_count"), zeroed_features=data.get("zeroed_features") or [],
            completeness=quality.get("completeness"), quality_reason=quality.get("reason"),
            id=finding_id,
            detector_id=detector_id,
            late=late,
            detector_name=data.get("detector_name") or None,
            source_name=data.get("source_name"),
            aggregate_name=data.get("aggregate_name"),
            source_id=source_id,
            window_start=_date(data.get("start")),
            window_end=_date(data.get("end")),
            time_basis="event_time" if entity else data.get("time_basis") or "availability_at",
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
