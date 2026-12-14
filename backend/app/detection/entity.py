"""Pure, bounded preparation of entity inputs for the shared detector model.

The caller supplies saved canonical points in window order. This module does not
read events, train RCF, or advance a detector cursor. A point is processed before
it is appended to that entity's personal history.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import ROUND_HALF_EVEN, Decimal, localcontext
from math import cos, pi, sin
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .contracts import DetectionError, ModelConfig, feature_vector, no_values_default
from .numeric import NumericQualityError, exact

MAX_WARMUP_WINDOWS = 4096
MAX_TRAINING_INPUTS = 4096
MAX_PERSONAL_STATE_BYTES = 64 * 1024**2
TIME_ENCODING_VERSION = 1
_TIME_QUANTUM = Decimal("0.000001")
_DAY_MICROSECONDS = 24 * 60 * 60 * 1_000_000
_HALF_DAY_MICROSECONDS = _DAY_MICROSECONDS // 2
_QUARTER_DAY_MICROSECONDS = _DAY_MICROSECONDS // 4


@dataclass(frozen=True)
class EntityConfig:
    k: int
    feature_keys: tuple[str, ...]
    model_config: ModelConfig
    allow_gaps: bool = False
    include_time_of_day: bool = False
    timezone_name: str = "UTC"
    window_seconds: Decimal = Decimal(1)

    def __post_init__(self):
        if type(self.k) is not int or not 0 < self.k < MAX_WARMUP_WINDOWS:
            raise DetectionError("resource_budget:entity_history_k")
        if (not self.feature_keys or len(set(self.feature_keys)) != len(self.feature_keys)
                or not all(isinstance(key, str) and key for key in self.feature_keys)):
            raise DetectionError("feature_order_or_payload")
        if type(self.allow_gaps) is not bool or type(self.include_time_of_day) is not bool:
            raise DetectionError("invalid_entity_config")
        if self.model_config.dimensions != len(self.coordinate_keys):
            raise DetectionError("invalid_model_config")
        if self.k * len(self.feature_keys) * 256 > MAX_PERSONAL_STATE_BYTES:
            raise DetectionError("resource_budget:entity_state")
        try:
            ZoneInfo(self.timezone_name)
            duration = exact(self.window_seconds, 0)
        except (TypeError, ValueError, ZoneInfoNotFoundError) as exc:
            raise DetectionError("invalid_entity_config") from exc
        if duration <= 0 or (self.include_time_of_day and duration >= 6 * 60 * 60):
            raise DetectionError("invalid_time_of_day_window")
        object.__setattr__(self, "window_seconds", duration)

    @property
    def coordinate_keys(self) -> tuple[str, ...]:
        keys = tuple(
            coordinate
            for key in self.feature_keys
            for coordinate in (f"entity:current:{key}", f"entity:initial:{key}")
        )
        if self.include_time_of_day:
            keys += ("entity:time:sin:q6_v1", "entity:time:cos:q6_v1")
        return keys


@dataclass(frozen=True)
class EntityPoint:
    entity_key: str
    window_index: int
    sequence_index: int
    window_start: datetime
    window_end: datetime
    features: list[dict]
    completeness: str
    entity_event_count: int
    point_id: str | None = None
    completeness_reason: str | None = None


@dataclass(frozen=True)
class HistorySample:
    point_id: str | None
    window_index: int
    window_start: datetime
    window_end: datetime
    values: tuple[Decimal, ...]
    no_values_keys: tuple[str, ...]
    quality_reasons: tuple[str, ...] = ()


@dataclass(frozen=True)
class NormSnapshot:
    median: tuple[Decimal, ...]
    mad: tuple[Decimal, ...]
    scale: tuple[Decimal, ...]
    sample_refs: tuple[tuple[int, str | None], ...]
    window_start: datetime
    window_end: datetime
    no_values_keys: tuple[str, ...]
    quality_reasons: tuple[str, ...] = ()

    def to_dict(self) -> dict:
        return {"median": [str(value) for value in self.median],
                "mad": [str(value) for value in self.mad],
                "scale": [str(value) for value in self.scale],
                "sample_refs": [[index, point_id] for index, point_id in self.sample_refs],
                "window_start": self.window_start.isoformat(),
                "window_end": self.window_end.isoformat(),
                "no_values_keys": list(self.no_values_keys),
                "quality_reasons": list(self.quality_reasons)}


@dataclass(frozen=True)
class EntityState:
    entity_key: str
    recent: tuple[HistorySample, ...] = ()
    initial: NormSnapshot | None = None
    last_sequence_index: int | None = None
    total_usable: int = 0

    @property
    def progress(self) -> int:
        return len(self.recent)

    def current_norm(self, config: EntityConfig) -> NormSnapshot | None:
        if self.initial is None or len(self.recent) != config.k:
            return None
        return _norm(self.recent, self.initial)

    def to_dict(self) -> dict:
        """JSON-safe durable state. The original Decimal values stay exact."""
        return {
            "version": 1,
            "entity_key": self.entity_key,
            "recent": [
                {
                    "point_id": sample.point_id,
                    "window_index": sample.window_index,
                    "window_start": sample.window_start.isoformat(),
                    "window_end": sample.window_end.isoformat(),
                    "values": [str(value) for value in sample.values],
                    "no_values_keys": list(sample.no_values_keys),
                    "quality_reasons": list(sample.quality_reasons),
                }
                for sample in self.recent
            ],
            "initial": self.initial.to_dict() if self.initial else None,
            "last_sequence_index": self.last_sequence_index,
            "total_usable": self.total_usable,
        }

    @classmethod
    def from_dict(cls, payload: dict, config: EntityConfig) -> EntityState:
        """Restore only a state compatible with the immutable detector config."""
        try:
            if not isinstance(payload, dict) or payload["version"] != 1:
                raise ValueError
            entity_key = payload["entity_key"]
            if not isinstance(entity_key, str) or not entity_key:
                raise ValueError
            recent = tuple(
                HistorySample(
                    item["point_id"], item["window_index"],
                    _aware_utc(datetime.fromisoformat(item["window_start"])),
                    _aware_utc(datetime.fromisoformat(item["window_end"])),
                    tuple(exact(Decimal(value), i) for i, value in enumerate(item["values"])),
                    tuple(item["no_values_keys"]),
                    tuple(item.get("quality_reasons", ())),
                )
                for item in payload["recent"]
            )
            initial_payload = payload["initial"]
            initial = None
            if initial_payload is not None:
                initial = NormSnapshot(
                    tuple(exact(Decimal(value), i) for i, value in enumerate(initial_payload["median"])),
                    tuple(exact(Decimal(value), i) for i, value in enumerate(initial_payload["mad"])),
                    tuple(exact(Decimal(value), i) for i, value in enumerate(initial_payload["scale"])),
                    tuple((index, point_id) for index, point_id in initial_payload["sample_refs"]),
                    _aware_utc(datetime.fromisoformat(initial_payload["window_start"])),
                    _aware_utc(datetime.fromisoformat(initial_payload["window_end"])),
                    tuple(initial_payload["no_values_keys"]),
                    tuple(initial_payload.get("quality_reasons", ())),
                )
            state = cls(entity_key, recent, initial, payload["last_sequence_index"],
                        payload["total_usable"])
            width = len(config.feature_keys)
            if (len(recent) > config.k or any(len(sample.values) != width for sample in recent)
                    or (initial is not None and (len(recent) != config.k
                                                 or any(len(values) != width for values in
                                                        (initial.median, initial.mad, initial.scale))
                                                 or any(value <= 0 for value in initial.scale)))
                    or type(state.total_usable) is not int or state.total_usable < len(recent)
                    or (state.last_sequence_index is not None and type(state.last_sequence_index) is not int)):
                raise ValueError
            return state
        except (KeyError, TypeError, ValueError, NumericQualityError) as exc:
            raise DetectionError("invalid_entity_state") from exc


@dataclass(frozen=True)
class EntityStep:
    state: EntityState
    status: str  # collecting, initial_ready, candidate, skipped
    reason: str | None
    original_values: tuple[Decimal, ...] | None
    no_values_keys: tuple[str, ...]
    current_before: NormSnapshot | None
    current_after: NormSnapshot | None
    prepared: tuple[Decimal, ...] | None
    point_id: str | None
    window_index: int

    @property
    def zeroed_features(self) -> tuple[str, ...]:
        return self.no_values_keys

    @property
    def norms(self) -> tuple[NormSnapshot | None, NormSnapshot | None]:
        return self.state.initial, self.current_before


@dataclass(frozen=True)
class PreparedInput:
    entity_key: str
    window_index: int
    sequence_index: int
    window_start: datetime
    window_end: datetime
    point_id: str | None
    prepared: tuple[Decimal, ...]


@dataclass(frozen=True)
class CohortPlan:
    quotas: tuple[tuple[str, int], ...]
    minimum_inputs: int
    total_inputs: int
    ready_entities: int
    excluded_entities: int
    reason: str | None = None

    @property
    def selected_entities(self) -> tuple[str, ...]:
        return tuple(key for key, _ in self.quotas)


def _median(values: Iterable[Decimal]) -> Decimal:
    ordered = sorted(values)
    count = len(ordered)
    if not count:
        raise DetectionError("empty_entity_history")
    if count % 2:
        return ordered[count // 2]
    with localcontext() as context:
        context.prec = 2048
        return (ordered[count // 2 - 1] + ordered[count // 2]) / 2


def _norm(samples: tuple[HistorySample, ...], initial: NormSnapshot | None) -> NormSnapshot:
    width = len(samples[0].values)
    centers = []
    spreads = []
    scales = []
    with localcontext() as context:
        context.prec = 2048
        for coordinate in range(width):
            center = _median(sample.values[coordinate] for sample in samples)
            spread = _median(abs(sample.values[coordinate] - center) for sample in samples)
            centers.append(center)
            spreads.append(spread)
            floor = Decimal(1) if initial is None else initial.scale[coordinate]
            scales.append(spread if initial is None and spread > 0 else max(spread, floor))
    return NormSnapshot(
        tuple(centers), tuple(spreads), tuple(scales),
        tuple((sample.window_index, sample.point_id) for sample in samples),
        min(sample.window_start for sample in samples),
        max(sample.window_end for sample in samples),
        tuple(sorted({key for sample in samples for key in sample.no_values_keys})),
        tuple(sorted({reason for sample in samples for reason in sample.quality_reasons})),
    )


def _aware_utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise DetectionError("invalid_window_time")
    return value.astimezone(UTC)


def time_of_day(midpoint_utc: datetime, timezone_name: str) -> tuple[Decimal, Decimal]:
    """Version 1 local cyclic encoding, symmetric around midnight and noon."""
    midpoint = _aware_utc(midpoint_utc)
    try:
        local = midpoint.astimezone(ZoneInfo(timezone_name))
    except (TypeError, ValueError, ZoneInfoNotFoundError) as exc:
        raise DetectionError("invalid_entity_timezone") from exc
    elapsed = ((local.hour * 3600 + local.minute * 60 + local.second) * 1_000_000
               + local.microsecond)
    mirrored = min(elapsed, _DAY_MICROSECONDS - elapsed)
    if mirrored == 0:
        sine, cosine = Decimal(0), Decimal(1)
    elif mirrored == _QUARTER_DAY_MICROSECONDS:
        sine, cosine = Decimal(1), Decimal(0)
    elif mirrored == _HALF_DAY_MICROSECONDS:
        sine, cosine = Decimal(0), Decimal(-1)
    else:
        angle = 2 * pi * mirrored / _DAY_MICROSECONDS
        sine = Decimal(str(sin(angle))).quantize(_TIME_QUANTUM, rounding=ROUND_HALF_EVEN)
        cosine = Decimal(str(cos(angle))).quantize(_TIME_QUANTUM, rounding=ROUND_HALF_EVEN)
    if elapsed > _HALF_DAY_MICROSECONDS:
        sine = -sine
    # Decimal('-0') is needlessly different in serialized diagnostics.
    return (sine if sine else Decimal(0), cosine if cosine else Decimal(0))


def advance_entity(
    state: EntityState | None,
    point: EntityPoint,
    config: EntityConfig,
    *,
    known_gap: bool = False,
) -> EntityStep:
    """Advance one present entity point; caller proves any skipped windows known.

    An absent entity is never passed here. If its next point skips a candidate
    window, ``known_gap`` must assert that the intervening closures are known.
    Invalid present points reset only an unfinished strict personal warmup.
    """
    if not point.entity_key or type(point.entity_event_count) is not int or point.entity_event_count <= 0:
        raise DetectionError("absent_entity")
    if type(point.window_index) is not int or type(point.sequence_index) is not int:
        raise DetectionError("invalid_entity_order")
    start = _aware_utc(point.window_start)
    end = _aware_utc(point.window_end)
    if end <= start:
        raise DetectionError("invalid_window_time")
    current = state if state is not None else EntityState(point.entity_key)
    if current.entity_key != point.entity_key:
        raise DetectionError("entity_identity_mismatch")
    if current.last_sequence_index is not None:
        delta = point.sequence_index - current.last_sequence_index
        if delta <= 0:
            raise DetectionError("invalid_entity_order")
        if delta > 1 and not known_gap:
            raise DetectionError("history_gap_unknown")
        if delta > 1 and not config.allow_gaps and current.initial is None:
            current = EntityState(current.entity_key, (), None,
                                  current.last_sequence_index, current.total_usable)
    recent = current.recent
    try:
        raw_values = feature_vector(
            point.features, config.feature_keys, point.completeness,
            {"membership_count": point.entity_event_count}, include_empty_windows=False,
        )
        values = tuple(exact(value, i) for i, value in enumerate(raw_values))
    except (DetectionError, NumericQualityError) as exc:
        if current.initial is None and not config.allow_gaps:
            recent = ()
        next_state = EntityState(current.entity_key, recent, current.initial,
                                 point.sequence_index, current.total_usable)
        after = _norm(recent, current.initial) if recent else None
        return EntityStep(next_state, "skipped", str(exc), None, (), None, after, None,
                          point.point_id, point.window_index)

    no_values = tuple(feature["key"] for feature in point.features if no_values_default(feature))
    before = _norm(recent, current.initial) if len(recent) == config.k else None
    prepared = None
    if current.initial is not None:
        if before is None:
            raise DetectionError("invalid_entity_state")
        with localcontext() as context:
            context.prec = 2048
            coordinates = []
            for i, value in enumerate(values):
                coordinates.extend(((value - before.median[i]) / before.scale[i],
                                    (value - current.initial.median[i]) / current.initial.scale[i]))
        if config.include_time_of_day:
            coordinates.extend(time_of_day(start + (end - start) / 2, config.timezone_name))
        prepared = tuple(exact(value, i) for i, value in enumerate(coordinates))
    quality = [f"no_values:{key}" for key in no_values]
    if point.completeness != "complete":
        quality.append(point.completeness_reason or f"coverage:{point.completeness}")
    sample = HistorySample(point.point_id, point.window_index, start, end, values, no_values,
                           tuple(quality))
    next_recent = (*recent[-(config.k - 1):], sample) if config.k > 1 else (sample,)
    initial = current.initial
    status = "candidate" if prepared is not None else "collecting"
    if initial is None and len(next_recent) == config.k:
        initial = _norm(next_recent, None)
        status = "initial_ready"
    after = _norm(next_recent, initial)
    next_state = EntityState(current.entity_key, next_recent, initial,
                             point.sequence_index, current.total_usable + 1)
    return EntityStep(next_state, status, None, values, no_values, before, after, prepared,
                      point.point_id, point.window_index)


def select_balanced_cohort(
    candidate_counts: Mapping[str, int] | Iterable[tuple[str, int]],
    minimum_inputs: int,
    *,
    max_inputs: int = MAX_TRAINING_INPUTS,
) -> CohortPlan:
    """Select the widest feasible equal-quota cohort with bounded memory.

    Input keys must be unique. At most ``max_inputs`` highest-count entities
    (stable key tie-break) are retained while scanning arbitrarily many counts.
    """
    if type(minimum_inputs) is not int or type(max_inputs) is not int or not 0 < minimum_inputs <= max_inputs <= MAX_TRAINING_INPUTS:
        raise DetectionError("resource_budget:training_inputs")
    counts = candidate_counts.items() if isinstance(candidate_counts, Mapping) else candidate_counts
    top: list[tuple[str, int]] = []
    ready = 0
    for key, count in counts:
        if not isinstance(key, str) or not key or type(count) is not int or count < 0:
            raise DetectionError("invalid_entity_candidate_count")
        if count == 0:
            continue
        ready += 1
        top.append((key, count))
        if len(top) >= 2 * max_inputs:
            top.sort(key=lambda item: (-item[1], item[0]))
            del top[max_inputs:]
    top.sort(key=lambda item: (-item[1], item[0]))
    del top[max_inputs:]
    for width in range(len(top), 0, -1):
        total = max(minimum_inputs, width)
        base, extra = divmod(total, width)
        if any(count < base for _, count in top[:width]):
            continue
        surplus = [(key, count) for key, count in top[:width] if count > base]
        if len(surplus) < extra:
            continue
        extra_keys = {key for key, _ in surplus[:extra]}
        quotas = tuple(sorted((key, base + int(key in extra_keys)) for key, _ in top[:width]))
        return CohortPlan(quotas, minimum_inputs, total, ready, ready - width)
    return CohortPlan((), minimum_inputs, 0, ready, ready, "insufficient_model_inputs")


def select_cohort_inputs(rows: Iterable[PreparedInput], plan: CohortPlan) -> tuple[PreparedInput, ...]:
    """Keep the latest quota per entity, then return one chronological RCF stream."""
    if plan.reason is not None:
        return ()
    quotas = dict(plan.quotas)
    selected = {key: deque(maxlen=quota) for key, quota in quotas.items()}
    previous_order = None
    for row in rows:
        order = (_aware_utc(row.window_start), row.sequence_index, row.entity_key)
        if previous_order is not None and order < previous_order:
            raise DetectionError("invalid_entity_order")
        previous_order = order
        if row.entity_key in selected:
            selected[row.entity_key].append(row)
    if any(len(selected[key]) != quota for key, quota in quotas.items()):
        raise DetectionError("cohort_inputs_changed")
    result = tuple(sorted(
        (row for queue in selected.values() for row in queue),
        key=lambda row: (_aware_utc(row.window_start), row.sequence_index, row.entity_key),
    ))
    if len(result) != plan.total_inputs:
        raise DetectionError("cohort_inputs_changed")
    return result


def union_coverage_seconds(rows: Iterable[PreparedInput]) -> Decimal:
    """Union of selected real windows, counting overlap and duplicates once."""
    intervals = sorted((_aware_utc(row.window_start), _aware_utc(row.window_end)) for row in rows)
    if not intervals:
        return Decimal(0)
    total_microseconds = 0
    left, right = intervals[0]
    for start, end in intervals:
        if end <= start:
            raise DetectionError("invalid_window_time")
        if start > right:
            span = right - left
            total_microseconds += (span.days * 86400 + span.seconds) * 1_000_000 + span.microseconds
            left, right = start, end
        elif end > right:
            right = end
    span = right - left
    total_microseconds += (span.days * 86400 + span.seconds) * 1_000_000 + span.microseconds
    return Decimal(total_microseconds) / 1_000_000
