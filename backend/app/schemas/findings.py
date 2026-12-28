from datetime import UTC, datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, Field, field_validator, model_validator

UnitValue = Annotated[float, Field(ge=0, le=1)]
TimeBasis = Literal["event_time", "availability_at", "backend_processed_at_historical"]


FindingKind = Literal["general", "entity"]


class FindingFilters(BaseModel):
    kind: FindingKind | None = None
    timestamp_from: AwareDatetime
    timestamp_to: AwareDatetime
    detector_id: UUID | None = None
    detector_ids: list[UUID] = Field(default_factory=list, max_length=50)
    grade_min: UnitValue | None = None
    grade_max: UnitValue | None = None
    confidence_min: UnitValue | None = None
    confidence_max: UnitValue | None = None

    @field_validator("timestamp_from", "timestamp_to")
    @classmethod
    def normalize_boundary(cls, value):
        try:
            return value.astimezone(UTC)
        except OverflowError:
            raise ValueError("timestamp outside the UTC range") from None

    @model_validator(mode="after")
    def validate_bounds(self):
        if self.detector_id is not None and self.detector_ids:
            raise ValueError("use detector_id or detector_ids")
        if self.timestamp_from >= self.timestamp_to:
            raise ValueError("timestamp_from must be earlier than timestamp_to")
        for lower, upper in (
            (self.grade_min, self.grade_max),
            (self.confidence_min, self.confidence_max),
        ):
            if lower is not None and upper is not None and lower > upper:
                raise ValueError("numeric lower bound must not exceed upper bound")
        return self


class FindingListQuery(FindingFilters):
    limit: int = Field(default=50, ge=1, le=100)
    offset: int = Field(default=0, ge=0)
    anchor_id: UUID | None = None


class FindingContribution(BaseModel):
    key: str
    name: str
    share: UnitValue


class FindingRow(BaseModel):
    kind: FindingKind = "general"
    entity_key: str | None = None
    entity_field: str | None = None
    entity_value_json: str | None = None
    entity_value_type: str | None = None
    id: UUID
    detector_id: UUID
    detector_name: str | None
    source_name: str | None
    window_start: datetime | None
    window_end: datetime | None
    time_basis: TimeBasis
    grade: UnitValue | None
    confidence: UnitValue | None
    late: bool
    accelerated_used: bool
    top_contributions: list[FindingContribution] = Field(default_factory=list)

    @field_validator("window_start", "window_end")
    @classmethod
    def window_utc(cls, value):
        return value.astimezone(UTC) if value is not None else None


class HistoryTrack(BaseModel):
    detector_id: UUID
    detector_name: str | None
    kind: FindingKind
    warmup_start: datetime | None
    warmup_end: datetime | None
    available: list[tuple[datetime, datetime]]
    cleared: list[tuple[datetime, datetime]]


class FindingOverview(BaseModel):
    windows: int
    events: int | None
    counts: list[int]
    tracks: list[HistoryTrack]


class FindingPage(BaseModel):
    overview: FindingOverview | None = None
    items: list[FindingRow]
    total: int
    limit: int
    offset: int


class FindingDetector(BaseModel):
    detector_id: UUID
    detector_name: str | None


class PersonalNorm(BaseModel):
    median: list[str]
    mad: list[str]
    scale: list[str]
    period_start_utc: datetime
    period_end_utc: datetime


class FindingFeature(BaseModel):
    model_input: str | None = None
    expected_origin: Literal["aws_rcf", "preceding_median"] | None = None
    key: str
    name: str
    actual: str | None
    expected: str | None
    attribution: float | None
    attribution_reason: Literal["rcf_small_negative_sum"] | None = None


class FindingEventRange(BaseModel):
    timestamp_from: datetime
    timestamp_to: datetime


class FrequentValue(BaseModel):
    field: str
    value: str
    count: int


class FindingStatistics(BaseModel):
    status: Literal["complete", "partial", "unavailable", "empty"]
    deleted: bool = False
    count: int | None = None
    per_minute: float | None = None
    counts: list[int] = Field(default_factory=list)
    frequent: list[FrequentValue] = Field(default_factory=list)


class FindingCard(FindingRow):
    event_count: int | None = None
    completeness: str | None = None
    quality_reason: str | None = None
    original_features: list[FindingFeature] = Field(default_factory=list)
    initial_norm: PersonalNorm | None = None
    current_norm_before: PersonalNorm | None = None
    timezone: str | None = None
    midpoint_utc: datetime | None = None
    zeroed_features: list[str] = Field(default_factory=list)
    aggregate_name: str | None
    source_id: UUID | None
    event_range: FindingEventRange | None
    event_range_reason: Literal["empty_window", "unavailable", "unrepresentable"] | None
    aggregation_started_at: datetime | None
    aggregation_completed_at: datetime | None
    evaluation_started_at: datetime | None
    evaluation_completed_at: datetime | None
    expected_origin: Literal["aws_rcf", "preceding_median"] | None
    features: list[FindingFeature]
