"""Explicit public detector transport; no storage/model envelopes."""
from datetime import UTC, datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    field_validator,
    model_validator,
)

from ..detection.contracts import AdaptationMode, AdaptationSpeed


def to_utc(value: datetime) -> datetime:
    try:
        return value.astimezone(UTC)
    except OverflowError:
        raise ValueError("Момент вне допустимого диапазона UTC") from None


UtcDateTime = Annotated[AwareDatetime, AfterValidator(to_utc)]

ExecutionState = Literal["created", "requested", "starting", "running", "stopped", "failed", "terminated"]
ModelState = Literal["waiting", "warming", "ready", "error", "stopped"]
HistoryMode = Literal["automatic", "manual"]
EvaluationMode = Literal["after_warmup", "now", "custom"]
DetectorKind = Literal["general", "entity"]


class ModelOptions(BaseModel):
    model_config = ConfigDict(extra="forbid")
    trees: Annotated[StrictInt, Field(ge=1)] = 100
    sample_size: Annotated[StrictInt, Field(ge=2)] = 256
    output_after: Annotated[StrictInt, Field(ge=2)] = 256
    seed: Annotated[StrictInt, Field(ge=-(2**63), le=2**63 - 1)] = 42
    @model_validator(mode="after")
    def output_covers_sample(self):
        if self.output_after < self.sample_size:
            raise ValueError("output_after должен быть не меньше sample_size")
        return self


class DetectorHistoryRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    aggregate_id: UUID
    kind: DetectorKind = "general"
    history_k: StrictInt | None = None
    include_time_of_day: StrictBool = False
    entity_search: Annotated[str, Field(max_length=200)] | None = None
    entity_limit: Annotated[StrictInt, Field(ge=1, le=50)] = 20
    entity_offset: Annotated[StrictInt, Field(ge=0, le=100000)] = 0
    accelerated: StrictBool = False
    include_empty_windows: StrictBool = False
    allow_empty_incomplete: StrictBool = False
    allow_warmup_gaps: StrictBool = False
    step_seconds: StrictInt | None = None
    config: ModelOptions = Field(default_factory=ModelOptions)
    history_mode: HistoryMode = "automatic"
    history_start_utc: UtcDateTime | None = None
    history_end_utc: UtcDateTime | None = None
    evaluation_mode: EvaluationMode = "after_warmup"
    evaluation_start_utc: UtcDateTime | None = None

    @model_validator(mode="after")
    def mode_step(self):
        if self.accelerated and (self.step_seconds is None or self.step_seconds < 1):
            raise ValueError("Для ускоренного прогрева требуется положительный целый шаг")
        if not self.accelerated and self.step_seconds is not None:
            raise ValueError("В обычном режиме шаг не задаётся")
        return self


    @model_validator(mode="after")
    def history_and_evaluation_bounds(self):
        start, end = self.history_start_utc, self.history_end_utc
        if self.history_mode == "manual":
            if start is None or end is None or start >= end:
                raise ValueError("Укажите начало и более поздний конец периода прогрева")
        elif start is not None or end is not None:
            raise ValueError("Начало и конец задаются только при ручном выборе периода")
        if (self.evaluation_mode == "custom") != (self.evaluation_start_utc is not None):
            raise ValueError("Дата начала оценок обязательна только при выборе даты и времени")
        if self.kind == "entity":
            if self.history_k is None or self.history_k < 1:
                raise ValueError("Для детектора по сущностям требуется положительное K")
            if self.include_empty_windows or self.allow_empty_incomplete:
                raise ValueError("Детектор по сущностям не принимает настройки пустых окон")
        elif self.history_k is not None or self.include_time_of_day:
            raise ValueError("Личные нормы и время суток доступны только детектору по сущностям")
        return self


class AdaptedModelOptions(ModelOptions):
    adaptation_mode: AdaptationMode = "adaptive"
    adaptation_speed: AdaptationSpeed = "standard"

    @model_validator(mode="after")
    def speed_for_mode(self):
        if self.adaptation_mode == "fixed" and self.adaptation_speed != "standard":
            raise ValueError("Скорость настраивается только в адаптивном режиме")
        return self


class CreateDetectorRequest(DetectorHistoryRequest):
    name: Annotated[str, Field(min_length=1, max_length=200)]
    config: AdaptedModelOptions = Field(default_factory=AdaptedModelOptions)

    @field_validator("name", mode="before")
    @classmethod
    def trim_name(cls, value):
        return value.strip() if isinstance(value, str) else value


class EmptyCommand(BaseModel):
    model_config = ConfigDict(extra="forbid")


class DetectorCommandReceipt(BaseModel):
    operation_id: UUID
    detector_id: UUID
    action: Literal["create", "start", "stop"]
    recorded_at: UtcDateTime
    execution_generation: int
    start_request_id: UUID | None


class DetectorReason(BaseModel):
    code: str
    message: str
    factor: str | None = None


class DetectorHistorySpan(BaseModel):
    start_utc: UtcDateTime
    end_utc: UtcDateTime


class DetectorHistoryWarning(DetectorHistorySpan):
    reasons: list[str]


class DetectorHistoryExclusion(DetectorHistorySpan):
    reason: DetectorReason
    feature: str | None = None


class DetectorActivityFeature(BaseModel):
    key: str
    name: str


class DetectorActivityWindow(DetectorHistorySpan):
    original: str | None = None
    index: int
    kind: Literal["evaluated", "skipped", "unavailable"]
    actual: str | None
    expected: str | None
    expected_origin: Literal["actual", "aws_rcf", "preceding_median"] | None
    confidence: float | None
    anomalous: bool
    zeroed: bool
    empty_window: bool = False
    finding_id: UUID | None = None
    reason: str | None = None


class DetectorActivityPage(BaseModel):
    features: list[DetectorActivityFeature]
    feature: str
    items: list[DetectorActivityWindow]
    next_before: str | None


class DetectorHistoryCheck(BaseModel):
    status: Literal["suitable", "unsuitable"]
    reason: DetectorReason | None
    evaluation_reason: DetectorReason | None
    checked_at: UtcDateTime
    anchor_utc: UtcDateTime
    duration_seconds: int
    step_seconds: int
    required_windows: int
    checked: DetectorHistorySpan | None
    required: DetectorHistorySpan | None
    planned: DetectorHistorySpan | None
    available: list[DetectorHistorySpan]
    available_truncated: bool
    coverage_ok: bool
    first_evaluation_start_utc: UtcDateTime | None
    affected_window: DetectorHistorySpan | None
    affected_feature: str | None
    warnings: list[DetectorHistoryWarning] = Field(default_factory=list)
    selected: list[DetectorHistorySpan] = Field(default_factory=list)
    exclusions: list[DetectorHistoryExclusion] = Field(default_factory=list)
    eligible_windows: int = 0
    required_coverage_seconds: int = 0
    eligible_coverage_seconds: float = 0
    zeroed_windows: int = 0
    entity_history: "EntityHistorySummary | None" = None


class EntityNorm(BaseModel):
    feature_key: str
    feature_name: str
    actual: str | None = None
    initial_median: str | None = None
    initial_mad: str | None = None
    initial_scale: str | None = None
    current_median: str | None = None
    current_mad: str | None = None
    current_scale: str | None = None
    evaluation_current_median: str | None = None
    evaluation_current_mad: str | None = None
    evaluation_current_scale: str | None = None
    deviation_current: str | None = None
    deviation_initial: str | None = None
    quality: str | None = None
    period_start_utc: UtcDateTime | None = None
    period_end_utc: UtcDateTime | None = None
    evaluation_period_start_utc: UtcDateTime | None = None
    evaluation_period_end_utc: UtcDateTime | None = None


class EntityStatus(BaseModel):
    entity_key: str
    value_type: Literal["string", "number", "boolean"]
    value_json: str
    n: int
    k: int
    candidates: int = 0
    selected: int = 0
    share: float = 0
    status: str
    reason: str | None = None
    learning_windows: list[DetectorHistorySpan] = Field(default_factory=list)
    candidate_windows: list[DetectorHistorySpan] = Field(default_factory=list)
    selected_windows: list[DetectorHistorySpan] = Field(default_factory=list)
    norms: list[EntityNorm] = Field(default_factory=list)
    time_coordinates: "EntityTimeCoordinates | None" = None
    prepared_input: list[str] | None = None
    ml_input: list[float] | None = None
    score: float | None = None
    grade: float | None = None
    confidence: float | None = None
    last_outcome_kind: Literal["evaluated", "skipped"] | None = None
    last_outcome_reason: str | None = None


class EntityTimeCoordinates(BaseModel):
    sin: str
    cos: str
    midpoint_utc: UtcDateTime


class EntityStatusPage(BaseModel):
    total: int
    limit: int
    offset: int
    items: list[EntityStatus]


class EntityCohortMember(BaseModel):
    entity_key: str
    selected_inputs: int


class EntityHistorySummary(BaseModel):
    k: int
    required_inputs: int
    selected_inputs: int
    candidate_inputs: int
    prepared_entities: int
    observed_entities: int
    actual_end_utc: UtcDateTime | None = None
    coverage_seconds: float = 0
    local_hours: list[int] = Field(default_factory=list)
    cohort: list[EntityCohortMember] = Field(default_factory=list)
    cohort_truncated: bool = False
    page: EntityStatusPage


class DetectorFailure(BaseModel):
    reason: DetectorReason
    at: UtcDateTime
    start_request_id: UUID | None


class DetectorWindow(BaseModel):
    index: int
    kind: Literal["evaluated", "skipped"]
    reason: DetectorReason | None
    start_utc: UtcDateTime
    end_utc: UtcDateTime
    scheduled_at: UtcDateTime
    aggregation_started_at: UtcDateTime | None
    aggregation_completed_at: UtcDateTime | None
    evaluation_started_at: UtcDateTime | None
    evaluation_completed_at: UtcDateTime | None
    late: bool
    time_basis: str = "availability_at"
    origin: str = "legacy"
    close_not_before_at: UtcDateTime | None = None
    completeness_reason: str | None = None
    zeroed_features: list[str] = Field(default_factory=list)


class DetectorSummary(BaseModel):
    id: UUID
    kind: DetectorKind = "general"
    name: str
    aggregate_id: UUID
    aggregate_name: str
    aggregate_state: Literal["active", "archived", "deleted"]
    aggregate_semantic_basis: str
    aggregate_execution_mode: str
    aggregate_paused: bool
    aggregate_started: bool
    source_id: UUID
    source_name: str
    created_at: UtcDateTime
    execution_state: ExecutionState
    model_state: ModelState
    accelerated: bool
    accelerated_used: bool
    reason: DetectorReason | None
    last_consumed: DetectorWindow | None
    last_evaluated: DetectorWindow | None
    backlog: int | None
    lag_seconds: float | None


class DetectorWarmupSummary(BaseModel):
    cutoff: UtcDateTime
    step_seconds: int
    required_windows: int
    planned_windows: int
    materialized_windows: int
    feature_valid_windows: int
    eligible_windows: int
    ineligible_windows: int
    materialized_coverage_seconds: float
    eligible_coverage_seconds: float
    readiness: ModelState
    reason: DetectorReason | None
    status: Literal["preparing", "prepared", "waiting", "ready"]
    warnings: list[DetectorHistoryWarning] = Field(default_factory=list)
    zeroed_windows: int = 0


class DetectorRecoverySummary(BaseModel):
    reason: Literal["crash_recovery", "manual_resume", "aggregate_resume"]
    first_index: int
    last_index: int
    started_at: UtcDateTime


class DetectorConfig(AdaptedModelOptions):
    dimensions: int
    time_decay: Annotated[float, Field(gt=0)]


class DetectorCard(DetectorSummary):
    config: DetectorConfig
    history_k: int | None = None
    include_time_of_day: bool = False
    entity_field: str | None = None
    timezone: str | None = None
    entity_history: EntityHistorySummary | None = None
    allow_empty_incomplete: bool = False
    include_empty_windows: bool = True
    allow_warmup_gaps: bool = False
    history_mode: HistoryMode = "automatic"
    history_start_utc: UtcDateTime | None = None
    history_end_utc: UtcDateTime | None = None
    evaluation_mode: EvaluationMode | Literal["legacy"] = "legacy"
    evaluation_start_utc: UtcDateTime | None = None
    first_evaluation_start_utc: UtcDateTime | None = None
    feature_keys: list[str]
    feature_names: list[str]
    anchor_utc: UtcDateTime
    duration_seconds: int
    step_seconds: int
    revision: int
    execution_generation: int
    start_request_id: UUID | None
    start_requested_at: UtcDateTime | None
    execution_started_at: UtcDateTime | None
    stopped_at: UtcDateTime | None
    updated_at: UtcDateTime
    last_failure: DetectorFailure | None
    warmup: DetectorWarmupSummary | None
    recovery: DetectorRecoverySummary | None
    next_scheduled_at: UtcDateTime | None
    next_close_not_before_at: UtcDateTime | None
    waiting_for_point: bool | None


class DetectorPage(BaseModel):
    items: list[DetectorSummary]
    total: int
    limit: int
    offset: int
