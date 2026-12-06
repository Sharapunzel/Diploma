"""Read-only, user-facing telemetry DTOs with explicit evidence states."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class Evidence(BaseModel):
    model_config = ConfigDict(extra="forbid")
    state: Literal["known", "stale", "unknown", "error"]
    value: Any | None = None
    observed_at: str | None = None
    received_at: str | None = None
    reason: str | None = None
    action: str | None = None


class InitialFileBoundary(BaseModel):
    model_config = ConfigDict(extra="ignore")
    path: str
    inode: int
    device: int
    size: int
    last_record_start: int | None = None
    record_count: int | None = None


class InitialBoundary(BaseModel):
    model_config = ConfigDict(extra="ignore")
    applicability: Literal["applicable", "not_applicable"]
    state: str
    reason: str | None = None
    observed_at: str | None = None
    files: list[InitialFileBoundary] = Field(default_factory=list)


class InitialFileProgress(BaseModel):
    model_config = ConfigDict(extra="forbid")
    path: str
    inode: int
    initial_size: int
    last_record_start: int | None = None
    initial_record_count: int | None = None
    confirmed_initial_records: int | None = None
    read_offset: int | None = None
    confirmed_delivery_offset: int | None = None
    processed_offset: int | None = None
    processed_records: int | None = None
    initial_last_record_saved: bool


class InitialHistory(BaseModel):
    model_config = ConfigDict(extra="forbid")
    applicability: Literal["applicable", "not_applicable"]
    code: Literal["waiting", "processing", "complete", "unconfirmed"] | None
    reason: str | None = None
    initial_boundary: InitialBoundary | None = None
    files: list[InitialFileProgress] = Field(default_factory=list)


class CommandTelemetry(BaseModel):
    model_config = ConfigDict(extra="forbid")
    state: Literal["pending", "accepted", "waiting", "applied", "failed", "superseded"]
    kind: str
    transition_at: str | None = None
    reason: str | None = None


class SourceTelemetry(BaseModel):
    model_config = ConfigDict(extra="forbid")
    source_id: str
    agent_id: str
    normalizer_id: str | None
    measured_at: str | None
    agent: Evidence
    pending: Evidence
    processing: Evidence
    storage: Evidence
    history: InitialHistory
    input_state: str
    input_warning: str | None
    drain_warning: str | None
    desired_agent_revision: int
    applied_agent_revision: int
    desired_input_revision: int
    applied_input_revision: int
    agent_report_stale_after_seconds: int
    last_read_progress_at: str | None
    last_delivery_received_at: str | None
    command: CommandTelemetry | None


class AgentSummaryTelemetry(BaseModel):
    model_config = ConfigDict(extra="forbid")
    total: int
    confirmed_running: int
    confirmed_stopped_or_faulted: int
    unknown: int
    report_stale_after_seconds: int
    measured_at: str


class AgentTelemetry(BaseModel):
    model_config = ConfigDict(extra="forbid")
    agent_id: str
    name: str | None
    host_name: str | None
    os_kind: str | None
    last_report_received_at: str | None
    service: Evidence
    sources: list[SourceTelemetry]
    total_inputs: int
    limit: int
    offset: int
    desired_revision: int
    applied_revision: int
    command: CommandTelemetry | None


class NormalizerTelemetry(BaseModel):
    model_config = ConfigDict(extra="forbid")
    normalizer_id: str
    source_id: str
    processing_state: Literal["known", "stale", "unknown", "error"]
    totals: dict[str, int]
    last_result_at: str | None
    errors: dict[str, int]
    interval_results: dict[str, int]
    interval_seconds: int
    measured_at: str | None


class TelemetrySeries(BaseModel):
    model_config = ConfigDict(extra="forbid")
    source_id: str
    granularity: Literal["minute", "hour"]
    interval_seconds: int
    points: list[dict[str, Any]]
    next_cursor: str | None
