"""Durable detector checkpoints and immutable input/result snapshots."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    FetchedValue,
    ForeignKey,
    Index,
    Text,
    UniqueConstraint,
    false,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from ..db import Base


class DetectorCommand(Base):
    __tablename__ = "detector_commands"
    __table_args__ = (
        UniqueConstraint("actor_id", "action", "key", name="uq_detector_command_scope"),
        Index("ix_detector_command_target", "detector_id"),
        CheckConstraint("action IN ('create','start','stop')", name="action_valid"),
        CheckConstraint("length(key) BETWEEN 1 AND 200 AND btrim(key) <> ''", name="key_valid"),
        CheckConstraint("length(fingerprint) = 64", name="fingerprint_valid"),
        CheckConstraint("execution_generation >= 0", name="generation_valid"),
        {"schema": "logs"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True)
    actor_id: Mapped[UUID] = mapped_column()
    action: Mapped[str] = mapped_column(Text)
    key: Mapped[str] = mapped_column(Text)
    fingerprint: Mapped[str] = mapped_column(Text)
    detector_id: Mapped[UUID] = mapped_column(ForeignKey("logs.detectors.id", ondelete="RESTRICT"))
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    execution_generation: Mapped[int] = mapped_column(BigInteger)
    start_request_id: Mapped[UUID | None] = mapped_column()


class DeletedDetectorCreateKey(Base):
    __tablename__ = "deleted_detector_create_keys"
    __table_args__ = (
        CheckConstraint("length(key_hash) = 64", name="key_hash_valid"),
        {"schema": "logs"},
    )
    key_hash: Mapped[str] = mapped_column(Text, primary_key=True)


class Detector(Base):
    __tablename__ = "detectors"
    __table_args__ = (
        CheckConstraint("execution_state IN ('created','requested','starting','running','stopped','failed','terminated')", name="execution_valid"),
        CheckConstraint("execution_generation >= 0", name="generation_valid"),
        CheckConstraint("state IN ('warming','waiting','ready','stopped','error')", name="state_valid"),
        CheckConstraint("revision >= 0", name="revision_valid"),
        CheckConstraint("step_seconds > 0", name="step_valid"),
        CheckConstraint("evaluation_start_index IS NULL OR evaluation_start_index >= 0", name="start_valid"),
        CheckConstraint("(history_mode = 'automatic' AND history_start_utc IS NULL AND history_end_utc IS NULL) OR "
            "(history_mode = 'manual' AND history_start_utc IS NOT NULL AND history_end_utc IS NOT NULL "
            "AND history_start_utc < history_end_utc)", name="history_period_valid"),
        CheckConstraint("(evaluation_mode IN ('legacy','after_warmup','now') AND evaluation_start_utc IS NULL) OR "
            "(evaluation_mode = 'custom' AND evaluation_start_utc IS NOT NULL)", name="evaluation_mode_valid"),
        CheckConstraint("(kind = 'general' AND history_k IS NULL AND include_time_of_day = false "
            "AND time_encoding_version IS NULL AND consumed_entity_key IS NULL) OR "
            "(kind = 'entity' AND history_k IS NOT NULL AND history_k BETWEEN 1 AND 4095 AND "
            "include_empty_windows = false AND allow_empty_incomplete = false AND "
            "((include_time_of_day = true AND time_encoding_version IS NOT NULL AND "
            "time_encoding_version = 'quadrant_half_even_1e-6_v1') OR "
            "(include_time_of_day = false AND time_encoding_version IS NULL)) AND "
            "(consumed_entity_key IS NULL OR (consumed_index IS NOT NULL AND "
            "length(consumed_entity_key) = 64)))",
            name="kind_settings_valid"),
        Index("ix_detector_aggregate", "aggregate_id"),
        {"schema": "logs"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True)
    aggregate_id: Mapped[UUID] = mapped_column(ForeignKey("logs.aggregates.id", ondelete="RESTRICT"))
    name: Mapped[str] = mapped_column(Text)
    created_by: Mapped[UUID] = mapped_column()
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    config: Mapped[dict] = mapped_column(JSONB)
    kind: Mapped[str] = mapped_column(Text, server_default="general")
    history_k: Mapped[int | None] = mapped_column(BigInteger)
    include_time_of_day: Mapped[bool] = mapped_column(server_default=false())
    time_encoding_version: Mapped[str | None] = mapped_column(Text)
    config_hash: Mapped[str] = mapped_column(Text)
    feature_keys: Mapped[list] = mapped_column(JSONB)
    feature_names: Mapped[list] = mapped_column(JSONB)
    rule_hash: Mapped[str] = mapped_column(Text)
    state: Mapped[str] = mapped_column(Text)
    reason: Mapped[str | None] = mapped_column(Text)
    revision: Mapped[int] = mapped_column(BigInteger, default=0)
    accelerated: Mapped[bool] = mapped_column(default=False)
    step_seconds: Mapped[int] = mapped_column()
    accelerated_used: Mapped[bool] = mapped_column(default=False)
    allow_empty_incomplete: Mapped[bool] = mapped_column(server_default=false())
    include_empty_windows: Mapped[bool] = mapped_column(server_default=false())
    allow_warmup_gaps: Mapped[bool] = mapped_column(server_default=false())
    history_mode: Mapped[str] = mapped_column(Text, server_default="automatic")
    history_start_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    history_end_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    evaluation_mode: Mapped[str] = mapped_column(Text, server_default="legacy")
    evaluation_start_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    first_start_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    active_attempt_id: Mapped[UUID | None] = mapped_column(ForeignKey(
        "logs.detector_warmups.id", name="fk_detector_active_attempt", use_alter=True,
        deferrable=True, initially="DEFERRED", ondelete="RESTRICT"))
    evaluation_start_index: Mapped[int | None] = mapped_column(BigInteger)
    consumed_index: Mapped[int | None] = mapped_column(BigInteger)
    consumed_entity_key: Mapped[str | None] = mapped_column(Text)
    evaluated_index: Mapped[int | None] = mapped_column(BigInteger)
    checkpoint: Mapped[dict | None] = mapped_column(JSONB)
    checkpoint_header: Mapped[dict | None] = mapped_column(JSONB, deferred=True,
        server_default=FetchedValue(), server_onupdate=FetchedValue())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    execution_state: Mapped[str] = mapped_column(Text, default="created", server_default="created")
    execution_generation: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0")
    start_request_id: Mapped[UUID | None] = mapped_column()
    start_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    execution_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    stopped_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    failure_code: Mapped[str | None] = mapped_column(Text)
    last_failure: Mapped[dict | None] = mapped_column(JSONB)
    last_consumed_projection: Mapped[dict | None] = mapped_column(JSONB)
    last_evaluated_projection: Mapped[dict | None] = mapped_column(JSONB)


class DetectorCoordinator(Base):
    __tablename__ = "detector_coordinator"
    __table_args__ = (CheckConstraint("id = 1 AND generation >= 0", name="singleton_valid"), {"schema": "logs"})
    id: Mapped[int] = mapped_column(primary_key=True)
    generation: Mapped[int] = mapped_column(BigInteger)
    owner_id: Mapped[UUID | None] = mapped_column()
    backend_pid: Mapped[int | None] = mapped_column()
    acquired_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class DetectorRecovery(Base):
    __tablename__ = "detector_recoveries"
    __table_args__ = (
        CheckConstraint("first_index >= 0 AND last_index >= first_index", name="range_valid"),
        CheckConstraint("reason IN ('crash_recovery','manual_resume','aggregate_resume')", name="reason_valid"),
        Index("ix_detector_recovery", "detector_id", "first_index", "last_index"),
        {"schema": "logs"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True)
    detector_id: Mapped[UUID] = mapped_column(ForeignKey("logs.detectors.id", ondelete="RESTRICT"))
    first_index: Mapped[int] = mapped_column(BigInteger)
    last_index: Mapped[int] = mapped_column(BigInteger)
    reason: Mapped[str] = mapped_column(Text)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    coordinator_generation: Mapped[int] = mapped_column(BigInteger)


class DetectorWarmup(Base):
    __tablename__ = "detector_warmups"
    __table_args__ = (
        CheckConstraint("jsonb_typeof(inputs) = 'array'", name="inputs_array"),
        CheckConstraint("status IN ('preparing','prepared','waiting','ready')", name="status_valid"),
        {"schema": "logs"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True)
    detector_id: Mapped[UUID] = mapped_column(ForeignKey("logs.detectors.id", ondelete="RESTRICT"), index=True)
    cutoff: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    plan: Mapped[dict] = mapped_column(JSONB)
    inputs: Mapped[list] = mapped_column(JSONB)
    inputs_hash: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(Text)
    reason: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class DetectorEntityState(Base):
    """Bounded personal history and norms for one observed value of a detector."""

    __tablename__ = "detector_entity_states"
    __table_args__ = (
        CheckConstraint("length(entity_key) = 64", name="entity_key_valid"),
        CheckConstraint("jsonb_typeof(state) = 'object' AND "
            "octet_length(state::text) + "
            "coalesce(octet_length(last_outcome::text), 0) <= 67108864", name="state_size_valid"),
        {"schema": "logs"},
    )
    detector_id: Mapped[UUID] = mapped_column(ForeignKey("logs.detectors.id", ondelete="RESTRICT"), primary_key=True)
    entity_key: Mapped[str] = mapped_column(Text, primary_key=True)
    state: Mapped[dict] = mapped_column(JSONB(none_as_null=True))
    last_outcome: Mapped[dict | None] = mapped_column(JSONB(none_as_null=True))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class DetectorOutcome(Base):
    __tablename__ = "detector_outcomes"
    __table_args__ = (
        Index("uq_detector_outcome_input", "detector_id", "working_point_id", unique=True,
            postgresql_where=text("entity_point_id IS NULL AND working_point_id IS NOT NULL")),
        Index("uq_detector_outcome_entity_point", "detector_id", "entity_point_id", unique=True,
            postgresql_where=text("entity_point_id IS NOT NULL")),
        Index("ix_detector_outcome_window", "detector_id", "window_index"),
        Index("uq_detector_outcome_archive_end", "detector_id", "window_index", unique=True,
            postgresql_where=text("working_point_id IS NULL")),
        Index("ix_outcome_retention_remaining", "working_point_id", "id",
            postgresql_where=text("(data ->> 'compacted')::boolean IS DISTINCT FROM true")),
        CheckConstraint("kind IN ('evaluated','skipped')", name="kind_valid"),
        CheckConstraint("working_point_id IS NOT NULL OR (kind = 'skipped' AND reason IS NOT NULL "
            "AND reason IN ('intentional_archive', 'empty_history_tail'))", name="range_outcome_valid"),
        CheckConstraint("entity_point_id IS NULL OR working_point_id IS NOT NULL",
            name="entity_closure_valid"),
        {"schema": "logs"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True)
    detector_id: Mapped[UUID] = mapped_column(ForeignKey("logs.detectors.id", ondelete="RESTRICT"))
    working_point_id: Mapped[UUID | None] = mapped_column(ForeignKey("logs.aggregate_closures.origin_point_id", ondelete="RESTRICT"))
    entity_point_id: Mapped[UUID | None] = mapped_column(ForeignKey("logs.entity_aggregate_points.id", ondelete="RESTRICT"))
    window_index: Mapped[int] = mapped_column(BigInteger)
    revision: Mapped[int] = mapped_column(BigInteger)
    kind: Mapped[str] = mapped_column(Text)
    reason: Mapped[str | None] = mapped_column(Text)
    data: Mapped[dict] = mapped_column(JSONB)


class Finding(Base):
    __tablename__ = "findings"
    __table_args__ = (
        Index("uq_finding_input", "detector_id", "working_point_id", unique=True,
            postgresql_where=text("entity_point_id IS NULL")),
        Index("uq_finding_entity_point", "detector_id", "entity_point_id", unique=True,
            postgresql_where=text("entity_point_id IS NOT NULL")),
        {"schema": "logs"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True)
    detector_id: Mapped[UUID] = mapped_column()
    working_point_id: Mapped[UUID] = mapped_column(ForeignKey("logs.aggregate_closures.origin_point_id", ondelete="RESTRICT"))
    entity_point_id: Mapped[UUID | None] = mapped_column(ForeignKey("logs.entity_aggregate_points.id", ondelete="RESTRICT"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    late: Mapped[bool] = mapped_column(default=False, server_default=text("false"))
    data: Mapped[dict] = mapped_column(JSONB)
