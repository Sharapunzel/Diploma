"""Immutable aggregate definitions and historical snapshots."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from ..db import Base


class Aggregate(Base):
    __tablename__ = "aggregates"
    __table_args__ = (
        CheckConstraint("state IN ('active', 'archived', 'deleted')", name="state_valid"),
        CheckConstraint("(kind = 'general' AND entity_field IS NULL) OR "
            "(kind = 'entity' AND entity_field IS NOT NULL)", name="kind_field_valid"),
        Index("ix_aggregates_kind_created", "kind", "created_at", "id"),
        {"schema": "logs"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True)
    schedule_id: Mapped[UUID] = mapped_column(ForeignKey("logs.aggregate_schedules.id", ondelete="RESTRICT"), unique=True)
    name: Mapped[str] = mapped_column(Text)
    source_identity: Mapped[UUID] = mapped_column()
    source_name: Mapped[str] = mapped_column(Text)
    source_type: Mapped[str] = mapped_column(Text)
    rule: Mapped[dict] = mapped_column(JSONB)
    rule_hash: Mapped[str] = mapped_column(Text)
    original_boundary: Mapped[str] = mapped_column(Text)
    timezone: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    created_by: Mapped[UUID] = mapped_column()
    state: Mapped[str] = mapped_column(Text, server_default=text("'active'"))
    archived_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    deleted_by: Mapped[UUID | None] = mapped_column()
    skipped_ranges: Mapped[list] = mapped_column(JSONB, server_default=text("'[]'::jsonb"))
    request_key: Mapped[str] = mapped_column(Text, unique=True)
    request_hash: Mapped[str] = mapped_column(Text)
    semantic_basis: Mapped[str] = mapped_column(Text)
    execution_mode: Mapped[str] = mapped_column(Text)
    kind: Mapped[str] = mapped_column(Text, server_default=text("'general'"))
    entity_field: Mapped[str | None] = mapped_column(Text)
    last_error: Mapped[str | None] = mapped_column(Text)
    last_error_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class HistoricalAggregatePoint(Base):
    __tablename__ = "historical_aggregate_points"
    __table_args__ = (
        Index("uq_historical_aggregate_window", "aggregate_id", "start_utc", "end_utc", unique=True),
        CheckConstraint("end_utc > start_utc", name="bounds_valid"),
        {"schema": "logs"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=text("gen_random_uuid()"))
    aggregate_id: Mapped[UUID] = mapped_column(ForeignKey("logs.aggregates.id", ondelete="RESTRICT"))
    start_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    end_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    actual_started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    actual_completed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    event_count: Mapped[int] = mapped_column()
    event_time_min: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    event_time_max: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    features: Mapped[list] = mapped_column(JSONB)
    time_basis: Mapped[str] = mapped_column(Text)
    completeness: Mapped[str] = mapped_column(Text)
    completeness_reason: Mapped[str] = mapped_column(Text)
    evidence_refs: Mapped[dict] = mapped_column(JSONB)


class EntityAggregatePoint(Base):
    """One removable result for an observed value of a canonical window."""

    __tablename__ = "entity_aggregate_points"
    __table_args__ = (
        UniqueConstraint("closure_id", "entity_key", name="uq_entity_window_value"),
        Index("ix_entity_point_series", "aggregate_id", "entity_key", "window_index"),
        Index("ix_entity_point_window", "aggregate_id", "window_index"),
        CheckConstraint("value_type IN ('string', 'number', 'boolean')", name="value_type_valid"),
        CheckConstraint("(event_count > 0 AND features IS NOT NULL) OR "
            "(event_count IS NULL AND features IS NULL)", name="payload_valid"),
        {"schema": "logs"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True)
    closure_id: Mapped[UUID] = mapped_column(ForeignKey("logs.aggregate_closures.origin_point_id", ondelete="RESTRICT"))
    aggregate_id: Mapped[UUID] = mapped_column(ForeignKey("logs.aggregates.id", ondelete="RESTRICT"))
    window_index: Mapped[int] = mapped_column(BigInteger)
    entity_key: Mapped[str] = mapped_column(Text)
    value_type: Mapped[str] = mapped_column(Text)
    value_json: Mapped[str] = mapped_column(Text)
    event_count: Mapped[int | None] = mapped_column(BigInteger)
    event_time_min: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    event_time_max: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    features: Mapped[list | None] = mapped_column(JSONB(none_as_null=True))


class AggregateEntity(Base):
    """Durable value identity retained after point payload cleanup."""

    __tablename__ = "aggregate_entities"
    # The primary key starts with aggregate_id. A B-tree index over value_json
    # would reject legitimate long ECS scalars before their window can close.
    __table_args__ = ({"schema": "logs"},)
    aggregate_id: Mapped[UUID] = mapped_column(ForeignKey("logs.aggregates.id", ondelete="RESTRICT"), primary_key=True)
    entity_key: Mapped[str] = mapped_column(Text, primary_key=True)
    value_type: Mapped[str] = mapped_column(Text)
    value_json: Mapped[str] = mapped_column(Text)
