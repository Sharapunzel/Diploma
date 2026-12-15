"""Private workspaces. No FK from a published point or a detector to these rows."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import BigInteger, CheckConstraint, DateTime, Float, Text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from ..db import Base


class AggregateRun(Base):
    __tablename__ = "aggregate_runs"
    __table_args__ = (
        CheckConstraint("position >= 0 AND position <= prepared AND elapsed >= 0 AND queued >= 0", name="progress"),
        CheckConstraint("state IN ('queued','paused','complete','failed','discard')", name="state"),
        {"schema": "logs"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True)
    actor: Mapped[UUID | None]
    generation: Mapped[UUID]
    owner: Mapped[UUID | None]
    state: Mapped[str] = mapped_column(Text)
    created: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    touched: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    expires: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    active_from: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    elapsed: Mapped[float] = mapped_column(Float)
    queued: Mapped[float] = mapped_column(Float)
    prepared: Mapped[int] = mapped_column(BigInteger)
    position: Mapped[int] = mapped_column(BigInteger)
    storage_bytes: Mapped[int] = mapped_column(BigInteger)
    request: Mapped[dict] = mapped_column(JSONB)
    proof: Mapped[dict | None] = mapped_column(JSONB)
    result: Mapped[dict | None] = mapped_column(JSONB)
    metrics: Mapped[dict] = mapped_column(JSONB)
    error: Mapped[str | None] = mapped_column(Text)


class AggregateRunEvent(Base):
    __tablename__ = "aggregate_run_events"
    __table_args__ = ({"schema": "logs"},)
    run_id: Mapped[UUID] = mapped_column(primary_key=True)
    generation: Mapped[UUID] = mapped_column(primary_key=True)
    ordinal: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    event_id: Mapped[UUID]
    event_time: Mapped[datetime] = mapped_column(DateTime(timezone=False))
    fingerprint: Mapped[str] = mapped_column(Text)
    ecs_data: Mapped[dict] = mapped_column(JSONB)


class AggregateRunGroup(Base):
    __tablename__ = "aggregate_run_groups"
    __table_args__ = ({"schema": "logs"},)
    run_id: Mapped[UUID] = mapped_column(primary_key=True)
    version: Mapped[UUID] = mapped_column(primary_key=True)
    entity_key: Mapped[str] = mapped_column(Text, primary_key=True)
    data: Mapped[dict] = mapped_column(JSONB)
