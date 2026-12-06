"""Bounded materialized telemetry; source event and archive history remain separate."""

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import BigInteger, Boolean, DateTime, ForeignKey, Integer, Text, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from ..db import Base


class SourceTelemetryState(Base):
    __tablename__ = "source_telemetry_state"
    __table_args__ = ({"schema": "app"},)

    source_id: Mapped[UUID] = mapped_column(ForeignKey("app.sources.id", ondelete="CASCADE"),
                                            primary_key=True)
    topic_identity: Mapped[str | None] = mapped_column(Text)
    positions: Mapped[dict[str, int]] = mapped_column(JSONB, nullable=False,
                                                      server_default=text("'{}'::jsonb"))
    counts: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False,
                                                   server_default=text("'{}'::jsonb"))
    measured_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_result_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_ecs_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    current: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False,
                                                    server_default=text("'{}'::jsonb"))
    history_progress: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False,
                                                             server_default=text("'{}'::jsonb"))
    initial_history_state: Mapped[str | None] = mapped_column(Text)
    initial_history_reason: Mapped[str | None] = mapped_column(Text)


class SourceTelemetryMinute(Base):
    __tablename__ = "source_telemetry_minute"
    __table_args__ = ({"schema": "app"},)

    source_id: Mapped[UUID] = mapped_column(ForeignKey("app.sources.id", ondelete="CASCADE"),
                                            primary_key=True)
    bucket: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    values: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)


class SourceTelemetryHour(Base):
    __tablename__ = "source_telemetry_hour"
    __table_args__ = ({"schema": "app"},)

    source_id: Mapped[UUID] = mapped_column(ForeignKey("app.sources.id", ondelete="CASCADE"),
                                            primary_key=True)
    bucket: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    values: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)


class SourceStorageTally(Base):
    __tablename__ = "source_storage_tally"
    __table_args__ = ({"schema": "app"},)

    source_id: Mapped[UUID] = mapped_column(ForeignKey("app.sources.id", ondelete="CASCADE"),
                                            primary_key=True)
    baseline_complete: Mapped[bool] = mapped_column(Boolean, nullable=False,
                                                    server_default=text("true"))
    copied_events: Mapped[int] = mapped_column(BigInteger, nullable=False,
                                               server_default=text("0"))
    released_hot: Mapped[int] = mapped_column(BigInteger, nullable=False,
                                              server_default=text("0"))
    deleted_events: Mapped[int] = mapped_column(BigInteger, nullable=False,
                                                server_default=text("0"))
    deleted_hot: Mapped[int] = mapped_column(BigInteger, nullable=False,
                                             server_default=text("0"))
    logical_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False,
                                               server_default=text("0"))
    archive_file_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False,
                                                    server_default=text("0"))
    active_file_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False,
                                                   server_default=text("0"))
    last_copied_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error_reason: Mapped[str | None] = mapped_column(Text)
    last_read_latency_ms: Mapped[int | None] = mapped_column(Integer)
    last_read_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_read_error_reason: Mapped[str | None] = mapped_column(Text)
