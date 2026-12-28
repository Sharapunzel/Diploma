"""Derived delivery evidence, aggregate coverage and durable detector replay."""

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
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from ..db import Base


class SourceHistory(Base):
    __tablename__ = "source_history"
    __table_args__ = (
        CheckConstraint("version >= 0", name="version_valid"),
        {"schema": "logs"},
    )
    source_id: Mapped[UUID] = mapped_column(primary_key=True)
    version: Mapped[int] = mapped_column(BigInteger)
    initialized: Mapped[bool] = mapped_column()


class HistoryRange(Base):
    """High UUID byte partitions the current set, independent of delivery order."""
    __tablename__ = "history_ranges"
    __table_args__ = (
        CheckConstraint("bucket BETWEEN 0 AND 255 AND version >= 0 AND event_count >= 0 "
                        "AND exception_count >= 0 AND group_count >= 0", name="range_valid"),
        {"schema": "logs"},
    )
    source_id: Mapped[UUID] = mapped_column(primary_key=True)
    bucket: Mapped[int] = mapped_column(primary_key=True)
    version: Mapped[int] = mapped_column(BigInteger)
    built_version: Mapped[int | None] = mapped_column(BigInteger)
    event_count: Mapped[int] = mapped_column(BigInteger, server_default="0")
    group_count: Mapped[int] = mapped_column(BigInteger, server_default="0")
    exception_count: Mapped[int] = mapped_column(BigInteger, server_default="0")
    visible_from: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class DeliverySummary(Base):
    __tablename__ = "delivery_summaries"
    __table_args__ = (
        CheckConstraint("event_count > 0 AND first_offset <= last_offset AND "
                        "load_start <= load_end AND first_event <= last_event", name="bounds_valid"),
        {"schema": "logs"},
    )
    source_id: Mapped[UUID] = mapped_column(primary_key=True)
    bucket: Mapped[int] = mapped_column(primary_key=True)
    connection_id: Mapped[UUID] = mapped_column(primary_key=True)
    topic: Mapped[str] = mapped_column(Text, primary_key=True)
    # A missing legacy generation is distinct from an explicitly empty generation.
    legacy: Mapped[bool] = mapped_column(primary_key=True)
    generation: Mapped[str] = mapped_column(Text, primary_key=True)
    partition: Mapped[int] = mapped_column(primary_key=True)
    version: Mapped[int] = mapped_column(BigInteger)
    first_event: Mapped[datetime] = mapped_column(DateTime(timezone=False))
    last_event: Mapped[datetime] = mapped_column(DateTime(timezone=False))
    load_start: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    load_end: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    first_offset: Mapped[int] = mapped_column(BigInteger)
    last_offset: Mapped[int] = mapped_column(BigInteger)
    event_count: Mapped[int] = mapped_column(BigInteger)


class DeliveryException(Base):
    __tablename__ = "delivery_exceptions"
    __table_args__ = (Index("ix_delivery_exception_load", "source_id", "loaded_at"),
                      {"schema": "logs"})
    source_id: Mapped[UUID] = mapped_column(primary_key=True)
    bucket: Mapped[int] = mapped_column(primary_key=True)
    event_id: Mapped[UUID] = mapped_column(primary_key=True)
    loaded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    reason: Mapped[str] = mapped_column(Text)
    version: Mapped[int] = mapped_column(BigInteger)


class AggregateCoverage(Base):
    __tablename__ = "aggregate_coverage"
    __table_args__ = (
        CheckConstraint("bucket BETWEEN 0 AND 255 AND version >= 0", name="coverage_valid"),
        {"schema": "logs"},
    )
    aggregate_id: Mapped[UUID] = mapped_column(ForeignKey("logs.aggregates.id", ondelete="CASCADE"),
                                              primary_key=True)
    bucket: Mapped[int] = mapped_column(primary_key=True)
    version: Mapped[int] = mapped_column(BigInteger)
    execution_generation: Mapped[int] = mapped_column(BigInteger)
    reference_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    complete: Mapped[bool] = mapped_column()


class DetectorReplay(Base):
    __tablename__ = "detector_replay"
    __table_args__ = (
        CheckConstraint("sequence >= snapshot_sequence AND snapshot_sequence >= 0 "
                        "AND evaluations >= 0 AND revision >= 0", name="sequence_valid"),
        {"schema": "logs"},
    )
    detector_id: Mapped[UUID] = mapped_column(ForeignKey("logs.detectors.id", ondelete="CASCADE"),
                                             primary_key=True)
    sequence: Mapped[int] = mapped_column(BigInteger)
    snapshot_sequence: Mapped[int] = mapped_column(BigInteger)
    evaluations: Mapped[int] = mapped_column(BigInteger)
    revision: Mapped[int] = mapped_column(BigInteger)
    position: Mapped[dict] = mapped_column(JSONB)
    checksum: Mapped[str] = mapped_column(Text)


class DetectorFullState(Base):
    __tablename__ = "detector_full_states"
    __table_args__ = (
        CheckConstraint("sequence >= 0 AND revision >= 0 AND evaluations >= 0", name="snapshot_valid"),
        {"schema": "logs"},
    )
    detector_id: Mapped[UUID] = mapped_column(ForeignKey("logs.detectors.id", ondelete="CASCADE"),
                                             primary_key=True)
    sequence: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    revision: Mapped[int] = mapped_column(BigInteger)
    evaluations: Mapped[int] = mapped_column(BigInteger)
    position: Mapped[dict] = mapped_column(JSONB)
    checkpoint: Mapped[dict] = mapped_column(JSONB)
    checksum: Mapped[str] = mapped_column(Text)


class DetectorTransition(Base):
    __tablename__ = "detector_transitions"
    __table_args__ = (
        CheckConstraint("sequence > snapshot_sequence AND snapshot_sequence >= 0 AND "
                        "revision > previous_revision AND format_version > 0", name="order_valid"),
        UniqueConstraint("detector_id", "revision"),
        {"schema": "logs"},
    )
    detector_id: Mapped[UUID] = mapped_column(ForeignKey("logs.detectors.id", ondelete="CASCADE"),
                                             primary_key=True)
    sequence: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    snapshot_sequence: Mapped[int] = mapped_column(BigInteger)
    format_version: Mapped[int] = mapped_column()
    previous_revision: Mapped[int] = mapped_column(BigInteger)
    revision: Mapped[int] = mapped_column(BigInteger)
    payload: Mapped[dict] = mapped_column(JSONB)
    checksum: Mapped[str] = mapped_column(Text)
