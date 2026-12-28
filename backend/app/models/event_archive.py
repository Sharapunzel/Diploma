"""Catalog and durable deletion state for immutable ECS archive parts."""

from datetime import date, datetime
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    Date,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column

from ..db import Base


class EventArchivePart(Base):
    __tablename__ = "event_archive_parts"
    __table_args__ = (
        Index("ix_event_archive_parts_source_time", "source_identity", "min_event_time", "max_event_time",
              postgresql_where=text("retired_at IS NULL")),
        {"schema": "logs"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True)
    source_identity: Mapped[UUID] = mapped_column(nullable=False)
    event_day: Mapped[date | None] = mapped_column(Date)
    relative_path: Mapped[str] = mapped_column(Text, unique=True, nullable=False)
    format_version: Mapped[int] = mapped_column(Integer, nullable=False)
    event_count: Mapped[int] = mapped_column(Integer, nullable=False)
    min_event_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    max_event_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    uncompressed_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    file_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    index_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    file_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    sealed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    retired_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    retired_by_operation_id: Mapped[UUID | None] = mapped_column()


class EventArchiveFrame(Base):
    __tablename__ = "event_archive_frames"
    __table_args__ = ({"schema": "logs"},)
    part_id: Mapped[UUID] = mapped_column(ForeignKey("logs.event_archive_parts.id", ondelete="CASCADE"), primary_key=True)
    ordinal: Mapped[int] = mapped_column(Integer, primary_key=True)
    file_offset: Mapped[int] = mapped_column(BigInteger, nullable=False)
    compressed_bytes: Mapped[int] = mapped_column(Integer, nullable=False)
    uncompressed_bytes: Mapped[int] = mapped_column(Integer, nullable=False)
    event_count: Mapped[int] = mapped_column(Integer, nullable=False)
    min_event_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    max_event_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    raw_sha256: Mapped[str] = mapped_column(String(64), nullable=False)


class EventArchiveEvent(Base):
    __tablename__ = "event_archive_events"
    __table_args__ = (
        ForeignKeyConstraint(["part_id", "frame_ordinal"],
                             ["logs.event_archive_frames.part_id", "logs.event_archive_frames.ordinal"]),
        Index("ix_event_archive_events_source_time", "source_identity", "event_time", "event_id"),
        Index("ix_event_archive_history_uuid", "source_identity", "event_id",
              postgresql_include=["event_time", "backend_processed_at", "kafka_partition", "kafka_offset",
                                  "created_at"]),
        Index("ix_event_archive_processed_record", "processed_record_id"),
        Index("ix_event_archive_events_source_processed", "source_identity",
              "backend_processed_at", "event_id"),
        Index("ix_event_archive_events_part", "part_id"),
        {"schema": "logs"},
    )
    event_id: Mapped[UUID] = mapped_column(primary_key=True)
    source_identity: Mapped[UUID] = mapped_column(nullable=False)
    part_id: Mapped[UUID] = mapped_column(ForeignKey("logs.event_archive_parts.id", ondelete="RESTRICT"), nullable=False)
    frame_ordinal: Mapped[int] = mapped_column(Integer, nullable=False)
    event_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    serialized_bytes: Mapped[int] = mapped_column(Integer, nullable=False)
    source_id: Mapped[UUID | None] = mapped_column()
    connection_id: Mapped[UUID | None] = mapped_column()
    normalizer_id: Mapped[UUID | None] = mapped_column()
    processed_record_id: Mapped[UUID | None] = mapped_column()
    kafka_topic: Mapped[str | None] = mapped_column(Text)
    kafka_partition: Mapped[int | None] = mapped_column(Integer)
    kafka_offset: Mapped[int | None] = mapped_column(BigInteger)
    backend_processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    fluent_bit_collected_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    event_time_reason: Mapped[str | None] = mapped_column(Text)


class EventArchiveFailure(Base):
    __tablename__ = "event_archive_failures"
    __table_args__ = ({"schema": "logs"},)
    event_id: Mapped[UUID] = mapped_column(primary_key=True)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    reported_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False,
                                                  server_default=text("clock_timestamp()"))


class EventArchiveEpoch(Base):
    __tablename__ = "event_archive_epoch"
    __table_args__ = ({"schema": "logs"},)
    source_identity: Mapped[UUID] = mapped_column(primary_key=True)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default="0")


class EventArchiveDeletion(Base):
    __tablename__ = "event_archive_deletions"
    __table_args__ = (UniqueConstraint("actor_id", "idempotency_key", name="uq_archive_deletion_actor_key"),
                      {"schema": "logs"})
    id: Mapped[UUID] = mapped_column(primary_key=True)
    actor_id: Mapped[UUID] = mapped_column(nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(128), nullable=False)
    source_identity: Mapped[UUID] = mapped_column(nullable=False)
    event_from: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    event_to: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    selection_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    selected_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    selected_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    deleted_hot_count: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default="0")
    freed_file_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default="0")
    failure_code: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False,
                                                 server_default=text("clock_timestamp()"))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class EventArchiveDeletionMember(Base):
    __tablename__ = "event_archive_deletion_members"
    __table_args__ = ({"schema": "logs"},)
    operation_id: Mapped[UUID] = mapped_column(ForeignKey("logs.event_archive_deletions.id", ondelete="CASCADE"), primary_key=True)
    event_id: Mapped[UUID] = mapped_column(primary_key=True)
    event_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class EventArchiveTombstone(Base):
    __tablename__ = "event_archive_tombstones"
    __table_args__ = (Index("ix_event_archive_tombstones_source_time", "source_identity", "event_time"),
                      {"schema": "logs"})
    event_id: Mapped[UUID] = mapped_column(primary_key=True)
    source_identity: Mapped[UUID] = mapped_column(nullable=False)
    event_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    operation_id: Mapped[UUID | None] = mapped_column(ForeignKey("logs.event_archive_deletions.id"))
    deleted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False,
                                                server_default=text("clock_timestamp()"))
