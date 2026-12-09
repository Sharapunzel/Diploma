"""Server-owned identities and lifecycle of HTTPS managed agents."""

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from ..db import Base


class ManagedAgent(Base):
    __tablename__ = "managed_agents"
    __table_args__ = (
        UniqueConstraint("create_idempotency_key", name="uq_managed_agent_create_key"),
        {"schema": "app"},
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    host_name: Mapped[str | None] = mapped_column(Text)
    os_kind: Mapped[str | None] = mapped_column(Text)
    connection_id: Mapped[UUID] = mapped_column(
        ForeignKey("app.kafka_connections.id", ondelete="RESTRICT"), nullable=False
    )
    registration_code_hash: Mapped[str | None] = mapped_column(Text, unique=True)
    registration_code_ciphertext: Mapped[str | None] = mapped_column(Text)
    create_idempotency_key: Mapped[UUID | None] = mapped_column()
    create_idempotency_actor_id: Mapped[UUID | None] = mapped_column()
    registration_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    registration_verifier_hash: Mapped[str | None] = mapped_column(Text)
    registration_consumed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    control_secret_hash: Mapped[str | None] = mapped_column(Text)
    ingest_secret_hash: Mapped[str | None] = mapped_column(Text)
    pending_control_secret_hash: Mapped[str | None] = mapped_column(Text)
    pending_ingest_secret_hash: Mapped[str | None] = mapped_column(Text)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    access_rotation: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    revoke_pending: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("false")
    )
    desired_revision: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    applied_revision: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    terminal_revision: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("0")
    )
    report_seq: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    desired_settings: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, server_default=text("'{}'::jsonb")
    )
    applied_settings: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, server_default=text("'{}'::jsonb")
    )
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_report_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_observations_received_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    observations: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, server_default=text("'{}'::jsonb")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("CURRENT_TIMESTAMP")
    )


class ManagedInput(Base):
    __tablename__ = "managed_inputs"
    __table_args__ = (
        Index(
            "uq_managed_input_source",
            "source_id",
            unique=True,
            postgresql_where=text("source_id IS NOT NULL"),
        ),
        {"schema": "app"},
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    agent_id: Mapped[UUID] = mapped_column(
        ForeignKey("app.managed_agents.id", ondelete="RESTRICT"), nullable=False
    )
    source_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("app.sources.id", ondelete="RESTRICT")
    )
    draft_id: Mapped[UUID] = mapped_column(nullable=False)
    desired_revision: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    applied_revision: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    desired_settings: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    applied_settings: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, server_default=text("'{}'::jsonb")
    )
    sample_run_id: Mapped[UUID | None] = mapped_column()
    sample_ready: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("false")
    )
    first_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    state: Mapped[str] = mapped_column(Text, nullable=False, server_default=text("'draft'"))
    warning: Mapped[str | None] = mapped_column(Text)
    drain_warning: Mapped[str | None] = mapped_column(Text)
    uncertain_delivery_risk_accepted_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    initial_history: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    drain_boundary: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    last_read_boundary: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    last_read_progress_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_delivery_observed_at: Mapped[str | None] = mapped_column(Text)
    last_delivery_received_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("CURRENT_TIMESTAMP")
    )


class ManagedCommand(Base):
    __tablename__ = "managed_commands"
    __table_args__ = (
        Index("uq_managed_command_revision", "agent_id", "revision", unique=True),
        CheckConstraint(
            "state IN ('pending', 'accepted', 'waiting', 'applied', 'failed', 'superseded')",
            name="state_valid",
        ),
        {"schema": "app"},
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    agent_id: Mapped[UUID] = mapped_column(
        ForeignKey("app.managed_agents.id", ondelete="RESTRICT"), nullable=False
    )
    input_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("app.managed_inputs.id", ondelete="RESTRICT")
    )
    revision: Mapped[int] = mapped_column(Integer, nullable=False)
    kind: Mapped[str] = mapped_column(Text, nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    state: Mapped[str] = mapped_column(Text, nullable=False, server_default=text("'pending'"))
    outcome: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("CURRENT_TIMESTAMP")
    )
    updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class ManagedTopic(Base):
    __tablename__ = "managed_topics"
    __table_args__ = (
        Index(
            "uq_managed_topic_source",
            "source_id",
            unique=True,
            postgresql_where=text("source_id IS NOT NULL"),
        ),
        {"schema": "app"},
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    agent_id: Mapped[UUID] = mapped_column(
        ForeignKey("app.managed_agents.id", ondelete="RESTRICT"), nullable=False
    )
    source_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("app.sources.id", ondelete="RESTRICT")
    )
    name: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    topic_identity: Mapped[str | None] = mapped_column(Text)
    state: Mapped[str] = mapped_column(Text, nullable=False, server_default=text("'pending'"))


class ManagedSample(Base):
    __tablename__ = "managed_samples"
    __table_args__ = (
        Index("ix_managed_samples_run", "input_id", "draft_id", "sample_run_id"),
        Index("uq_managed_sample_ordinal", "input_id", "draft_id", "sample_run_id",
              "ordinal", unique=True, postgresql_where=text("ordinal IS NOT NULL")),
        CheckConstraint("ordinal IS NULL OR ordinal BETWEEN 0 AND 99", name="ordinal_valid"),
        UniqueConstraint(
            "input_id",
            "draft_id",
            "sample_run_id",
            "delivery_id",
            name="uq_managed_sample_delivery",
        ),
        {"schema": "app"},
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    input_id: Mapped[UUID] = mapped_column(
        ForeignKey("app.managed_inputs.id", ondelete="CASCADE"), nullable=False
    )
    draft_id: Mapped[UUID] = mapped_column(nullable=False)
    sample_run_id: Mapped[UUID] = mapped_column(nullable=False)
    delivery_id: Mapped[UUID] = mapped_column(nullable=False)
    ordinal: Mapped[int | None] = mapped_column(Integer)
    timestamp: Mapped[str] = mapped_column(Text, nullable=False)
    log: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("CURRENT_TIMESTAMP")
    )


class ManagedIngestUncertain(Base):
    """Work deliveries whose Kafka outcome was not confirmed to the HTTPS caller."""

    __tablename__ = "managed_ingest_uncertain"
    __table_args__ = ({"schema": "app"},)

    input_id: Mapped[UUID] = mapped_column(
        ForeignKey("app.managed_inputs.id", ondelete="RESTRICT"), primary_key=True
    )
    delivery_id: Mapped[UUID] = mapped_column(primary_key=True)
    payload_hash: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("CURRENT_TIMESTAMP")
    )
