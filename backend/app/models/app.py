from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    BigInteger,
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
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.orm import Mapped, mapped_column

from ..db import Base
from .common import TimestampMixin


class Role(TimestampMixin, Base):
    __tablename__ = "roles"
    __table_args__ = (
        CheckConstraint("jsonb_typeof(permissions) = 'array'", name="permissions_array"),
        CheckConstraint("priority >= 0", name="priority_nonnegative"),
        {"schema": "app"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=text("gen_random_uuid()"))
    name: Mapped[str] = mapped_column(Text, unique=True, nullable=False)
    permissions: Mapped[list[str]] = mapped_column(JSONB, nullable=False)
    priority: Mapped[int] = mapped_column(Integer, unique=True, nullable=False)


class User(TimestampMixin, Base):
    __tablename__ = "users"
    __table_args__ = (
        CheckConstraint(
            "(username IS NULL) = (password_hash IS NULL)",
            name="local_credentials_pair",
        ),
        CheckConstraint(
            "(oidc_issuer IS NULL) = (oidc_subject IS NULL)",
            name="oidc_credentials_pair",
        ),
        CheckConstraint(
            "(username IS NOT NULL AND password_hash IS NOT NULL) OR "
            "(oidc_issuer IS NOT NULL AND oidc_subject IS NOT NULL)",
            name="one_login_method",
        ),
        CheckConstraint("username IS NULL OR btrim(username) <> ''", name="username_not_blank"),
        CheckConstraint(
            "password_hash IS NULL OR btrim(password_hash) <> ''",
            name="password_hash_not_blank",
        ),
        CheckConstraint(
            "oidc_issuer IS NULL OR btrim(oidc_issuer) <> ''",
            name="oidc_issuer_not_blank",
        ),
        CheckConstraint(
            "oidc_subject IS NULL OR btrim(oidc_subject) <> ''",
            name="oidc_subject_not_blank",
        ),
        CheckConstraint("btrim(display_name) <> ''", name="display_name_not_blank"),
        Index("ix_users_role_id", "role_id"),
        Index(
            "uq_users_username_lower",
            text("lower(username)"),
            unique=True,
            postgresql_where=text("username IS NOT NULL"),
        ),
        Index(
            "uq_users_oidc_identity",
            "oidc_issuer",
            "oidc_subject",
            unique=True,
            postgresql_where=text("oidc_issuer IS NOT NULL AND oidc_subject IS NOT NULL"),
        ),
        {"schema": "app"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=text("gen_random_uuid()"))
    username: Mapped[str | None] = mapped_column(Text)
    password_hash: Mapped[str | None] = mapped_column(Text)
    oidc_issuer: Mapped[str | None] = mapped_column(Text)
    oidc_subject: Mapped[str | None] = mapped_column(Text)
    email: Mapped[str | None] = mapped_column(Text)
    display_name: Mapped[str] = mapped_column(Text, nullable=False)
    role_id: Mapped[UUID | None] = mapped_column(ForeignKey("app.roles.id", ondelete="SET NULL"))
    role_managed_by_oidc: Mapped[bool] = mapped_column(
        Boolean, server_default=text("false"), nullable=False
    )
    is_active: Mapped[bool] = mapped_column(Boolean, server_default=text("true"), nullable=False)
    last_login_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class OidcRoleMapping(TimestampMixin, Base):
    __tablename__ = "oidc_role_mappings"
    __table_args__ = (
        UniqueConstraint("issuer", "claim_name", "claim_value"),
        Index("ix_oidc_role_mappings_role_id", "role_id"),
        {"schema": "app"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=text("gen_random_uuid()"))
    issuer: Mapped[str] = mapped_column(Text, nullable=False)
    claim_name: Mapped[str] = mapped_column(Text, nullable=False)
    claim_value: Mapped[str] = mapped_column(Text, nullable=False)
    role_id: Mapped[UUID | None] = mapped_column(ForeignKey("app.roles.id", ondelete="SET NULL"))


class AppSetting(TimestampMixin, Base):
    __tablename__ = "app_settings"
    __table_args__ = (
        CheckConstraint("btrim(key) <> ''", name="key_not_blank"),
        CheckConstraint("btrim(category) <> ''", name="category_not_blank"),
        CheckConstraint("version > 0", name="version_positive"),
        Index("ix_app_settings_updated_by_user_id", "updated_by_user_id"),
        {"schema": "app"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=text("gen_random_uuid()"))
    key: Mapped[str] = mapped_column(Text, unique=True, nullable=False)
    value: Mapped[Any] = mapped_column(JSONB, nullable=False)
    category: Mapped[str] = mapped_column(Text, nullable=False)
    version: Mapped[int] = mapped_column(Integer, server_default=text("1"), nullable=False)
    is_public: Mapped[bool] = mapped_column(Boolean, server_default=text("false"), nullable=False)
    updated_by_user_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("app.users.id", ondelete="SET NULL")
    )


class Normalizer(TimestampMixin, Base):
    __tablename__ = "normalizers"
    __table_args__ = (
        CheckConstraint("btrim(name) <> ''", name="name_not_blank"),
        CheckConstraint("version > 0", name="version_positive"),
        CheckConstraint("jsonb_typeof(rule) = 'object'", name="rule_object"),
        Index("ix_normalizers_created_by_user_id", "created_by_user_id"),
        Index("ix_normalizers_updated_by_user_id", "updated_by_user_id"),
        {"schema": "app"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=text("gen_random_uuid()"))
    name: Mapped[str] = mapped_column(Text, unique=True, nullable=False)
    description: Mapped[str | None] = mapped_column(Text)
    rule: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    version: Mapped[int] = mapped_column(Integer, server_default=text("1"), nullable=False)
    created_by_user_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("app.users.id", ondelete="SET NULL")
    )
    updated_by_user_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("app.users.id", ondelete="SET NULL")
    )


class NormalizerTemplate(TimestampMixin, Base):
    __tablename__ = "normalizer_templates"
    __table_args__ = (
        CheckConstraint("btrim(name) <> ''", name="name_not_blank"),
        CheckConstraint("jsonb_typeof(rule) = 'object'", name="rule_object"),
        {"schema": "app"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=text("gen_random_uuid()"))
    name: Mapped[str] = mapped_column(Text, unique=True, nullable=False)
    description: Mapped[str | None] = mapped_column(Text)
    rule: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    created_by_user_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("app.users.id", ondelete="SET NULL")
    )


class NormalizerSplitHistory(Base):
    __tablename__ = "normalizer_split_history"
    __table_args__ = ({"schema": "app"},)

    source_id: Mapped[UUID] = mapped_column(primary_key=True)
    original_normalizer_id: Mapped[UUID] = mapped_column(nullable=False)
    cloned_normalizer_id: Mapped[UUID] = mapped_column(unique=True, nullable=False)
    rule_at_split: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    version_at_split: Mapped[int] = mapped_column(Integer, nullable=False)


class KafkaConnection(TimestampMixin, Base):
    __tablename__ = "kafka_connections"
    __table_args__ = (
        CheckConstraint(
            "cardinality(bootstrap_servers) >= 1 AND "
            "btrim(array_to_string(bootstrap_servers, '')) <> ''",
            name="bootstrap_servers_nonempty",
        ),
        CheckConstraint("btrim(name) <> ''", name="name_not_blank"),
        CheckConstraint("btrim(security_protocol) <> ''", name="security_protocol_not_blank"),
        CheckConstraint("jsonb_typeof(extra_config) = 'object'", name="extra_config_object"),
        Index(
            "uq_kafka_connections_cluster_identity",
            "cluster_identity",
            unique=True,
            postgresql_where=text("cluster_identity IS NOT NULL"),
        ),
        {"schema": "app"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=text("gen_random_uuid()"))
    name: Mapped[str] = mapped_column(Text, unique=True, nullable=False)
    cluster_identity: Mapped[str | None] = mapped_column(Text)
    bootstrap_servers: Mapped[list[str]] = mapped_column(ARRAY(Text), nullable=False)
    security_protocol: Mapped[str] = mapped_column(
        Text, server_default=text("'PLAINTEXT'"), nullable=False
    )
    extra_config: Mapped[dict[str, Any]] = mapped_column(
        JSONB, server_default=text("'{}'::jsonb"), nullable=False
    )


class ExternalConnection(TimestampMixin, Base):
    __tablename__ = "external_connections"
    __table_args__ = (
        CheckConstraint("btrim(name) <> ''", name="name_not_blank"),
        CheckConstraint("btrim(base_url) <> ''", name="base_url_not_blank"),
        CheckConstraint("btrim(username) <> ''", name="username_not_blank"),
        {"schema": "app"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=text("gen_random_uuid()"))
    name: Mapped[str] = mapped_column(Text, unique=True, nullable=False)
    base_url: Mapped[str] = mapped_column(Text, nullable=False)
    username: Mapped[str] = mapped_column(Text, nullable=False)
    encrypted_password: Mapped[str] = mapped_column(Text, nullable=False)
    ca_pem: Mapped[str | None] = mapped_column(Text)
    ca_pending: Mapped[bool] = mapped_column(Boolean, server_default=text("false"), nullable=False)


class Source(TimestampMixin, Base):
    __tablename__ = "sources"
    __table_args__ = (
        Index(
            "uq_sources_current_normalizer",
            "normalizer_id",
            unique=True,
            postgresql_where=text("is_archived = false AND normalizer_id IS NOT NULL"),
        ),
        Index(
            "uq_sources_current_connection_topic",
            "connection_id",
            "topic_name",
            unique=True,
            postgresql_where=text("is_archived = false"),
        ),
        Index(
            "uq_sources_current_topic_identity",
            "connection_id",
            "kafka_topic_identity",
            unique=True,
            postgresql_where=text("is_archived = false AND kafka_topic_identity IS NOT NULL"),
        ),
        CheckConstraint("btrim(name) <> ''", name="name_not_blank"),
        CheckConstraint(
            "removal_state IS NULL OR removal_state IN ('revoking', 'draining', 'archived')",
            name="removal_state_valid",
        ),
        CheckConstraint(
            "(removal_risk_accepted = false AND removal_risk_accepted_at IS NULL "
            "AND removal_risk_accepted_by_user_id IS NULL AND removal_risk_reason IS NULL) "
            "OR (removal_risk_accepted = true AND removal_unknown_checked_at IS NOT NULL "
            "AND removal_risk_accepted_at IS NOT NULL "
            "AND removal_risk_accepted_by_user_id IS NOT NULL "
            "AND removal_risk_reason = 'identity_history_unknown' "
            "AND removal_state = 'archived' AND is_archived = true)",
            name="removal_risk_fields_complete",
        ),
        CheckConstraint(
            "topic_name IS NULL OR btrim(topic_name) <> ''", name="topic_name_not_blank"
        ),
        CheckConstraint(
            "index_name IS NULL OR btrim(index_name) <> ''", name="index_name_not_blank"
        ),
        CheckConstraint(
            "index_pattern IS NULL OR btrim(index_pattern) <> ''", name="index_pattern_not_blank"
        ),
        CheckConstraint(
            "data_stream_name IS NULL OR btrim(data_stream_name) <> ''",
            name="data_stream_name_not_blank",
        ),
        CheckConstraint(
            "data_stream_pattern IS NULL OR btrim(data_stream_pattern) <> ''",
            name="data_stream_pattern_not_blank",
        ),
        CheckConstraint(
            "(source_type = 'kafka' AND (connection_id IS NOT NULL OR is_archived) AND "
            "external_connection_id IS NULL AND topic_name IS NOT NULL AND "
            "target_type IS NULL AND index_name IS NULL AND index_pattern IS NULL AND "
            "data_stream_name IS NULL AND data_stream_pattern IS NULL) OR "
            "(source_type = 'external' AND connection_id IS NULL AND "
            "external_connection_id IS NOT NULL AND target_type IS NOT NULL AND topic_name IS NULL AND "
            "kafka_topic_identity IS NULL AND normalizer_id IS NULL AND "
            "is_archived = false AND ((target_type = 'index' AND index_name IS NOT NULL AND "
            "index_pattern IS NULL AND data_stream_name IS NULL AND data_stream_pattern IS NULL) OR "
            "(target_type = 'index_pattern' AND index_name IS NULL AND index_pattern IS NOT NULL AND "
            "data_stream_name IS NULL AND data_stream_pattern IS NULL) OR "
            "(target_type = 'data_stream' AND index_name IS NULL AND index_pattern IS NULL AND "
            "data_stream_name IS NOT NULL AND data_stream_pattern IS NULL) OR "
            "(target_type = 'data_stream_pattern' AND index_name IS NULL AND index_pattern IS NULL AND "
            "data_stream_name IS NULL AND data_stream_pattern IS NOT NULL)))",
            name="source_type_fields",
        ),
        Index(
            "uq_sources_external_index",
            "external_connection_id",
            "index_name",
            unique=True,
            postgresql_where=text("source_type = 'external' AND index_name IS NOT NULL"),
        ),
        Index(
            "uq_sources_external_pattern",
            "external_connection_id",
            "index_pattern",
            unique=True,
            postgresql_where=text("source_type = 'external' AND index_pattern IS NOT NULL"),
        ),
        Index(
            "uq_sources_external_data_stream",
            "external_connection_id",
            "data_stream_name",
            unique=True,
            postgresql_where=text("source_type = 'external' AND data_stream_name IS NOT NULL"),
        ),
        Index(
            "uq_sources_external_data_stream_pattern",
            "external_connection_id",
            "data_stream_pattern",
            unique=True,
            postgresql_where=text("source_type = 'external' AND data_stream_pattern IS NOT NULL"),
        ),
        Index("ix_sources_connection_id", "connection_id"),
        Index("ix_sources_external_connection_id", "external_connection_id"),
        Index("ix_sources_normalizer_id", "normalizer_id"),
        {"schema": "app"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=text("gen_random_uuid()"))
    name: Mapped[str] = mapped_column(Text, nullable=False)
    description: Mapped[str | None] = mapped_column(Text)
    source_type: Mapped[str] = mapped_column(Text, server_default=text("'kafka'"), nullable=False)
    connection_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("app.kafka_connections.id", ondelete="SET NULL")
    )
    external_connection_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("app.external_connections.id", ondelete="CASCADE")
    )
    index_name: Mapped[str | None] = mapped_column(Text)
    index_pattern: Mapped[str | None] = mapped_column(Text)
    target_type: Mapped[str | None] = mapped_column(Text)
    data_stream_name: Mapped[str | None] = mapped_column(Text)
    data_stream_pattern: Mapped[str | None] = mapped_column(Text)
    normalizer_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("app.normalizers.id", ondelete="SET NULL")
    )
    topic_name: Mapped[str | None] = mapped_column(Text)
    kafka_topic_identity: Mapped[str | None] = mapped_column(Text)
    is_archived: Mapped[bool] = mapped_column(Boolean, server_default=text("false"), nullable=False)
    is_enabled: Mapped[bool] = mapped_column(Boolean, server_default=text("false"), nullable=False)
    origin_connection_name: Mapped[str | None] = mapped_column(Text)
    removal_state: Mapped[str | None] = mapped_column(Text)
    removal_operation_id: Mapped[UUID | None] = mapped_column()
    removal_boundary: Mapped[dict | None] = mapped_column(JSONB)
    removal_warning: Mapped[str | None] = mapped_column(Text)
    removal_unknown_checked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    removal_risk_accepted: Mapped[bool] = mapped_column(
        Boolean, server_default=text("false"), nullable=False
    )
    # Keep the actor ID even if the administrator account is later removed.
    removal_risk_accepted_by_user_id: Mapped[UUID | None] = mapped_column()
    removal_risk_accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    removal_risk_reason: Mapped[str | None] = mapped_column(Text)


class FluentBitAgent(TimestampMixin, Base):
    __tablename__ = "fluentbit_agents"
    __table_args__ = (
        CheckConstraint("btrim(name) <> ''", name="name_not_blank"),
        CheckConstraint(
            "state IN ('provisioning', 'ready', 'error', 'revocation_pending', 'revoked')",
            name="state_valid",
        ),
        CheckConstraint("access_revision > 0", name="access_revision_positive"),
        CheckConstraint("btrim(cluster_identity) <> ''", name="cluster_not_blank"),
        CheckConstraint(
            "state = 'revoked' OR connection_id IS NOT NULL", name="active_has_connection"
        ),
        {"schema": "app"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=text("gen_random_uuid()"))
    name: Mapped[str] = mapped_column(Text, nullable=False)
    description: Mapped[str | None] = mapped_column(Text)
    connection_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("app.kafka_connections.id", ondelete="RESTRICT")
    )
    cluster_identity: Mapped[str] = mapped_column(Text, nullable=False)
    state: Mapped[str] = mapped_column(Text, server_default=text("'provisioning'"), nullable=False)
    access_revision: Mapped[int] = mapped_column(Integer, server_default=text("1"), nullable=False)
    safe_error: Mapped[str | None] = mapped_column(Text)
    pending_credentials_ciphertext: Mapped[str | None] = mapped_column(Text)


class FluentBitAgentTopic(TimestampMixin, Base):
    __tablename__ = "fluentbit_agent_topics"
    __table_args__ = (
        CheckConstraint("btrim(cluster_identity) <> ''", name="cluster_not_blank"),
        CheckConstraint("btrim(topic_name) <> ''", name="topic_not_blank"),
        CheckConstraint(
            "topic_identity IS NULL OR btrim(topic_identity) <> ''", name="topic_identity_not_blank"
        ),
        CheckConstraint(
            "state IN ('pending', 'ready', 'error', 'removal_pending', 'revocation_pending')",
            name="state_valid",
        ),
        CheckConstraint(
            "state <> 'ready' OR topic_identity IS NOT NULL", name="ready_has_identity"
        ),
        UniqueConstraint(
            "cluster_identity", "topic_name", name="uq_agent_topics_cluster_topic_name"
        ),
        Index(
            "uq_agent_topics_physical_topic",
            "cluster_identity",
            "topic_identity",
            unique=True,
            postgresql_where=text("topic_identity IS NOT NULL"),
        ),
        Index("ix_agent_topics_agent_id", "agent_id"),
        {"schema": "app"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=text("gen_random_uuid()"))
    agent_id: Mapped[UUID] = mapped_column(
        ForeignKey("app.fluentbit_agents.id", ondelete="RESTRICT"), nullable=False
    )
    connection_id: Mapped[UUID] = mapped_column(
        ForeignKey("app.kafka_connections.id", ondelete="RESTRICT"), nullable=False
    )
    source_id: Mapped[UUID] = mapped_column(
        ForeignKey("app.sources.id", ondelete="RESTRICT"), nullable=False
    )
    cluster_identity: Mapped[str] = mapped_column(Text, nullable=False)
    topic_name: Mapped[str] = mapped_column(Text, nullable=False)
    topic_identity: Mapped[str | None] = mapped_column(Text)
    state: Mapped[str] = mapped_column(Text, server_default=text("'pending'"), nullable=False)


class KafkaProvisioningOperation(TimestampMixin, Base):
    __tablename__ = "kafka_provisioning_operations"
    __table_args__ = (
        CheckConstraint(
            "kind IN ('register', 'add_topic', 'remove_topic', 'revoke', 'rotate')",
            name="kind_valid",
        ),
        CheckConstraint(
            "state IN ('pending', 'running', 'retry', 'succeeded', 'failed')", name="state_valid"
        ),
        CheckConstraint("attempts >= 0", name="attempts_nonnegative"),
        Index("ix_kafka_provisioning_operations_queue", "state", "updated_at"),
        {"schema": "app"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=text("gen_random_uuid()"))
    agent_id: Mapped[UUID] = mapped_column(
        ForeignKey("app.fluentbit_agents.id", ondelete="RESTRICT"), nullable=False
    )
    kind: Mapped[str] = mapped_column(Text, nullable=False)
    state: Mapped[str] = mapped_column(Text, server_default=text("'pending'"), nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, server_default=text("0"), nullable=False)
    request_key: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    safe_error: Mapped[str | None] = mapped_column(Text)
    owner_token: Mapped[UUID | None] = mapped_column()


class AggregateSchedule(Base):
    __tablename__ = "aggregate_schedules"
    __table_args__ = (
        CheckConstraint("duration_seconds BETWEEN 1 AND 604800", name="duration_valid"),
        CheckConstraint("next_index >= 0", name="next_index_nonnegative"),
        {"schema": "logs"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=text("gen_random_uuid()"))
    # An immutable source identity survives source deletion; no cascade of history.
    source_identity: Mapped[UUID] = mapped_column(nullable=False, index=True)
    anchor_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    duration_seconds: Mapped[int] = mapped_column(Integer, nullable=False)
    next_index: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"))
    semantic_basis: Mapped[str] = mapped_column(Text)
    execution_generation: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0")
    bootstrap_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    online_start_index: Mapped[int | None] = mapped_column(BigInteger)
    started: Mapped[bool] = mapped_column(Boolean, default=True, server_default=text("true"))
    paused: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    active_cleanup_id: Mapped[UUID | None] = mapped_column()
    scan_after: Mapped[UUID | None] = mapped_column()
    scan_cycle: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0")
    turn: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    last_execution: Mapped[dict | None] = mapped_column(JSONB)


class WorkingWindowPoint(Base):
    __tablename__ = "working_window_points"
    __table_args__ = (
        CheckConstraint("window_index >= 0", name="index_nonnegative"),
        CheckConstraint("end_utc > start_utc AND scheduled_at = end_utc", name="bounds_valid"),
        CheckConstraint("actual_started_at >= scheduled_at", name="start_not_early"),
        CheckConstraint("actual_completed_at >= actual_started_at", name="completion_valid"),
        CheckConstraint("event_count >= 0", name="count_nonnegative"),
        CheckConstraint(
            "completeness IN ('complete', 'unknown', 'interrupted')", name="completeness_valid"
        ),
        CheckConstraint(
            "(calculation_status='computed' AND calculation_reason IS NULL) OR "
            "(calculation_status='uncomputed' AND calculation_reason IS NOT NULL AND calculation_reason='execution_budget_exceeded')",
            name="calculation_valid",
        ),
        CheckConstraint(
            "(calculation_status='computed' AND event_count IS NOT NULL AND completeness IS NOT NULL "
            "AND completeness_reason IS NOT NULL AND evidence_refs IS NOT NULL AND evidence_refs <> 'null'::jsonb) OR "
            "(calculation_status='uncomputed' AND event_count IS NULL AND event_time_min IS NULL AND event_time_max IS NULL "
            "AND features IS NULL AND completeness IS NULL AND completeness_reason IS NULL AND evidence_refs IS NULL)",
            name="calculation_payload_valid",
        ),
        Index("uq_working_window_schedule_index", "schedule_id", "window_index", unique=True),
        {"schema": "logs"},
    )
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=text("gen_random_uuid()"))
    schedule_id: Mapped[UUID] = mapped_column(
        ForeignKey("logs.aggregate_schedules.id", ondelete="RESTRICT"), nullable=False
    )
    window_index: Mapped[int] = mapped_column(BigInteger, nullable=False)
    start_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    end_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    scheduled_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    actual_started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    actual_completed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    event_count: Mapped[int | None] = mapped_column(BigInteger)
    event_time_min: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    event_time_max: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completeness: Mapped[str | None] = mapped_column(Text)
    completeness_reason: Mapped[str | None] = mapped_column(Text)
    evidence_refs: Mapped[dict | None] = mapped_column(JSONB(none_as_null=True))
    features: Mapped[list | None] = mapped_column(JSONB(none_as_null=True))
    time_basis: Mapped[str] = mapped_column(Text)
    calculation_status: Mapped[str] = mapped_column(
        Text, default="computed", server_default="computed"
    )
    calculation_reason: Mapped[str | None] = mapped_column(Text)
