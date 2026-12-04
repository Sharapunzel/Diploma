"""Server-owned HTTPS agents, input drafts, commands, topics and limited samples."""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg

from alembic import op

revision = "0034_managed_agents"
down_revision = "0033_agent_delivery"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "managed_agents",
        sa.Column("id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("host_name", sa.Text()),
        sa.Column("os_kind", sa.Text()),
        sa.Column("connection_id", pg.UUID(as_uuid=True),
                  sa.ForeignKey("app.kafka_connections.id", ondelete="RESTRICT"), nullable=False),
        sa.Column("registration_code_hash", sa.Text(), unique=True),
        sa.Column("registration_expires_at", sa.DateTime(timezone=True)),
        sa.Column("registration_verifier_hash", sa.Text()),
        sa.Column("registration_consumed_at", sa.DateTime(timezone=True)),
        sa.Column("control_secret_hash", sa.Text()),
        sa.Column("ingest_secret_hash", sa.Text()),
        sa.Column("revoked_at", sa.DateTime(timezone=True)),
        sa.Column("desired_revision", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("applied_revision", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("terminal_revision", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("report_seq", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("desired_settings", pg.JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("applied_settings", pg.JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("last_seen_at", sa.DateTime(timezone=True)),
        sa.Column("observations", pg.JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False,
                  server_default=sa.text("CURRENT_TIMESTAMP")),
        schema="app",
    )
    op.create_table(
        "managed_inputs",
        sa.Column("id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("agent_id", pg.UUID(as_uuid=True),
                  sa.ForeignKey("app.managed_agents.id", ondelete="RESTRICT"), nullable=False),
        sa.Column("source_id", pg.UUID(as_uuid=True),
                  sa.ForeignKey("app.sources.id", ondelete="RESTRICT")),
        sa.Column("draft_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("desired_revision", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("applied_revision", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("desired_settings", pg.JSONB(), nullable=False),
        sa.Column("applied_settings", pg.JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("sample_run_id", pg.UUID(as_uuid=True)),
        sa.Column("sample_ready", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("first_started_at", sa.DateTime(timezone=True)),
        sa.Column("state", sa.Text(), nullable=False, server_default="draft"),
        sa.Column("warning", sa.Text()),
        sa.Column("drain_warning", sa.Text()),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False,
                  server_default=sa.text("CURRENT_TIMESTAMP")),
        schema="app",
    )
    op.create_index("uq_managed_input_source", "managed_inputs", ["source_id"],
                    schema="app", unique=True, postgresql_where=sa.text("source_id IS NOT NULL"))
    op.create_table(
        "managed_commands",
        sa.Column("id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("agent_id", pg.UUID(as_uuid=True),
                  sa.ForeignKey("app.managed_agents.id", ondelete="RESTRICT"), nullable=False),
        sa.Column("input_id", pg.UUID(as_uuid=True),
                  sa.ForeignKey("app.managed_inputs.id", ondelete="RESTRICT")),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("payload", pg.JSONB(), nullable=False),
        sa.Column("state", sa.Text(), nullable=False, server_default="pending"),
        sa.Column("outcome", pg.JSONB()),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False,
                  server_default=sa.text("CURRENT_TIMESTAMP")),
        sa.CheckConstraint("state IN ('pending', 'accepted', 'waiting', 'applied', 'failed', 'superseded')",
                           name="state_valid"),
        schema="app",
    )
    op.create_index("uq_managed_command_revision", "managed_commands",
                    ["agent_id", "revision"], schema="app", unique=True)
    op.create_table(
        "managed_topics",
        sa.Column("id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("agent_id", pg.UUID(as_uuid=True),
                  sa.ForeignKey("app.managed_agents.id", ondelete="RESTRICT"), nullable=False),
        sa.Column("source_id", pg.UUID(as_uuid=True),
                  sa.ForeignKey("app.sources.id", ondelete="RESTRICT")),
        sa.Column("name", sa.Text(), nullable=False, unique=True),
        sa.Column("topic_identity", sa.Text()),
        sa.Column("state", sa.Text(), nullable=False, server_default="pending"),
        schema="app",
    )
    op.create_index("uq_managed_topic_source", "managed_topics", ["source_id"],
                    schema="app", unique=True, postgresql_where=sa.text("source_id IS NOT NULL"))
    op.create_table(
        "managed_samples",
        sa.Column("id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("input_id", pg.UUID(as_uuid=True),
                  sa.ForeignKey("app.managed_inputs.id", ondelete="CASCADE"), nullable=False),
        sa.Column("draft_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("sample_run_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("delivery_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("timestamp", sa.Text(), nullable=False),
        sa.Column("log", sa.Text()),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False,
                  server_default=sa.text("CURRENT_TIMESTAMP")),
        sa.UniqueConstraint("input_id", "draft_id", "sample_run_id", "delivery_id",
                            name="uq_managed_sample_delivery"),
        schema="app",
    )
    op.create_index("ix_managed_samples_run", "managed_samples",
                    ["input_id", "draft_id", "sample_run_id"], schema="app")


def downgrade():
    connection = op.get_bind()
    for table in ("managed_samples", "managed_topics", "managed_commands",
                  "managed_inputs", "managed_agents"):
        if connection.execute(sa.text(
                f"SELECT EXISTS (SELECT 1 FROM app.{table})")).scalar_one():
            raise RuntimeError(f"downgrade would discard {table}")
    op.drop_index("ix_managed_samples_run", table_name="managed_samples", schema="app")
    op.drop_table("managed_samples", schema="app")
    op.drop_index("uq_managed_topic_source", table_name="managed_topics", schema="app")
    op.drop_table("managed_topics", schema="app")
    op.drop_index("uq_managed_command_revision", table_name="managed_commands", schema="app")
    op.drop_table("managed_commands", schema="app")
    op.drop_index("uq_managed_input_source", table_name="managed_inputs", schema="app")
    op.drop_table("managed_inputs", schema="app")
    op.drop_table("managed_agents", schema="app")
