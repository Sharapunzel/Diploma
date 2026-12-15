"""Durable private input generations, progress and paged entity results."""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

from alembic import op

revision = "0052_aggregate_runs"
down_revision = "0051_aggregate_active_time"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table("aggregate_runs",
        sa.Column("id", sa.UUID, primary_key=True),
        sa.Column("actor", sa.UUID),
        sa.Column("generation", sa.UUID, nullable=False),
        sa.Column("owner", sa.UUID),
        sa.Column("state", sa.Text, nullable=False),
        sa.Column("created", sa.DateTime(timezone=True), nullable=False),
        sa.Column("touched", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires", sa.DateTime(timezone=True)),
        sa.Column("active_from", sa.DateTime(timezone=True)),
        sa.Column("elapsed", sa.Float, nullable=False),
        sa.Column("queued", sa.Float, nullable=False),
        sa.Column("prepared", sa.BigInteger, nullable=False),
        sa.Column("position", sa.BigInteger, nullable=False),
        sa.Column("storage_bytes", sa.BigInteger, nullable=False),
        sa.Column("request", JSONB, nullable=False),
        sa.Column("proof", JSONB),
        sa.Column("result", JSONB),
        sa.Column("metrics", JSONB, nullable=False),
        sa.Column("error", sa.Text),
        sa.CheckConstraint("position >= 0 AND position <= prepared AND elapsed >= 0 AND queued >= 0", name="progress"),
        sa.CheckConstraint("state IN ('queued','paused','complete','failed','discard')", name="state"),
        schema="logs")
    op.create_table("aggregate_run_events",
        sa.Column("run_id", sa.UUID, primary_key=True),
        sa.Column("generation", sa.UUID, primary_key=True),
        sa.Column("ordinal", sa.BigInteger, primary_key=True),
        sa.Column("event_id", sa.UUID, nullable=False),
        sa.Column("event_time", sa.DateTime, nullable=False),
        sa.Column("fingerprint", sa.Text, nullable=False),
        sa.Column("ecs_data", JSONB, nullable=False), schema="logs")
    op.create_table("aggregate_run_groups",
        sa.Column("run_id", sa.UUID, primary_key=True),
        sa.Column("version", sa.UUID, primary_key=True),
        sa.Column("entity_key", sa.Text, primary_key=True),
        sa.Column("data", JSONB, nullable=False), schema="logs")


def downgrade():
    op.execute("""DO $$ BEGIN
        IF EXISTS (SELECT FROM logs.aggregate_runs WHERE state <> 'discard')
        THEN RAISE EXCEPTION 'unfinished aggregate workspaces'; END IF;
    END $$""")
    for name in ("aggregate_run_groups", "aggregate_run_events", "aggregate_runs"):
        op.drop_table(name, schema="logs")
