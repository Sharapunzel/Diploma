"""Preserve existing schedules when introducing explicit first start."""

import sqlalchemy as sa

from alembic import op

revision = "0053_aggregate_start"
down_revision = "0052_aggregate_runs"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("aggregate_schedules", sa.Column("started", sa.Boolean,
                  nullable=False, server_default=sa.true()), schema="logs")


def downgrade():
    op.execute("""DO $$ BEGIN
        IF EXISTS (SELECT FROM logs.aggregate_schedules WHERE NOT started)
        THEN RAISE EXCEPTION 'unstarted aggregate schedules'; END IF;
    END $$""")
    op.drop_column("aggregate_schedules", "started", schema="logs")
