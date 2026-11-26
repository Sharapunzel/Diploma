"""Enable automatic cleanup for existing aggregates; new aggregates opt in."""

import sqlalchemy as sa

from alembic import op

revision = "0027_auto_cleanup_setting"
down_revision = "0026_detector_history"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("aggregate_retention_state", sa.Column(
        "enabled", sa.Boolean(), nullable=False, server_default=sa.true()), schema="logs")
    op.alter_column("aggregate_retention_state", "enabled",
                    server_default=sa.false(), schema="logs")


def downgrade():
    op.execute("LOCK TABLE logs.aggregate_retention_state IN ACCESS EXCLUSIVE MODE")
    op.execute("""DO $$ BEGIN
        IF EXISTS (SELECT 1 FROM logs.aggregate_retention_state WHERE NOT enabled) THEN
          RAISE EXCEPTION 'downgrade would discard disabled automatic cleanup settings';
        END IF;
      END $$""")
    op.drop_column("aggregate_retention_state", "enabled", schema="logs")
