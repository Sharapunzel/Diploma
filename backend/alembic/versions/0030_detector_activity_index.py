"""Index saved outcomes by detector and event window index."""

from alembic import op

revision = "0030_detector_activity_index"
down_revision = "0029_detector_warmup_gaps"
branch_labels = None
depends_on = None


def upgrade():
    op.create_index("ix_detector_outcome_window", "detector_outcomes",
                    ["detector_id", "window_index"], schema="logs")


def downgrade():
    op.drop_index("ix_detector_outcome_window", table_name="detector_outcomes", schema="logs")
