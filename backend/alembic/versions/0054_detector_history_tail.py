"""Allow one durable skip for a proven empty historical tail."""

from alembic import op

revision = "0054_detector_history_tail"
down_revision = "0053_aggregate_start"
branch_labels = None
depends_on = None


def _replace(predicate):
    op.drop_constraint("range_outcome_valid", "detector_outcomes", schema="logs", type_="check")
    op.create_check_constraint("range_outcome_valid", "detector_outcomes",
        "working_point_id IS NOT NULL OR (kind = 'skipped' AND reason IS NOT NULL AND "
        + predicate + ")", schema="logs")


def upgrade():
    _replace("reason IN ('intentional_archive', 'empty_history_tail')")


def downgrade():
    op.execute("""DO $$ BEGIN
        IF EXISTS (SELECT FROM logs.detector_outcomes
                   WHERE working_point_id IS NULL AND reason = 'empty_history_tail')
        THEN RAISE EXCEPTION 'confirmed empty detector history ranges exist'; END IF;
    END $$""")
    _replace("reason = 'intentional_archive'")
