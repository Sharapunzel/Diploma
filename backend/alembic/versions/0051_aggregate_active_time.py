"""Allow the active execution budget of windows up to one week."""

from alembic import op

revision = "0051_aggregate_active_time"
down_revision = "0050_entity_detectors"
branch_labels = None
depends_on = None


def _limit(seconds):
    table = "aggregate_window_attempts"
    op.drop_constraint("budget_valid", table, schema="logs", type_="check")
    op.create_check_constraint("budget_valid", table,
        f"window_index >= 0 AND hard_budget_seconds > 0 AND hard_budget_seconds <= {seconds}",
        schema="logs")


def upgrade():
    _limit(86400)


def downgrade():
    # Refuse downgrade with a longer active attempt instead of truncating it.
    _limit(30)
