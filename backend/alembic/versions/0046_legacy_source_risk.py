"""Record an explicit, attributable legacy removal with unproven backlog."""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import UUID

from alembic import op

revision = "0046_legacy_source_risk"
down_revision = "0045_managed_delivery_risk"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "sources",
        sa.Column("removal_unknown_checked_at", sa.DateTime(timezone=True)),
        schema="app",
    )
    op.add_column(
        "sources",
        sa.Column(
            "removal_risk_accepted", sa.Boolean(), nullable=False, server_default=sa.text("false")
        ),
        schema="app",
    )
    op.add_column(
        "sources",
        sa.Column("removal_risk_accepted_by_user_id", UUID()),
        schema="app",
    )
    op.add_column(
        "sources",
        sa.Column("removal_risk_accepted_at", sa.DateTime(timezone=True)),
        schema="app",
    )
    op.add_column("sources", sa.Column("removal_risk_reason", sa.Text()), schema="app")
    op.create_check_constraint(
        "removal_risk_fields_complete",
        "sources",
        """(removal_risk_accepted = false AND removal_risk_accepted_at IS NULL
             AND removal_risk_accepted_by_user_id IS NULL AND removal_risk_reason IS NULL)
           OR (removal_risk_accepted = true AND removal_unknown_checked_at IS NOT NULL
             AND removal_risk_accepted_at IS NOT NULL
             AND removal_risk_accepted_by_user_id IS NOT NULL
             AND removal_risk_reason = 'identity_history_unknown'
             AND removal_state = 'archived' AND is_archived = true)""",
        schema="app",
    )


def downgrade():
    if op.get_bind().scalar(
        sa.text("""SELECT EXISTS(
        SELECT 1 FROM app.sources WHERE removal_unknown_checked_at IS NOT NULL
        OR removal_risk_accepted = true)""")
    ):
        raise RuntimeError("legacy removal attempt and risk decisions must be preserved")
    op.drop_constraint("removal_risk_fields_complete", "sources", schema="app", type_="check")
    for column in (
        "removal_risk_reason",
        "removal_risk_accepted_at",
        "removal_risk_accepted_by_user_id",
        "removal_risk_accepted",
        "removal_unknown_checked_at",
    ):
        op.drop_column("sources", column, schema="app")
