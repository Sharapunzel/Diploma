"""Keep the explicit uncertain-delivery decision separate from Tail warnings."""

import sqlalchemy as sa

from alembic import op

revision = "0045_managed_delivery_risk"
down_revision = "0044_legacy_source_removal"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "managed_inputs",
        sa.Column("uncertain_delivery_risk_accepted_at", sa.DateTime(timezone=True)),
        schema="app",
    )
    # Preserve decisions made by the preceding uncommitted implementation.
    # The overwritten Tail warning cannot be reconstructed from that value.
    op.execute(
        sa.text("""UPDATE app.managed_inputs
        SET uncertain_delivery_risk_accepted_at = CURRENT_TIMESTAMP,
            warning = NULL
        WHERE warning = 'accept_unconfirmed_delivery_risk'""")
    )


def downgrade():
    if op.get_bind().scalar(
        sa.text("""SELECT EXISTS(
        SELECT 1 FROM app.managed_inputs
        WHERE uncertain_delivery_risk_accepted_at IS NOT NULL)""")
    ):
        raise RuntimeError("managed delivery risk decisions must be preserved")
    op.drop_column("managed_inputs", "uncertain_delivery_risk_accepted_at", schema="app")
