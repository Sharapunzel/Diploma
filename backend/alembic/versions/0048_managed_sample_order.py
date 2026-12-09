"""Preserve the order emitted by a bounded managed input sample."""

import sqlalchemy as sa

from alembic import op

revision = "0048_managed_sample_order"
down_revision = "0047_managed_create_key"
branch_labels = None
depends_on = None


def upgrade():
    # Older samples cannot be reconstructed from their identical created_at
    # values. They remain readable, while every new run supplies an ordinal.
    op.add_column("managed_samples", sa.Column("ordinal", sa.Integer()), schema="app")
    op.create_check_constraint(
        "ordinal_valid",
        "managed_samples",
        "ordinal IS NULL OR ordinal BETWEEN 0 AND 99",
        schema="app",
    )
    op.create_index(
        "uq_managed_sample_ordinal",
        "managed_samples",
        ["input_id", "draft_id", "sample_run_id", "ordinal"],
        unique=True,
        schema="app",
        postgresql_where=sa.text("ordinal IS NOT NULL"),
    )


def downgrade():
    op.drop_index("uq_managed_sample_ordinal", table_name="managed_samples", schema="app")
    op.drop_constraint("ordinal_valid", "managed_samples", schema="app", type_="check")
    op.drop_column("managed_samples", "ordinal", schema="app")
