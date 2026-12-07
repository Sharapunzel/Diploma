"""Persist incomplete external CA updates."""

import sqlalchemy as sa
from alembic import op

revision = "0042_external_ca_pending"
down_revision = "0041_normalizer_templates"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "external_connections",
        sa.Column("ca_pending", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        schema="app",
    )


def downgrade():
    if op.get_bind().scalar(sa.text("SELECT EXISTS (SELECT 1 FROM app.external_connections WHERE ca_pending)")):
        raise RuntimeError("finish pending CA updates before downgrade")
    op.drop_column("external_connections", "ca_pending", schema="app")
