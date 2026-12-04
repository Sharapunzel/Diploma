"""Allow an optional description on a managed source."""

import sqlalchemy as sa

from alembic import op

revision = "0037_managed_source_description"
down_revision = "0036_split_shared_normalizers"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("sources", sa.Column("description", sa.Text(), nullable=True), schema="app")


def downgrade():
    connection = op.get_bind()
    if connection.execute(sa.text(
            "SELECT EXISTS (SELECT 1 FROM app.sources WHERE description IS NOT NULL)"
    )).scalar_one():
        raise RuntimeError("source descriptions exist; manual rollback required")
    op.drop_column("sources", "description", schema="app")
