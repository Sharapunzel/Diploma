"""Persist work delivery IDs with an uncertain Kafka acknowledgement."""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg

from alembic import op

revision = "0038_managed_ingest_uncertain"
down_revision = "0037_managed_source_description"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("managed_agents", sa.Column("revoke_pending", sa.Boolean(),
                                                server_default=sa.text("false"), nullable=False),
                  schema="app")
    op.create_table(
        "managed_ingest_uncertain",
        sa.Column("input_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("delivery_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("payload_hash", sa.Text(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True),
                  server_default=sa.text("CURRENT_TIMESTAMP"), nullable=False),
        sa.PrimaryKeyConstraint("input_id", "delivery_id"),
        sa.ForeignKeyConstraint(["input_id"], ["app.managed_inputs.id"], ondelete="RESTRICT"),
        schema="app",
    )


def downgrade():
    connection = op.get_bind()
    if connection.execute(sa.text(
            "SELECT EXISTS (SELECT 1 FROM app.managed_ingest_uncertain)"
    )).scalar_one():
        raise RuntimeError("uncertain work deliveries exist; manual rollback required")
    if connection.execute(sa.text(
            "SELECT EXISTS (SELECT 1 FROM app.managed_agents WHERE revoke_pending)"
    )).scalar_one():
        raise RuntimeError("agent revocation is pending; manual rollback required")
    op.drop_table("managed_ingest_uncertain", schema="app")
    op.drop_column("managed_agents", "revoke_pending", schema="app")
