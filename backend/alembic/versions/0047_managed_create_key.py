"""Make managed agent creation recoverable after a lost HTTP response."""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import UUID

from alembic import op

revision = "0047_managed_create_key"
down_revision = "0046_legacy_source_risk"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "managed_agents", sa.Column("create_idempotency_key", UUID(as_uuid=True)), schema="app"
    )
    op.add_column(
        "managed_agents", sa.Column("create_idempotency_actor_id", UUID(as_uuid=True)), schema="app"
    )
    op.add_column(
        "managed_agents", sa.Column("registration_code_ciphertext", sa.Text()), schema="app"
    )
    op.create_unique_constraint(
        "uq_managed_agent_create_key", "managed_agents", ["create_idempotency_key"], schema="app"
    )


def downgrade():
    if op.get_bind().scalar(sa.text(
        "SELECT EXISTS (SELECT 1 FROM app.managed_agents WHERE create_idempotency_key IS NOT NULL)"
    )):
        raise RuntimeError("managed agent creation keys must be preserved")
    op.drop_constraint("uq_managed_agent_create_key", "managed_agents", schema="app")
    for column in (
        "registration_code_ciphertext",
        "create_idempotency_actor_id",
        "create_idempotency_key",
    ):
        op.drop_column("managed_agents", column, schema="app")
