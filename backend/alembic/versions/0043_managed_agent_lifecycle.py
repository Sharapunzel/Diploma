"""Keep revoked agents as historical tombstones and durable access rotations."""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

from alembic import op

revision = "0043_managed_agent_lifecycle"
down_revision = "0042_external_ca_pending"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "managed_agents", sa.Column("deleted_at", sa.DateTime(timezone=True)), schema="app"
    )
    op.add_column("managed_agents", sa.Column("access_rotation", JSONB()), schema="app")
    # A previous release could leave an agent waiting for a host-side stop.
    # Close its server credentials at the migration boundary without claiming
    # that the host or any source was paused.
    op.execute(
        sa.text("""UPDATE app.managed_agents SET
        revoked_at = COALESCE(revoked_at, CURRENT_TIMESTAMP),
        revoke_pending = false,
        control_secret_hash = NULL,
        ingest_secret_hash = NULL,
        pending_control_secret_hash = NULL,
        pending_ingest_secret_hash = NULL
        WHERE revoke_pending
    """)
    )


def downgrade():
    connection = op.get_bind()
    if connection.scalar(
        sa.text("""SELECT EXISTS (
        SELECT 1 FROM app.managed_agents
        WHERE deleted_at IS NOT NULL OR access_rotation IS NOT NULL
    )""")
    ):
        raise RuntimeError("managed agent lifecycle state must be preserved")
    op.drop_column("managed_agents", "access_rotation", schema="app")
    op.drop_column("managed_agents", "deleted_at", schema="app")
