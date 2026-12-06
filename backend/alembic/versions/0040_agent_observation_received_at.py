"""Keep the observation receive time separate from control report activity."""

import sqlalchemy as sa

from alembic import op

revision = "0040_agent_observation_time"
down_revision = "0039_ingest_telemetry_origin"
branch_labels = None
depends_on = None


def upgrade():
    # Legacy report and observation times cannot be separated reliably.
    op.add_column("managed_agents", sa.Column("last_observations_received_at",
                                                sa.DateTime(timezone=True)), schema="app")


def downgrade():
    evidence = op.get_bind().scalar(sa.text("""
        SELECT EXISTS (SELECT 1 FROM app.managed_agents
                       WHERE last_observations_received_at IS NOT NULL)
    """))
    if evidence:
        raise RuntimeError("agent observation receive times must be preserved before downgrade")
    op.drop_column("managed_agents", "last_observations_received_at", schema="app")
