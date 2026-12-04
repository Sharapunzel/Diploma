"""Allow both credential generations until the agent confirms replacement."""

import sqlalchemy as sa

from alembic import op

revision = "0035_managed_secret_rotation"
down_revision = "0034_managed_agents"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("managed_agents", sa.Column("pending_control_secret_hash", sa.Text()), schema="app")
    op.add_column("managed_agents", sa.Column("pending_ingest_secret_hash", sa.Text()), schema="app")


def downgrade():
    connection = op.get_bind()
    if connection.execute(sa.text("""
        SELECT EXISTS (SELECT 1 FROM app.managed_agents
                       WHERE pending_control_secret_hash IS NOT NULL
                          OR pending_ingest_secret_hash IS NOT NULL)
    """)).scalar_one():
        raise RuntimeError("downgrade would discard pending managed credentials")
    if connection.execute(sa.text("""
        SELECT EXISTS (SELECT 1 FROM app.managed_commands
                       WHERE kind = 'replace_credentials'
                         AND state IN ('pending', 'accepted', 'waiting'))
    """)).scalar_one():
        raise RuntimeError("downgrade would discard credential commands")
    op.drop_column("managed_agents", "pending_ingest_secret_hash", schema="app")
    op.drop_column("managed_agents", "pending_control_secret_hash", schema="app")
