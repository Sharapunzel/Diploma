"""Persist user-defined normalizer rule templates."""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB, UUID
from alembic import op

revision = "0041_normalizer_templates"
down_revision = "0040_agent_observation_time"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "normalizer_templates",
        sa.Column("id", UUID(as_uuid=True), primary_key=True, server_default=sa.text("gen_random_uuid()")),
        sa.Column("name", sa.Text(), nullable=False, unique=True),
        sa.Column("description", sa.Text()),
        sa.Column("rule", JSONB(), nullable=False),
        sa.Column("created_by_user_id", UUID(as_uuid=True), sa.ForeignKey("app.users.id", ondelete="SET NULL")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.CheckConstraint("btrim(name) <> ''", name="name_not_blank"),
        sa.CheckConstraint("jsonb_typeof(rule) = 'object'", name="rule_object"),
        schema="app",
    )


def downgrade():
    if op.get_bind().scalar(sa.text("SELECT EXISTS (SELECT 1 FROM app.normalizer_templates)")):
        raise RuntimeError("normalizer templates must be preserved before downgrade")
    op.drop_table("normalizer_templates", schema="app")
