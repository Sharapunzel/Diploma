"""Canonical windows with separate typed entity points and permanent membership."""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

from alembic import op

revision = "0049_entity_aggregates"
down_revision = "0048_managed_sample_order"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("aggregates", sa.Column("kind", sa.Text(), nullable=False,
        server_default="general"), schema="logs")
    op.add_column("aggregates", sa.Column("entity_field", sa.Text()), schema="logs")
    op.create_check_constraint("kind_field_valid", "aggregates",
        "(kind = 'general' AND entity_field IS NULL) OR "
        "(kind = 'entity' AND entity_field IS NOT NULL)", schema="logs")
    op.create_index("ix_aggregates_kind_created", "aggregates",
        ["kind", "created_at", "id"], schema="logs")
    op.create_table("aggregate_entities",
        sa.Column("aggregate_id", sa.Uuid(), nullable=False),
        sa.Column("entity_key", sa.Text(), nullable=False),
        sa.Column("value_type", sa.Text(), nullable=False),
        sa.Column("value_json", sa.Text(), nullable=False),
        sa.ForeignKeyConstraint(["aggregate_id"], ["logs.aggregates.id"], ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("aggregate_id", "entity_key"), schema="logs")
    op.create_table("entity_aggregate_points",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("closure_id", sa.Uuid(), nullable=False),
        sa.Column("aggregate_id", sa.Uuid(), nullable=False),
        sa.Column("window_index", sa.BigInteger(), nullable=False),
        sa.Column("entity_key", sa.Text(), nullable=False),
        sa.Column("value_type", sa.Text(), nullable=False),
        sa.Column("value_json", sa.Text(), nullable=False),
        sa.Column("event_count", sa.BigInteger()),
        sa.Column("event_time_min", sa.DateTime(timezone=True)),
        sa.Column("event_time_max", sa.DateTime(timezone=True)),
        sa.Column("features", JSONB(none_as_null=True)),
        sa.ForeignKeyConstraint(["closure_id"], ["logs.aggregate_closures.origin_point_id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["aggregate_id"], ["logs.aggregates.id"], ondelete="RESTRICT"),
        sa.UniqueConstraint("closure_id", "entity_key", name="uq_entity_window_value"),
        sa.CheckConstraint("value_type IN ('string', 'number', 'boolean')", name="value_type_valid"),
        sa.CheckConstraint("(event_count > 0 AND features IS NOT NULL) OR "
            "(event_count IS NULL AND features IS NULL)", name="payload_valid"),
        schema="logs")
    op.create_index("ix_entity_point_series", "entity_aggregate_points",
        ["aggregate_id", "entity_key", "window_index"], schema="logs")
    op.create_index("ix_entity_point_window", "entity_aggregate_points",
        ["aggregate_id", "window_index"], schema="logs")
    op.create_table("entity_aggregate_memberships",
        sa.Column("closure_id", sa.Uuid(), nullable=False),
        sa.Column("event_id", sa.Uuid(), nullable=False),
        sa.Column("entity_key", sa.Text(), nullable=False),
        sa.ForeignKeyConstraint(["closure_id"], ["logs.aggregate_closures.origin_point_id"], ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("closure_id", "event_id"),
        schema="logs")
    op.create_index("ix_entity_membership_value", "entity_aggregate_memberships",
        ["closure_id", "entity_key"], schema="logs")


def downgrade():
    # A downgrade would otherwise erase durable identities, point provenance and
    # membership. Lock before checking so a concurrent publisher cannot add one.
    connection = op.get_bind()
    connection.execute(sa.text("LOCK TABLE logs.aggregates, logs.aggregate_entities, "
        "logs.entity_aggregate_points, logs.entity_aggregate_memberships IN ACCESS EXCLUSIVE MODE"))
    occupied = connection.scalar(sa.text("SELECT "
        "EXISTS (SELECT 1 FROM logs.aggregates WHERE kind = 'entity') OR "
        "EXISTS (SELECT 1 FROM logs.aggregate_entities) OR "
        "EXISTS (SELECT 1 FROM logs.entity_aggregate_points) OR "
        "EXISTS (SELECT 1 FROM logs.entity_aggregate_memberships)"))
    if occupied:
        raise RuntimeError("entity_aggregate_downgrade_requires_empty_history")
    op.drop_index("ix_entity_membership_value", table_name="entity_aggregate_memberships", schema="logs")
    op.drop_table("entity_aggregate_memberships", schema="logs")
    op.drop_index("ix_entity_point_window", table_name="entity_aggregate_points", schema="logs")
    op.drop_index("ix_entity_point_series", table_name="entity_aggregate_points", schema="logs")
    op.drop_table("entity_aggregate_points", schema="logs")
    op.drop_table("aggregate_entities", schema="logs")
    op.drop_index("ix_aggregates_kind_created", table_name="aggregates", schema="logs")
    op.drop_constraint("kind_field_valid", "aggregates", schema="logs", type_="check")
    op.drop_column("aggregates", "entity_field", schema="logs")
    op.drop_column("aggregates", "kind", schema="logs")
