"""Persist entity detector state, per-value transitions and findings."""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

from alembic import op

revision = "0050_entity_detectors"
down_revision = "0049_entity_aggregates"
branch_labels = None
depends_on = None


_KIND_SETTINGS = (
    "(kind = 'general' AND history_k IS NULL AND include_time_of_day = false "
    "AND time_encoding_version IS NULL AND consumed_entity_key IS NULL) OR "
    "(kind = 'entity' AND history_k IS NOT NULL AND history_k BETWEEN 1 AND 4095 AND "
    "include_empty_windows = false AND allow_empty_incomplete = false AND "
    "((include_time_of_day = true AND time_encoding_version IS NOT NULL AND "
    "time_encoding_version = 'quadrant_half_even_1e-6_v1') OR "
    "(include_time_of_day = false AND time_encoding_version IS NULL)) AND "
    "(consumed_entity_key IS NULL OR (consumed_index IS NOT NULL AND "
    "length(consumed_entity_key) = 64)))"
)


def upgrade():
    op.add_column("detectors", sa.Column("kind", sa.Text(), nullable=False,
        server_default="general"), schema="logs")
    op.add_column("detectors", sa.Column("history_k", sa.BigInteger()), schema="logs")
    op.add_column("detectors", sa.Column("include_time_of_day", sa.Boolean(), nullable=False,
        server_default=sa.false()), schema="logs")
    op.add_column("detectors", sa.Column("time_encoding_version", sa.Text()), schema="logs")
    op.add_column("detectors", sa.Column("consumed_entity_key", sa.Text()), schema="logs")
    op.create_check_constraint("kind_settings_valid", "detectors", _KIND_SETTINGS, schema="logs")

    op.create_table("detector_entity_states",
        sa.Column("detector_id", sa.Uuid(), nullable=False),
        sa.Column("entity_key", sa.Text(), nullable=False),
        sa.Column("state", JSONB(none_as_null=True), nullable=False),
        sa.Column("last_outcome", JSONB(none_as_null=True)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["detector_id"], ["logs.detectors.id"], ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("detector_id", "entity_key"),
        sa.CheckConstraint("length(entity_key) = 64", name="entity_key_valid"),
        sa.CheckConstraint("jsonb_typeof(state) = 'object' AND "
            "octet_length(state::text) + "
            "coalesce(octet_length(last_outcome::text), 0) <= 67108864", name="state_size_valid"),
        schema="logs")

    op.add_column("detector_outcomes", sa.Column("entity_point_id", sa.Uuid()), schema="logs")
    op.create_foreign_key("fk_detector_outcome_entity_point", "detector_outcomes",
        "entity_aggregate_points", ["entity_point_id"], ["id"],
        source_schema="logs", referent_schema="logs", ondelete="RESTRICT")
    op.drop_index("uq_detector_outcome_input", table_name="detector_outcomes", schema="logs")
    op.create_index("uq_detector_outcome_input", "detector_outcomes",
        ["detector_id", "working_point_id"], unique=True, schema="logs",
        postgresql_where=sa.text("entity_point_id IS NULL AND working_point_id IS NOT NULL"))
    op.create_index("uq_detector_outcome_entity_point", "detector_outcomes",
        ["detector_id", "entity_point_id"], unique=True, schema="logs",
        postgresql_where=sa.text("entity_point_id IS NOT NULL"))
    op.create_check_constraint("entity_closure_valid", "detector_outcomes",
        "entity_point_id IS NULL OR working_point_id IS NOT NULL", schema="logs")

    op.add_column("findings", sa.Column("entity_point_id", sa.Uuid()), schema="logs")
    op.create_foreign_key("fk_finding_entity_point", "findings", "entity_aggregate_points",
        ["entity_point_id"], ["id"], source_schema="logs", referent_schema="logs", ondelete="RESTRICT")
    op.drop_index("uq_finding_input", table_name="findings", schema="logs")
    op.create_index("uq_finding_input", "findings", ["detector_id", "working_point_id"],
        unique=True, schema="logs", postgresql_where=sa.text("entity_point_id IS NULL"))
    op.create_index("uq_finding_entity_point", "findings", ["detector_id", "entity_point_id"],
        unique=True, schema="logs", postgresql_where=sa.text("entity_point_id IS NOT NULL"))


def downgrade():
    connection = op.get_bind()
    connection.execute(sa.text("LOCK TABLE logs.detectors, logs.detector_entity_states, "
        "logs.detector_outcomes, logs.findings IN ACCESS EXCLUSIVE MODE"))
    occupied = connection.scalar(sa.text("SELECT "
        "EXISTS (SELECT 1 FROM logs.detectors WHERE kind = 'entity' OR history_k IS NOT NULL "
        "OR include_time_of_day OR time_encoding_version IS NOT NULL "
        "OR consumed_entity_key IS NOT NULL) OR "
        "EXISTS (SELECT 1 FROM logs.detector_entity_states) OR "
        "EXISTS (SELECT 1 FROM logs.detector_outcomes WHERE entity_point_id IS NOT NULL) OR "
        "EXISTS (SELECT 1 FROM logs.findings WHERE entity_point_id IS NOT NULL)"))
    if occupied:
        raise RuntimeError("entity_detector_downgrade_requires_empty_history")

    op.drop_index("uq_finding_entity_point", table_name="findings", schema="logs")
    op.drop_index("uq_finding_input", table_name="findings", schema="logs")
    op.create_index("uq_finding_input", "findings", ["detector_id", "working_point_id"],
        unique=True, schema="logs")
    op.drop_constraint("fk_finding_entity_point", "findings", schema="logs", type_="foreignkey")
    op.drop_column("findings", "entity_point_id", schema="logs")

    op.drop_constraint("entity_closure_valid", "detector_outcomes", schema="logs", type_="check")
    op.drop_index("uq_detector_outcome_entity_point", table_name="detector_outcomes", schema="logs")
    op.drop_index("uq_detector_outcome_input", table_name="detector_outcomes", schema="logs")
    op.create_index("uq_detector_outcome_input", "detector_outcomes",
        ["detector_id", "working_point_id"], unique=True, schema="logs")
    op.drop_constraint("fk_detector_outcome_entity_point", "detector_outcomes",
        schema="logs", type_="foreignkey")
    op.drop_column("detector_outcomes", "entity_point_id", schema="logs")

    op.drop_table("detector_entity_states", schema="logs")
    op.drop_constraint("kind_settings_valid", "detectors", schema="logs", type_="check")
    op.drop_column("detectors", "consumed_entity_key", schema="logs")
    op.drop_column("detectors", "time_encoding_version", schema="logs")
    op.drop_column("detectors", "include_time_of_day", schema="logs")
    op.drop_column("detectors", "history_k", schema="logs")
    op.drop_column("detectors", "kind", schema="logs")
