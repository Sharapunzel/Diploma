"""Freeze detector history choices and preserve snapshots after deletion."""

import sqlalchemy as sa

from alembic import op

revision = "0026_detector_history"
down_revision = "0025_findings_read"
branch_labels = None
depends_on = None

SCHEMA = "logs"
DETECTORS = "detectors"
OUTCOMES = "detector_outcomes"
WINDOW_CHOICES = (
    "history_mode", "history_start_utc", "history_end_utc", "evaluation_mode", "evaluation_start_utc",
)
FINDING_FK = "fk_findings_detector_id_detectors"


def _definition_guard(with_window_choices):
    fields = ("aggregate_id", "config", "config_hash", "feature_keys", "feature_names", "rule_hash",
              "accelerated", "step_seconds")
    fields += WINDOW_CHOICES if with_window_choices else ()
    current = ", ".join(f"NEW.{field}" for field in fields)
    previous = ", ".join(f"OLD.{field}" for field in fields)
    first_request_guard = """OR (OLD.first_start_requested_at IS NOT NULL
        AND NEW.first_start_requested_at IS DISTINCT FROM OLD.first_start_requested_at)""" if with_window_choices else ""
    op.execute(f"""CREATE OR REPLACE FUNCTION logs.protect_detector_definition() RETURNS trigger
      LANGUAGE plpgsql AS $$ BEGIN
        IF ({current}) IS DISTINCT FROM ({previous}) OR NEW.revision <> OLD.revision + 1
          {first_request_guard} THEN
          RAISE EXCEPTION 'immutable detector configuration or invalid revision' USING ERRCODE='23514';
        END IF;
        RETURN NEW;
      END $$""")


def upgrade():
    op.add_column(DETECTORS, sa.Column("history_mode", sa.Text(), nullable=False,
                  server_default="automatic"), schema=SCHEMA)
    op.add_column(DETECTORS, sa.Column("evaluation_mode", sa.Text(), nullable=False,
                  server_default="legacy"), schema=SCHEMA)
    for name in ("history_start_utc", "history_end_utc", "evaluation_start_utc", "first_start_requested_at"):
        op.add_column(DETECTORS, sa.Column(name, sa.DateTime(timezone=True)), schema=SCHEMA)
    op.create_check_constraint("history_period_valid", DETECTORS,
        "(history_mode = 'automatic' AND history_start_utc IS NULL AND history_end_utc IS NULL) OR "
        "(history_mode = 'manual' AND history_start_utc IS NOT NULL AND history_end_utc IS NOT NULL "
        "AND history_start_utc < history_end_utc)", schema=SCHEMA)
    op.create_check_constraint("evaluation_mode_valid", DETECTORS,
        "(evaluation_mode IN ('legacy','after_warmup','now') AND evaluation_start_utc IS NULL) OR "
        "(evaluation_mode = 'custom' AND evaluation_start_utc IS NOT NULL)", schema=SCHEMA)
    _definition_guard(True)
    op.drop_constraint(FINDING_FK, "findings", schema=SCHEMA, type_="foreignkey")
    op.alter_column(OUTCOMES, "working_point_id", existing_type=sa.Uuid(), nullable=True, schema=SCHEMA)
    op.create_check_constraint("range_outcome_valid", OUTCOMES,
        "working_point_id IS NOT NULL OR (kind = 'skipped' AND reason IS NOT NULL "
        "AND reason = 'intentional_archive')", schema=SCHEMA)
    op.create_index("uq_detector_outcome_archive_end", OUTCOMES, ["detector_id", "window_index"],
        unique=True, postgresql_where=sa.text("working_point_id IS NULL"), schema=SCHEMA)
    op.create_index("ix_detector_command_target", "detector_commands", ["detector_id"], schema=SCHEMA)
    op.create_table("deleted_detector_create_keys", sa.Column("key_hash", sa.Text(), primary_key=True),
        sa.CheckConstraint("length(key_hash) = 64", name="key_hash_valid"), schema=SCHEMA)


def downgrade():
    op.execute("""DO $$ BEGIN
        IF EXISTS (SELECT 1 FROM logs.findings f WHERE NOT EXISTS
                   (SELECT 1 FROM logs.detectors d WHERE d.id=f.detector_id))
          OR EXISTS (SELECT 1 FROM logs.detector_outcomes WHERE working_point_id IS NULL)
          OR EXISTS (SELECT 1 FROM logs.detectors WHERE evaluation_mode <> 'legacy')
          OR EXISTS (SELECT 1 FROM logs.deleted_detector_create_keys) THEN
          RAISE EXCEPTION 'downgrade would discard detector history, skipped ranges or preserved findings';
        END IF;
      END $$""")
    op.drop_table("deleted_detector_create_keys", schema=SCHEMA)
    op.drop_index("ix_detector_command_target", table_name="detector_commands", schema=SCHEMA)
    op.drop_index("uq_detector_outcome_archive_end", table_name=OUTCOMES, schema=SCHEMA)
    op.drop_constraint("range_outcome_valid", OUTCOMES, schema=SCHEMA, type_="check")
    op.alter_column(OUTCOMES, "working_point_id", existing_type=sa.Uuid(), nullable=False, schema=SCHEMA)
    op.create_foreign_key(FINDING_FK, "findings", DETECTORS, ["detector_id"], ["id"],
        source_schema=SCHEMA, referent_schema=SCHEMA, ondelete="RESTRICT")
    _definition_guard(False)
    op.drop_constraint("evaluation_mode_valid", DETECTORS, schema=SCHEMA, type_="check")
    op.drop_constraint("history_period_valid", DETECTORS, schema=SCHEMA, type_="check")
    for name in (*WINDOW_CHOICES, "first_start_requested_at"):
        op.drop_column(DETECTORS, name, schema=SCHEMA)
