"""Persist bounded source history and Tail coordinates for telemetry."""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg

from alembic import op

revision = "0039_ingest_telemetry_origin"
down_revision = "0038_managed_ingest_uncertain"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("managed_agents", sa.Column("last_report_at", sa.DateTime(timezone=True)),
                  schema="app")
    op.add_column("managed_commands", sa.Column("updated_at", sa.DateTime(timezone=True)),
                  schema="app")
    op.add_column("managed_inputs", sa.Column("initial_history", pg.JSONB()), schema="app")
    op.add_column("managed_inputs", sa.Column("drain_boundary", pg.JSONB()), schema="app")
    op.add_column("managed_inputs", sa.Column("last_read_boundary", pg.JSONB()), schema="app")
    op.add_column("managed_inputs", sa.Column("last_read_progress_at", sa.DateTime(timezone=True)),
                  schema="app")
    op.add_column("managed_inputs", sa.Column("last_delivery_observed_at", sa.Text()),
                  schema="app")
    op.add_column("managed_inputs", sa.Column("last_delivery_received_at",
                                                sa.DateTime(timezone=True)), schema="app")
    op.add_column("agent_deliveries", sa.Column("origin_path", sa.Text()), schema="logs")
    op.add_column("agent_deliveries", sa.Column("origin_path_hash", sa.String(64)), schema="logs")
    op.add_column("agent_deliveries", sa.Column("origin_offset", sa.BigInteger()), schema="logs")
    op.create_index("ix_agent_deliveries_source_origin", "agent_deliveries",
                    ["source_id", "origin_path_hash", "origin_offset"], schema="logs")
    op.create_table(
        "source_telemetry_state",
        sa.Column("source_id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("topic_identity", sa.Text()),
        sa.Column("positions", pg.JSONB(), nullable=False,
                  server_default=sa.text("'{}'::jsonb")),
        sa.Column("counts", pg.JSONB(), nullable=False,
                  server_default=sa.text("'{}'::jsonb")),
        sa.Column("measured_at", sa.DateTime(timezone=True)),
        sa.Column("last_result_at", sa.DateTime(timezone=True)),
        sa.Column("last_ecs_at", sa.DateTime(timezone=True)),
        sa.Column("current", pg.JSONB(), nullable=False,
                  server_default=sa.text("'{}'::jsonb")),
        sa.Column("history_progress", pg.JSONB(), nullable=False,
                  server_default=sa.text("'{}'::jsonb")),
        sa.Column("initial_history_state", sa.Text()),
        sa.Column("initial_history_reason", sa.Text()),
        sa.ForeignKeyConstraint(["source_id"], ["app.sources.id"], ondelete="CASCADE"),
        schema="app",
    )
    for granularity in ("minute", "hour"):
        op.create_table(
            f"source_telemetry_{granularity}",
            sa.Column("source_id", pg.UUID(as_uuid=True), primary_key=True),
            sa.Column("bucket", sa.DateTime(timezone=True), primary_key=True),
            sa.Column("values", pg.JSONB(), nullable=False),
            sa.ForeignKeyConstraint(["source_id"], ["app.sources.id"], ondelete="CASCADE"),
            schema="app",
        )
    op.create_table(
        "source_storage_tally",
        sa.Column("source_id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("baseline_complete", sa.Boolean(), nullable=False,
                  server_default=sa.text("true")),
        *(sa.Column(name, sa.BigInteger(), nullable=False, server_default="0") for name in (
            "copied_events", "released_hot", "deleted_events", "deleted_hot",
            "logical_bytes", "archive_file_bytes", "active_file_bytes")),
        sa.Column("last_copied_at", sa.DateTime(timezone=True)),
        sa.Column("last_error_at", sa.DateTime(timezone=True)),
        sa.Column("last_error_reason", sa.Text()),
        sa.Column("last_read_latency_ms", sa.Integer()),
        sa.Column("last_read_at", sa.DateTime(timezone=True)),
        sa.Column("last_read_error_reason", sa.Text()),
        sa.ForeignKeyConstraint(["source_id"], ["app.sources.id"], ondelete="CASCADE"),
        schema="app",
    )
    # This one-time migration baseline avoids a full catalog scan on every
    # future telemetry minute. The archive worker maintains subsequent deltas.
    op.execute(sa.text("""
        INSERT INTO app.source_storage_tally
            (source_id, copied_events, logical_bytes, active_file_bytes,
             archive_file_bytes, last_copied_at)
        SELECT source_identity,
               COALESCE(sum(event_count) FILTER (WHERE retired_at IS NULL), 0),
               COALESCE(sum(uncompressed_bytes) FILTER (WHERE retired_at IS NULL), 0),
               COALESCE(sum(file_bytes) FILTER (WHERE retired_at IS NULL), 0),
               COALESCE(sum(file_bytes) FILTER (WHERE retired_at IS NULL
                   OR retired_by_operation_id IS NOT NULL), 0),
               max(sealed_at) FILTER (WHERE retired_at IS NULL)
        FROM logs.event_archive_parts p
        JOIN app.sources s ON s.id = p.source_identity
        GROUP BY p.source_identity
    """))
    op.execute(sa.text("""
        UPDATE app.source_storage_tally AS tally SET released_hot = counts.n
        FROM (SELECT e.source_identity, count(*) AS n
              FROM logs.event_archive_events e
              LEFT JOIN logs.parsed_logs p ON p.id = e.event_id
              WHERE p.id IS NULL GROUP BY e.source_identity) AS counts
        WHERE counts.source_identity = tally.source_id
    """))
    op.execute(sa.text("""
        INSERT INTO app.source_storage_tally (source_id, deleted_events, deleted_hot)
        SELECT d.source_identity, sum(d.selected_count), sum(d.deleted_hot_count)
        FROM logs.event_archive_deletions d
        JOIN app.sources s ON s.id = d.source_identity
        WHERE d.status = 'completed'
        GROUP BY d.source_identity
        ON CONFLICT (source_id) DO UPDATE SET
          deleted_events = EXCLUDED.deleted_events,
          deleted_hot = EXCLUDED.deleted_hot
    """))
    # Pre-0039 bulk hot deletions left no durable tombstone. Their historical
    # count cannot be reconstructed, so do not claim a complete baseline.
    op.execute(sa.text("""
        INSERT INTO app.source_storage_tally (source_id, baseline_complete)
        SELECT DISTINCT source_id, false FROM app.managed_inputs
        WHERE source_id IS NOT NULL
        ON CONFLICT (source_id) DO UPDATE SET baseline_complete = false
    """))


def downgrade():
    # Tail's pre-start file set and delivered coordinates cannot be rebuilt
    # from ECS. Refuse before changing even one schema object.
    evidence = op.get_bind().scalar(sa.text("""
        SELECT EXISTS (
            SELECT 1 FROM app.managed_agents WHERE last_report_at IS NOT NULL
        ) OR EXISTS (
            SELECT 1 FROM app.managed_commands WHERE updated_at IS NOT NULL
        ) OR EXISTS (
            SELECT 1 FROM app.managed_inputs WHERE initial_history IS NOT NULL
                OR drain_boundary IS NOT NULL OR last_read_boundary IS NOT NULL
                OR last_read_progress_at IS NOT NULL
                OR last_delivery_observed_at IS NOT NULL
                OR last_delivery_received_at IS NOT NULL
        ) OR EXISTS (
            SELECT 1 FROM logs.agent_deliveries WHERE origin_path IS NOT NULL
                OR origin_offset IS NOT NULL
        ) OR EXISTS (
            SELECT 1 FROM app.source_telemetry_state WHERE
                history_progress <> '{}'::jsonb OR positions <> '{}'::jsonb
        ) OR EXISTS (SELECT 1 FROM app.source_telemetry_minute)
          OR EXISTS (SELECT 1 FROM app.source_telemetry_hour)
          OR EXISTS (SELECT 1 FROM app.source_storage_tally)
    """))
    if evidence:
        raise RuntimeError("ingest telemetry evidence must be preserved before downgrade")
    op.drop_table("source_storage_tally", schema="app")
    op.drop_table("source_telemetry_hour", schema="app")
    op.drop_table("source_telemetry_minute", schema="app")
    op.drop_table("source_telemetry_state", schema="app")
    op.drop_index("ix_agent_deliveries_source_origin", table_name="agent_deliveries",
                  schema="logs")
    op.drop_column("agent_deliveries", "origin_offset", schema="logs")
    op.drop_column("agent_deliveries", "origin_path", schema="logs")
    op.drop_column("agent_deliveries", "origin_path_hash", schema="logs")
    op.drop_column("managed_inputs", "initial_history", schema="app")
    op.drop_column("managed_inputs", "drain_boundary", schema="app")
    op.drop_column("managed_inputs", "last_read_boundary", schema="app")
    op.drop_column("managed_inputs", "last_read_progress_at", schema="app")
    op.drop_column("managed_inputs", "last_delivery_observed_at", schema="app")
    op.drop_column("managed_inputs", "last_delivery_received_at", schema="app")
    op.drop_column("managed_agents", "last_report_at", schema="app")
    op.drop_column("managed_commands", "updated_at", schema="app")
