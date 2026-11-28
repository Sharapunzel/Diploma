"""Durable catalog for immutable, compressed ECS event parts."""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg

from alembic import op

revision = "0031_event_archive"
down_revision = "0030_detector_activity_index"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("parsed_logs", sa.Column("source_identity", pg.UUID(as_uuid=True)), schema="logs")
    op.execute("UPDATE logs.parsed_logs SET source_identity = source_id WHERE source_id IS NOT NULL")
    op.execute("""CREATE FUNCTION logs.maintain_parsed_log_source_identity() RETURNS trigger
      LANGUAGE plpgsql SET search_path = pg_catalog AS $$
      BEGIN
        IF TG_OP = 'INSERT' AND NEW.source_identity IS NULL THEN
          NEW.source_identity := NEW.source_id;
        ELSIF TG_OP = 'UPDATE' AND OLD.source_identity IS NOT NULL
          AND NEW.source_identity IS DISTINCT FROM OLD.source_identity THEN
          RAISE EXCEPTION 'source_identity is immutable';
        END IF;
        RETURN NEW;
      END $$""")
    op.execute("""CREATE TRIGGER maintain_parsed_log_source_identity
      BEFORE INSERT OR UPDATE OF source_identity, source_id ON logs.parsed_logs
      FOR EACH ROW EXECUTE FUNCTION logs.maintain_parsed_log_source_identity()""")
    op.create_index("ix_parsed_logs_source_identity", "parsed_logs", ["source_identity"], schema="logs")

    op.create_table(
        "event_archive_parts",
        sa.Column("id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("source_identity", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("event_day", sa.Date()),
        sa.Column("relative_path", sa.Text(), nullable=False, unique=True),
        sa.Column("format_version", sa.Integer(), nullable=False),
        sa.Column("event_count", sa.Integer(), nullable=False),
        sa.Column("min_event_time", sa.DateTime(timezone=True)),
        sa.Column("max_event_time", sa.DateTime(timezone=True)),
        sa.Column("uncompressed_bytes", sa.BigInteger(), nullable=False),
        sa.Column("file_bytes", sa.BigInteger(), nullable=False),
        sa.Column("index_bytes", sa.BigInteger(), nullable=False),
        sa.Column("file_sha256", sa.String(64), nullable=False),
        sa.Column("sealed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("retired_at", sa.DateTime(timezone=True)),
        sa.Column("retired_by_operation_id", pg.UUID(as_uuid=True)),
        sa.CheckConstraint("format_version = 1", name="format_v1"),
        sa.CheckConstraint("event_count > 0 AND uncompressed_bytes > 0 AND file_bytes > 0 AND index_bytes >= 0", name="positive_sizes"),
        schema="logs",
    )
    op.create_index("ix_event_archive_parts_source_time", "event_archive_parts",
                    ["source_identity", "min_event_time", "max_event_time"], schema="logs",
                    postgresql_where=sa.text("retired_at IS NULL"))
    op.create_table(
        "event_archive_frames",
        sa.Column("part_id", pg.UUID(as_uuid=True), sa.ForeignKey("logs.event_archive_parts.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("ordinal", sa.Integer(), primary_key=True),
        sa.Column("file_offset", sa.BigInteger(), nullable=False),
        sa.Column("compressed_bytes", sa.Integer(), nullable=False),
        sa.Column("uncompressed_bytes", sa.Integer(), nullable=False),
        sa.Column("event_count", sa.Integer(), nullable=False),
        sa.Column("min_event_time", sa.DateTime(timezone=True)),
        sa.Column("max_event_time", sa.DateTime(timezone=True)),
        sa.Column("raw_sha256", sa.String(64), nullable=False),
        sa.CheckConstraint("ordinal >= 0 AND file_offset >= 24 AND compressed_bytes > 0 AND uncompressed_bytes > 0 AND uncompressed_bytes <= 1048576 AND event_count > 0", name="frame_bounds"),
        schema="logs",
    )
    op.create_table(
        "event_archive_events",
        sa.Column("event_id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("source_identity", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("part_id", pg.UUID(as_uuid=True), sa.ForeignKey("logs.event_archive_parts.id", ondelete="RESTRICT"), nullable=False),
        sa.Column("frame_ordinal", sa.Integer(), nullable=False),
        sa.Column("event_time", sa.DateTime(timezone=True)),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("serialized_bytes", sa.Integer(), nullable=False),
        sa.ForeignKeyConstraint(["part_id", "frame_ordinal"], ["logs.event_archive_frames.part_id", "logs.event_archive_frames.ordinal"]),
        schema="logs",
    )
    op.create_index("ix_event_archive_events_source_time", "event_archive_events",
                    ["source_identity", "event_time", "event_id"], schema="logs")
    op.create_index("ix_event_archive_events_part", "event_archive_events", ["part_id"], schema="logs")
    op.create_table(
        "event_archive_failures",
        sa.Column("event_id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("reason", sa.Text(), nullable=False),
        sa.Column("reported_at", sa.DateTime(timezone=True), server_default=sa.text("clock_timestamp()"), nullable=False),
        schema="logs",
    )
    op.create_table(
        "event_archive_epoch",
        sa.Column("source_identity", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("generation", sa.BigInteger(), nullable=False, server_default="0"),
        schema="logs",
    )
    op.create_table(
        "event_archive_deletions",
        sa.Column("id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("actor_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("idempotency_key", sa.String(128), nullable=False),
        sa.Column("source_identity", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("event_from", sa.DateTime(timezone=True), nullable=False),
        sa.Column("event_to", sa.DateTime(timezone=True), nullable=False),
        sa.Column("selection_sha256", sa.String(64), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("selected_count", sa.BigInteger(), nullable=False),
        sa.Column("selected_bytes", sa.BigInteger(), nullable=False),
        sa.Column("deleted_hot_count", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("freed_file_bytes", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("failure_code", sa.Text()),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("clock_timestamp()"), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.UniqueConstraint("actor_id", "idempotency_key", name="uq_archive_deletion_actor_key"),
        sa.CheckConstraint("event_to > event_from", name="time_bounds"),
        sa.CheckConstraint("status IN ('pending','failed','completed')", name="status_valid"),
        schema="logs",
    )
    op.create_table(
        "event_archive_deletion_members",
        sa.Column("operation_id", pg.UUID(as_uuid=True), sa.ForeignKey("logs.event_archive_deletions.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("event_id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("event_time", sa.DateTime(timezone=True)),
        schema="logs",
    )
    op.create_table(
        "event_archive_tombstones",
        sa.Column("event_id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("source_identity", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("event_time", sa.DateTime(timezone=True)),
        sa.Column("operation_id", pg.UUID(as_uuid=True), sa.ForeignKey("logs.event_archive_deletions.id")),
        sa.Column("deleted_at", sa.DateTime(timezone=True), server_default=sa.text("clock_timestamp()"), nullable=False),
        schema="logs",
    )
    op.create_index("ix_event_archive_tombstones_source_time", "event_archive_tombstones",
                    ["source_identity", "event_time"], schema="logs")


def downgrade():
    bind = op.get_bind()
    # Keep source removal and archive publication outside the guard-to-DDL interval.
    bind.execute(sa.text("LOCK TABLE app.sources IN SHARE MODE"))
    bind.execute(sa.text("""
        LOCK TABLE logs.parsed_logs, logs.event_archive_parts,
                   logs.event_archive_deletions, logs.event_archive_tombstones,
                   logs.event_archive_failures IN SHARE MODE
    """))
    if bind.scalar(sa.text("""
        SELECT EXISTS (SELECT 1 FROM logs.event_archive_parts)
            OR EXISTS (SELECT 1 FROM logs.event_archive_deletions)
            OR EXISTS (SELECT 1 FROM logs.event_archive_tombstones)
            OR EXISTS (SELECT 1 FROM logs.event_archive_failures)
            OR EXISTS (
                SELECT 1 FROM logs.parsed_logs
                WHERE source_identity IS NOT NULL
                  AND source_identity IS DISTINCT FROM source_id
            )
    """)):
        raise RuntimeError("event_archive_downgrade_requires_empty_catalog")
    op.drop_index("ix_event_archive_tombstones_source_time", table_name="event_archive_tombstones", schema="logs")
    op.drop_table("event_archive_tombstones", schema="logs")
    op.drop_table("event_archive_deletion_members", schema="logs")
    op.drop_table("event_archive_deletions", schema="logs")
    op.drop_table("event_archive_epoch", schema="logs")
    op.drop_table("event_archive_failures", schema="logs")
    op.drop_index("ix_event_archive_events_part", table_name="event_archive_events", schema="logs")
    op.drop_index("ix_event_archive_events_source_time", table_name="event_archive_events", schema="logs")
    op.drop_table("event_archive_events", schema="logs")
    op.drop_table("event_archive_frames", schema="logs")
    op.drop_index("ix_event_archive_parts_source_time", table_name="event_archive_parts", schema="logs")
    op.drop_table("event_archive_parts", schema="logs")
    op.drop_index("ix_parsed_logs_source_identity", table_name="parsed_logs", schema="logs")
    op.execute("DROP TRIGGER maintain_parsed_log_source_identity ON logs.parsed_logs")
    op.execute("DROP FUNCTION logs.maintain_parsed_log_source_identity()")
    op.drop_column("parsed_logs", "source_identity", schema="logs")
