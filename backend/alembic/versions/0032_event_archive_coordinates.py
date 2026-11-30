"""Index archive delivery and processing coordinates without raw payloads."""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg

from alembic import op

revision = "0032_event_archive_coordinates"
down_revision = "0031_event_archive"
branch_labels = None
depends_on = None


def upgrade():
    columns = (
        sa.Column("source_id", pg.UUID(as_uuid=True)),
        sa.Column("connection_id", pg.UUID(as_uuid=True)),
        sa.Column("normalizer_id", pg.UUID(as_uuid=True)),
        sa.Column("processed_record_id", pg.UUID(as_uuid=True)),
        sa.Column("kafka_topic", sa.Text()),
        sa.Column("kafka_partition", sa.Integer()),
        sa.Column("kafka_offset", sa.BigInteger()),
        sa.Column("backend_processed_at", sa.DateTime(timezone=True)),
        sa.Column("fluent_bit_collected_at", sa.DateTime(timezone=True)),
        sa.Column("event_time_reason", sa.Text()),
    )
    for column in columns:
        op.add_column("event_archive_events", column, schema="logs")
    op.execute("""UPDATE logs.event_archive_events AS archive SET
        source_id = hot.source_id, connection_id = hot.connection_id,
        normalizer_id = hot.normalizer_id, processed_record_id = hot.processed_record_id,
        kafka_topic = hot.kafka_topic, kafka_partition = hot.kafka_partition,
        kafka_offset = hot.kafka_offset, backend_processed_at = hot.backend_processed_at,
        fluent_bit_collected_at = hot.fluent_bit_collected_at,
        event_time_reason = hot.event_time_reason
        FROM logs.parsed_logs AS hot WHERE hot.id = archive.event_id""")
    op.create_index("ix_event_archive_events_source_processed", "event_archive_events",
                    ["source_identity", "backend_processed_at", "event_id"], schema="logs")


def downgrade():
    op.drop_index("ix_event_archive_events_source_processed", table_name="event_archive_events",
                  schema="logs")
    for name in ("event_time_reason", "fluent_bit_collected_at", "backend_processed_at",
                 "kafka_offset", "kafka_partition", "kafka_topic", "processed_record_id",
                 "normalizer_id", "connection_id", "source_id"):
        op.drop_column("event_archive_events", name, schema="logs")
