"""Durable managed-agent delivery identity and physical Kafka duplicate outcome."""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg

from alembic import op

revision = "0033_agent_delivery"
down_revision = "0032_event_archive_coordinates"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("processed_kafka_records", sa.Column(
        "duplicate_of_id", pg.UUID(as_uuid=True),
        sa.ForeignKey("logs.processed_kafka_records.id", ondelete="RESTRICT")),
        schema="logs")
    op.create_table(
        "agent_deliveries",
        sa.Column("agent_id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("source_id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("delivery_id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("processed_record_id", pg.UUID(as_uuid=True),
                  sa.ForeignKey("logs.processed_kafka_records.id", ondelete="RESTRICT"),
                  nullable=False, unique=True),
        sa.Column("result_status", sa.Text(), nullable=False),
        sa.CheckConstraint("result_status IN ('complete', 'partial', 'failed')",
                           name="result_status_valid"),
        schema="logs",
    )
    op.create_index("ix_agent_deliveries_source", "agent_deliveries",
                    ["source_id"], schema="logs")


def downgrade():
    connection = op.get_bind()
    if connection.execute(sa.text("SELECT EXISTS (SELECT 1 FROM logs.agent_deliveries) ")).scalar_one():
        raise RuntimeError("downgrade would discard managed delivery receipts")
    if connection.execute(sa.text(
            "SELECT EXISTS (SELECT 1 FROM logs.processed_kafka_records "
            "WHERE duplicate_of_id IS NOT NULL) ")).scalar_one():
        raise RuntimeError("downgrade would discard duplicate Kafka links")
    op.drop_index("ix_agent_deliveries_source", table_name="agent_deliveries", schema="logs")
    op.drop_table("agent_deliveries", schema="logs")
    op.drop_column("processed_kafka_records", "duplicate_of_id", schema="logs")
