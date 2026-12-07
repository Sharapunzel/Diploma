"""Preserve legacy sources while ACL removal and accepted work drain."""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB, UUID

from alembic import op

revision = "0044_legacy_source_removal"
down_revision = "0043_managed_agent_lifecycle"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("sources", sa.Column("origin_connection_name", sa.Text()), schema="app")
    op.add_column("sources", sa.Column("removal_state", sa.Text()), schema="app")
    op.add_column("sources", sa.Column("removal_operation_id", UUID()), schema="app")
    op.add_column("sources", sa.Column("removal_boundary", JSONB()), schema="app")
    op.add_column("sources", sa.Column("removal_warning", sa.Text()), schema="app")
    op.execute(
        sa.text("""UPDATE app.sources s SET origin_connection_name = c.name
        FROM app.kafka_connections c WHERE s.connection_id = c.id""")
    )
    op.create_check_constraint(
        "removal_state_valid",
        "sources",
        "removal_state IS NULL OR removal_state IN ('revoking', 'draining', 'archived')",
        schema="app",
    )
    op.drop_constraint(
        "fk_sources_connection_id_kafka_connections", "sources", schema="app", type_="foreignkey"
    )
    op.create_foreign_key(
        "fk_sources_connection_id_kafka_connections",
        "sources",
        "kafka_connections",
        ["connection_id"],
        ["id"],
        source_schema="app",
        referent_schema="app",
        ondelete="SET NULL",
    )
    op.drop_constraint("source_type_fields", "sources", schema="app", type_="check")
    op.create_check_constraint(
        "source_type_fields",
        "sources",
        """
        (source_type = 'kafka' AND (connection_id IS NOT NULL OR is_archived)
         AND external_connection_id IS NULL AND topic_name IS NOT NULL
         AND target_type IS NULL AND index_name IS NULL AND index_pattern IS NULL
         AND data_stream_name IS NULL AND data_stream_pattern IS NULL)
        OR
        (source_type = 'external' AND connection_id IS NULL
         AND external_connection_id IS NOT NULL AND target_type IS NOT NULL
         AND topic_name IS NULL AND kafka_topic_identity IS NULL
         AND normalizer_id IS NULL AND is_archived = false
         AND ((target_type = 'index' AND index_name IS NOT NULL
               AND index_pattern IS NULL AND data_stream_name IS NULL
               AND data_stream_pattern IS NULL)
           OR (target_type = 'index_pattern' AND index_name IS NULL
               AND index_pattern IS NOT NULL AND data_stream_name IS NULL
               AND data_stream_pattern IS NULL)
           OR (target_type = 'data_stream' AND index_name IS NULL
               AND index_pattern IS NULL AND data_stream_name IS NOT NULL
               AND data_stream_pattern IS NULL)
           OR (target_type = 'data_stream_pattern' AND index_name IS NULL
               AND index_pattern IS NULL AND data_stream_name IS NULL
               AND data_stream_pattern IS NOT NULL)))
    """,
        schema="app",
    )


def downgrade():
    bind = op.get_bind()
    if bind.scalar(
        sa.text("""SELECT EXISTS(SELECT 1 FROM app.sources
        WHERE removal_state IS NOT NULL OR connection_id IS NULL
          AND source_type = 'kafka')""")
    ):
        raise RuntimeError("legacy source removal history must be preserved")
    op.drop_constraint("source_type_fields", "sources", schema="app", type_="check")
    op.create_check_constraint(
        "source_type_fields",
        "sources",
        """
        (source_type = 'kafka' AND connection_id IS NOT NULL
         AND external_connection_id IS NULL AND topic_name IS NOT NULL
         AND target_type IS NULL AND index_name IS NULL AND index_pattern IS NULL
         AND data_stream_name IS NULL AND data_stream_pattern IS NULL)
        OR
        (source_type = 'external' AND connection_id IS NULL
         AND external_connection_id IS NOT NULL AND target_type IS NOT NULL
         AND topic_name IS NULL AND kafka_topic_identity IS NULL
         AND normalizer_id IS NULL AND is_archived = false
         AND ((target_type = 'index' AND index_name IS NOT NULL
               AND index_pattern IS NULL AND data_stream_name IS NULL
               AND data_stream_pattern IS NULL)
           OR (target_type = 'index_pattern' AND index_name IS NULL
               AND index_pattern IS NOT NULL AND data_stream_name IS NULL
               AND data_stream_pattern IS NULL)
           OR (target_type = 'data_stream' AND index_name IS NULL
               AND index_pattern IS NULL AND data_stream_name IS NOT NULL
               AND data_stream_pattern IS NULL)
           OR (target_type = 'data_stream_pattern' AND index_name IS NULL
               AND index_pattern IS NULL AND data_stream_name IS NULL
               AND data_stream_pattern IS NOT NULL)))
    """,
        schema="app",
    )
    op.drop_constraint(
        "fk_sources_connection_id_kafka_connections", "sources", schema="app", type_="foreignkey"
    )
    op.create_foreign_key(
        "fk_sources_connection_id_kafka_connections",
        "sources",
        "kafka_connections",
        ["connection_id"],
        ["id"],
        source_schema="app",
        referent_schema="app",
        ondelete="CASCADE",
    )
    op.drop_constraint("removal_state_valid", "sources", schema="app", type_="check")
    for column in (
        "removal_warning",
        "removal_boundary",
        "removal_operation_id",
        "removal_state",
        "origin_connection_name",
    ):
        op.drop_column("sources", column, schema="app")
