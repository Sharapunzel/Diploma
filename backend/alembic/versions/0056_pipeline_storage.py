"""Indexed history coverage and detector recovery storage, before cutover."""

import sqlalchemy as sa

from alembic import op

revision = "0056_pipeline_storage"
down_revision = "0055_processed_topic_history"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
        CREATE TABLE logs.source_history (
            source_id UUID NOT NULL,
            version BIGINT NOT NULL,
            initialized BOOLEAN NOT NULL,
            CONSTRAINT pk_source_history PRIMARY KEY (source_id),
            CONSTRAINT ck_source_history_version_valid CHECK (version >= 0)
        )
    """)
    op.execute("""
        CREATE TABLE logs.history_ranges (
            source_id UUID NOT NULL,
            bucket INTEGER NOT NULL,
            version BIGINT NOT NULL,
            built_version BIGINT,
            event_count BIGINT DEFAULT '0' NOT NULL,
            group_count BIGINT DEFAULT '0' NOT NULL,
            exception_count BIGINT DEFAULT '0' NOT NULL,
            visible_from TIMESTAMP WITH TIME ZONE,
            CONSTRAINT pk_history_ranges PRIMARY KEY (source_id, bucket),
            CONSTRAINT ck_history_ranges_range_valid CHECK (bucket BETWEEN 0 AND 255 AND version >= 0 AND event_count >= 0 AND exception_count >= 0 AND group_count >= 0)
        )
    """)
    op.execute("""
        CREATE TABLE logs.delivery_summaries (
            source_id UUID NOT NULL,
            bucket INTEGER NOT NULL,
            connection_id UUID NOT NULL,
            topic TEXT NOT NULL,
            legacy BOOLEAN NOT NULL,
            generation TEXT NOT NULL,
            partition INTEGER NOT NULL,
            version BIGINT NOT NULL,
            first_event TIMESTAMP WITHOUT TIME ZONE NOT NULL,
            last_event TIMESTAMP WITHOUT TIME ZONE NOT NULL,
            load_start TIMESTAMP WITH TIME ZONE NOT NULL,
            load_end TIMESTAMP WITH TIME ZONE NOT NULL,
            first_offset BIGINT NOT NULL,
            last_offset BIGINT NOT NULL,
            event_count BIGINT NOT NULL,
            CONSTRAINT pk_delivery_summaries PRIMARY KEY (source_id, bucket, connection_id, topic, legacy, generation, partition),
            CONSTRAINT ck_delivery_summaries_bounds_valid CHECK (event_count > 0 AND first_offset <= last_offset AND load_start <= load_end AND first_event <= last_event)
        )
    """)
    op.execute("""
        CREATE TABLE logs.delivery_exceptions (
            source_id UUID NOT NULL,
            bucket INTEGER NOT NULL,
            event_id UUID NOT NULL,
            loaded_at TIMESTAMP WITH TIME ZONE NOT NULL,
            reason TEXT NOT NULL,
            version BIGINT NOT NULL,
            CONSTRAINT pk_delivery_exceptions PRIMARY KEY (source_id, bucket, event_id)
        )
    """)
    op.execute("""
        CREATE TABLE logs.aggregate_coverage (
            aggregate_id UUID NOT NULL,
            bucket INTEGER NOT NULL,
            version BIGINT NOT NULL,
            execution_generation BIGINT NOT NULL,
            reference_at TIMESTAMP WITH TIME ZONE NOT NULL,
            expires_at TIMESTAMP WITH TIME ZONE,
            complete BOOLEAN NOT NULL,
            CONSTRAINT pk_aggregate_coverage PRIMARY KEY (aggregate_id, bucket),
            CONSTRAINT ck_aggregate_coverage_coverage_valid CHECK (bucket BETWEEN 0 AND 255 AND version >= 0),
            CONSTRAINT fk_aggregate_coverage_aggregate_id_aggregates FOREIGN KEY(aggregate_id) REFERENCES logs.aggregates (id) ON DELETE CASCADE
        )
    """)
    op.execute("""
        CREATE TABLE logs.detector_replay (
            detector_id UUID NOT NULL,
            sequence BIGINT NOT NULL,
            snapshot_sequence BIGINT NOT NULL,
            evaluations BIGINT NOT NULL,
            revision BIGINT NOT NULL,
            position JSONB NOT NULL,
            checksum TEXT NOT NULL,
            CONSTRAINT pk_detector_replay PRIMARY KEY (detector_id),
            CONSTRAINT ck_detector_replay_sequence_valid CHECK (sequence >= snapshot_sequence AND snapshot_sequence >= 0 AND evaluations >= 0 AND revision >= 0),
            CONSTRAINT fk_detector_replay_detector_id_detectors FOREIGN KEY(detector_id) REFERENCES logs.detectors (id) ON DELETE CASCADE
        )
    """)
    op.execute("""
        CREATE TABLE logs.detector_full_states (
            detector_id UUID NOT NULL,
            sequence BIGINT NOT NULL,
            revision BIGINT NOT NULL,
            evaluations BIGINT NOT NULL,
            position JSONB NOT NULL,
            checkpoint JSONB NOT NULL,
            checksum TEXT NOT NULL,
            CONSTRAINT pk_detector_full_states PRIMARY KEY (detector_id, sequence),
            CONSTRAINT ck_detector_full_states_snapshot_valid CHECK (sequence >= 0 AND revision >= 0 AND evaluations >= 0),
            CONSTRAINT fk_detector_full_states_detector_id_detectors FOREIGN KEY(detector_id) REFERENCES logs.detectors (id) ON DELETE CASCADE
        )
    """)
    op.execute("""
        CREATE TABLE logs.detector_transitions (
            detector_id UUID NOT NULL,
            sequence BIGINT NOT NULL,
            snapshot_sequence BIGINT NOT NULL,
            format_version INTEGER NOT NULL,
            previous_revision BIGINT NOT NULL,
            revision BIGINT NOT NULL,
            payload JSONB NOT NULL,
            checksum TEXT NOT NULL,
            CONSTRAINT pk_detector_transitions PRIMARY KEY (detector_id, sequence),
            CONSTRAINT ck_detector_transitions_order_valid CHECK (sequence > snapshot_sequence AND snapshot_sequence >= 0 AND revision > previous_revision AND format_version > 0),
            CONSTRAINT uq_detector_transitions_detector_id UNIQUE (detector_id, revision),
            CONSTRAINT fk_detector_transitions_detector_id_detectors FOREIGN KEY(detector_id) REFERENCES logs.detectors (id) ON DELETE CASCADE
        )
    """)
    op.execute("""
        CREATE INDEX ix_delivery_exception_load ON logs.delivery_exceptions (source_id, loaded_at)
    """)
    op.execute("""
        CREATE INDEX ix_event_archive_history_uuid ON logs.event_archive_events (source_identity, event_id)
        INCLUDE (event_time, backend_processed_at, kafka_partition, kafka_offset, created_at)
    """)
    op.execute("""
        CREATE INDEX ix_event_archive_processed_record ON logs.event_archive_events (processed_record_id)
    """)
    op.execute("""
        CREATE INDEX ix_history_processing_failures ON logs.processed_kafka_records (source_id, backend_processed_at) WHERE result_status = 'failed'
    """)
    op.execute("""
        CREATE INDEX ix_parsed_logs_history_uuid ON logs.parsed_logs (source_identity, id)
        INCLUDE (event_time_utc, backend_processed_at, kafka_partition, kafka_offset)
    """)
    op.execute("""
        CREATE INDEX ix_parsed_logs_archive_order ON logs.parsed_logs (source_identity, created_at, id)
    """)


def downgrade():
    if op.get_bind().scalar(sa.text("""
        SELECT EXISTS(SELECT FROM logs.detector_replay)
            OR EXISTS(SELECT FROM logs.detector_transitions)
            OR EXISTS(SELECT FROM logs.detector_full_states)
    """)):
        raise RuntimeError("Materialize and verify detector rollback before dropping replay data")
    op.execute("DROP INDEX logs.ix_event_archive_history_uuid")
    op.execute("DROP INDEX logs.ix_event_archive_processed_record")
    op.execute("DROP INDEX logs.ix_history_processing_failures")
    op.execute("DROP INDEX logs.ix_parsed_logs_history_uuid")
    op.execute("DROP INDEX logs.ix_parsed_logs_archive_order")
    op.drop_table("detector_transitions", schema="logs")
    op.drop_table("detector_full_states", schema="logs")
    op.drop_table("detector_replay", schema="logs")
    op.drop_table("aggregate_coverage", schema="logs")
    op.drop_table("delivery_exceptions", schema="logs")
    op.drop_table("delivery_summaries", schema="logs")
    op.drop_table("history_ranges", schema="logs")
    op.drop_table("source_history", schema="logs")
