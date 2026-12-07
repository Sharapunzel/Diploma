"""Risk decisions never relax coverage of accepted broker offsets."""

from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

from test_fix_task55_7 import Metadata
from test_managed_agent_fix52_2 import _source

from app.api.v1.endpoints.managed_agents import _input
from app.models import ManagedIngestUncertain, ManagedInput, ProcessedKafkaRecord, Source
from app.repositories.sqlalchemy.managed_agents import SqlAlchemyManagedAgentRepository
from app.repositories.sqlalchemy.managed_drain import SqlAlchemyManagedDrainStore
from app.repositories.sqlalchemy.telemetry import SqlAlchemyTelemetryRepository
from app.services.implementations.ingest_telemetry import IngestTelemetryReadService
from app.services.implementations.managed_agents import ManagedAgentService
from app.services.implementations.managed_drain import ManagedDrainService


def test_accepted_risk_keeps_every_partition_offset_required(
    isolated_migration_database,
    monkeypatch,
):
    _, database = isolated_migration_database
    agent_id, _, input_id, source_id, normalizer_id = _source(database)
    delivery_id = uuid4()
    with database.session_factory() as session:
        session.add(
            ManagedIngestUncertain(
                input_id=input_id, delivery_id=delivery_id, payload_hash="unknown"
            )
        )
        session.commit()
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        service.revoke_agent(agent_id)
        assert service.remove_input(input_id).state == "draining"

    class Consumer:
        def __init__(self, _options):
            pass

        def list_topics(self, topic, timeout):
            return SimpleNamespace(
                topics={topic: SimpleNamespace(error=None, partitions={0: object(), 1: object()})}
            )

        def get_watermark_offsets(self, _partition, timeout):
            return 0, 2

        def close(self):
            pass

    monkeypatch.setattr("confluent_kafka.Consumer", Consumer)
    monkeypatch.setattr(
        "confluent_kafka.TopicPartition", lambda topic, partition: (topic, partition)
    )

    def worker():
        return ManagedDrainService(
            SqlAlchemyManagedDrainStore(database),
            Metadata(),
            SimpleNamespace(client_options=lambda _bootstrap: {}),
            5,
        )

    assert not worker().reconcile_one()
    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        accepted = service.accept_unconfirmed_delivery_risk(input_id)
        assert accepted.warning is None
        assert accepted.uncertain_delivery_risk_accepted_at is not None
        assert _input(accepted)["warning"] is None
        assert (
            IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session)).source(source_id)[
                "input_warning"
            ]
            is None
        )
        source = session.get(Source, source_id)
        now = datetime.now(UTC)
        for partition, offset in ((0, 0), (0, 1), (1, 0)):
            session.add(
                ProcessedKafkaRecord(
                    connection_id=source.connection_id,
                    connection_identity=source.connection_id,
                    kafka_topic_identity=source.kafka_topic_identity,
                    source_id=source_id,
                    normalizer_id=normalizer_id,
                    kafka_topic=source.topic_name,
                    kafka_partition=partition,
                    kafka_offset=offset,
                    result_status="complete",
                    backend_received_at=now,
                    backend_processed_at=now,
                )
            )
        session.commit()
    drain = worker()
    assert drain.reconcile_one()  # Capture the two-partition boundary.
    assert not drain.reconcile_one()  # Partition 1 still lacks offset 1.
    with database.session_factory() as session:
        entry = session.get(ManagedInput, input_id)
        source = session.get(Source, source_id)
        assert entry.drain_boundary["partitions"] == {"0": 2, "1": 2}
        assert entry.drain_warning == "offset_history_incomplete"
        assert entry.warning is None
        assert not source.is_archived and source.normalizer_id == normalizer_id
        assert session.get(ManagedIngestUncertain, (input_id, delivery_id)) is not None
        now = datetime.now(UTC)
        session.add(
            ProcessedKafkaRecord(
                connection_id=source.connection_id,
                connection_identity=source.connection_id,
                kafka_topic_identity=source.kafka_topic_identity,
                source_id=source_id,
                normalizer_id=normalizer_id,
                kafka_topic=source.topic_name,
                kafka_partition=1,
                kafka_offset=1,
                result_status="complete",
                backend_received_at=now,
                backend_processed_at=now,
            )
        )
        session.commit()
    assert worker().reconcile_one()
    with database.session_factory() as session:
        entry = session.get(ManagedInput, input_id)
        assert entry.state == "removed"
        assert entry.warning is None
        assert entry.uncertain_delivery_risk_accepted_at is not None
        assert entry.drain_warning == "delivery_outcome_unknown"
        assert (
            IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session)).source(source_id)[
                "input_warning"
            ]
            is None
        )
        assert session.get(Source, source_id).is_archived
        assert session.get(ManagedIngestUncertain, (input_id, delivery_id)) is not None
