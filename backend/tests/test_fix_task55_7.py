"""Unknown deliveries and historical generations have explicit, durable exits."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from sqlalchemy import select
from test_legacy_source_removal55 import Metadata as LegacyMetadata
from test_legacy_source_removal55 import Security
from test_managed_agent_fix52_2 import _batch, _source

from app.agent_ingest_app import AgentIngestService
from app.api.v1.endpoints.connections import router as sources_router
from app.api.v1.endpoints.managed_agents import router as agents_router
from app.core.errors import DomainError
from app.dependencies import get_managed_agent_service, get_principal, get_source_service
from app.models import (
    AgentDelivery,
    KafkaConnection,
    ManagedIngestUncertain,
    ManagedInput,
    Normalizer,
    ProcessedKafkaRecord,
    Source,
)
from app.repositories.sqlalchemy import SqlAlchemyUnitOfWork
from app.repositories.sqlalchemy.administration import SqlAlchemyNormalizerRepository
from app.repositories.sqlalchemy.connections import (
    SqlAlchemyKafkaConnectionRepository,
    SqlAlchemySourceRepository,
)
from app.repositories.sqlalchemy.managed_agents import SqlAlchemyManagedAgentRepository
from app.repositories.sqlalchemy.managed_drain import (
    SqlAlchemyManagedDrainStore,
    SqlAlchemyManagedDrainUnit,
)
from app.repositories.sqlalchemy.telemetry import SqlAlchemyTelemetryRepository
from app.services.implementations.connections import SourceServiceImpl
from app.services.implementations.ingest_telemetry import (
    TAIL_SKIP_WARNING,
    IngestTelemetryReadService,
)
from app.services.implementations.legacy_source_drain import LegacySourceDrainService
from app.services.implementations.managed_agents import ManagedAgentService
from app.services.implementations.managed_drain import ManagedDrainService


class Metadata:
    def metadata_for_topic(self, *_args):
        return SimpleNamespace(
            cluster_identity="synthetic-cluster",
            topics=[SimpleNamespace(identity="synthetic-topic-identity")],
        )


def _app(router, dependency, service, rights):
    app = FastAPI()
    app.include_router(router)

    @app.exception_handler(DomainError)
    async def domain_error(_request, exc):
        return JSONResponse({"code": exc.code}, status_code=exc.status_code)

    app.dependency_overrides[get_principal] = lambda: (
        None,
        None,
        SimpleNamespace(permissions=rights),
    )
    app.dependency_overrides[dependency] = lambda: service
    return app


@pytest.mark.parametrize("durable_ack,preaccepted", [(False, False), (True, False), (True, True)])
def test_revoked_uncertain_delivery_has_proof_or_explicit_risk_exit(
    isolated_migration_database,
    monkeypatch,
    durable_ack,
    preaccepted,
):
    _, database = isolated_migration_database
    agent_id, secrets, input_id, source_id, normalizer_id = _source(database)
    batch = _batch(agent_id, input_id, source_id)
    delivery_id = batch.records[0].delivery_id

    class UnconfirmedProducer:
        def publish(self, *_args):
            if not durable_ack:
                raise RuntimeError("failed before publication")
            return False

    ingest = AgentIngestService(database, UnconfirmedProducer())
    with pytest.raises(HTTPException) as unknown:
        ingest.publish(batch)
    assert unknown.value.status_code == 503
    ingest.workers.shutdown(wait=True)

    high = 1 if durable_ack else 0

    class Consumer:
        def __init__(self, _options):
            pass

        def list_topics(self, topic, timeout):
            return SimpleNamespace(
                topics={topic: SimpleNamespace(error=None, partitions={0: object()})}
            )

        def get_watermark_offsets(self, _partition, timeout):
            return 0, high

        def close(self):
            pass

    monkeypatch.setattr("confluent_kafka.Consumer", Consumer)
    monkeypatch.setattr(
        "confluent_kafka.TopicPartition", lambda topic, partition: (topic, partition)
    )
    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        expected_tail = TAIL_SKIP_WARNING if not durable_ack or preaccepted else None
        session.get(ManagedInput, input_id).warning = expected_tail
        session.commit()
        service.revoke_agent(agent_id)
        assert service.remove_input(input_id).state == "draining"
        assert service.remove_input(input_id).state == "draining"
        rights = {"agents.read"}
        app = _app(agents_router, get_managed_agent_service, service, rights)
        url = f"/managed-agents/inputs/{input_id}/accept-unconfirmed-delivery"
        with TestClient(app) as client:
            assert client.post(url).status_code == 403
        assert session.get(ManagedIngestUncertain, (input_id, delivery_id)) is not None
        if durable_ack:
            now = datetime.now(UTC)
            source = session.get(Source, source_id)
            record = ProcessedKafkaRecord(
                connection_id=source.connection_id,
                connection_identity=source.connection_id,
                kafka_topic_identity=source.kafka_topic_identity,
                source_id=source_id,
                normalizer_id=normalizer_id,
                kafka_topic=source.topic_name,
                kafka_partition=0,
                kafka_offset=0,
                result_status="complete",
                backend_received_at=now,
                backend_processed_at=now,
            )
            session.add(record)
            session.flush()
            session.add(
                AgentDelivery(
                    agent_id=agent_id,
                    source_id=source_id,
                    delivery_id=delivery_id,
                    processed_record_id=record.id,
                    result_status="complete",
                )
            )
            session.commit()
            if preaccepted:
                assert (
                    service.accept_unconfirmed_delivery_risk(
                        input_id
                    ).uncertain_delivery_risk_accepted_at
                    is not None
                )
        else:
            with pytest.raises(DomainError):
                service.authenticate(agent_id, secrets["control_secret"])

    def worker():
        return ManagedDrainService(
            SqlAlchemyManagedDrainStore(database),
            Metadata(),
            SimpleNamespace(client_options=lambda _bootstrap: {}),
            5,
        )

    drain = worker()
    assert drain.reconcile_one() is durable_ack
    with database.session_factory() as session:
        entry = session.get(ManagedInput, input_id)
        if durable_ack:
            assert entry.drain_boundary is not None
        else:
            assert entry.drain_warning == "delivery_outcome_unknown"
        assert not session.get(Source, source_id).is_archived
        if not durable_ack:
            rights.add("sources.write")
            service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
            app = _app(agents_router, get_managed_agent_service, service, rights)
            with TestClient(app) as client:
                accepted = client.post(url)
                assert accepted.json()["drain_warning"] == "delivery_outcome_unknown"
                assert accepted.json()["warning"] == TAIL_SKIP_WARNING
                assert accepted.json()["uncertain_delivery_risk_accepted_at"] is not None
                assert (
                    IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session)).source(
                        source_id
                    )["input_warning"]
                    == TAIL_SKIP_WARNING
                )
                assert (
                    client.post(url).json()["uncertain_delivery_risk_accepted_at"]
                    == accepted.json()["uncertain_delivery_risk_accepted_at"]
                )
    restarted = worker()
    assert restarted.reconcile_one()
    if not durable_ack:
        assert worker().reconcile_one()
    with database.session_factory() as session:
        entry = session.get(ManagedInput, input_id)
        source = session.get(Source, source_id)
        assert entry.state == "removed" and source.is_archived
        assert source.id == source_id and source.normalizer_id is None
        if durable_ack:
            assert session.get(ManagedIngestUncertain, (input_id, delivery_id)) is None
            assert (
                session.scalar(
                    select(AgentDelivery).where(AgentDelivery.delivery_id == delivery_id)
                )
                is not None
            )
            assert entry.drain_warning is None
            assert entry.warning == expected_tail
            assert (entry.uncertain_delivery_risk_accepted_at is not None) is preaccepted
        else:
            assert session.get(ManagedIngestUncertain, (input_id, delivery_id)) is not None
            assert entry.drain_warning == "delivery_outcome_unknown"
            assert entry.uncertain_delivery_risk_accepted_at is not None
            assert entry.warning == TAIL_SKIP_WARNING
            assert (
                IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session)).source(
                    source_id
                )["input_warning"]
                == TAIL_SKIP_WARNING
            )
    assert not worker().reconcile_one()


def test_older_result_with_reused_delivery_id_does_not_clear_new_marker(
    isolated_migration_database,
):
    _, database = isolated_migration_database
    agent_id, _, input_id, source_id, normalizer_id = _source(database)
    delivery_id = uuid4()
    with database.session_factory() as session:
        source = session.get(Source, source_id)
        old = datetime.now(UTC) - timedelta(days=1)
        record = ProcessedKafkaRecord(
            connection_id=source.connection_id,
            connection_identity=source.connection_id,
            kafka_topic_identity=source.kafka_topic_identity,
            source_id=source_id,
            normalizer_id=normalizer_id,
            kafka_topic=source.topic_name,
            kafka_partition=0,
            kafka_offset=0,
            result_status="complete",
            backend_received_at=old,
            backend_processed_at=old,
        )
        session.add(record)
        session.flush()
        session.add(
            AgentDelivery(
                agent_id=agent_id,
                source_id=source_id,
                delivery_id=delivery_id,
                processed_record_id=record.id,
                result_status="complete",
            )
        )
        session.commit()
        session.add(
            ManagedIngestUncertain(
                input_id=input_id, delivery_id=delivery_id, payload_hash="new-payload"
            )
        )
        session.commit()
        unit = SqlAlchemyManagedDrainUnit(session)
        assert unit.reconcile_uncertain(input_id, agent_id, source_id)
        session.commit()
        assert session.get(ManagedIngestUncertain, (input_id, delivery_id)) is not None


@pytest.mark.parametrize("has_history", [False, True])
def test_legacy_null_identity_exposes_safe_resolution(
    isolated_migration_database,
    monkeypatch,
    has_history,
):
    _, database = isolated_migration_database
    connection_id, source_id = uuid4(), uuid4()

    class Consumer:
        def __init__(self, _options):
            pass

        def list_topics(self, topic, timeout):
            return SimpleNamespace(
                topics={topic: SimpleNamespace(error=None, partitions={0: object()})}
            )

        def get_watermark_offsets(self, _partition, timeout):
            return 0, 1

        def close(self):
            pass

    monkeypatch.setattr("confluent_kafka.Consumer", Consumer)
    monkeypatch.setattr(
        "confluent_kafka.TopicPartition", lambda topic, partition: (topic, partition)
    )
    with database.session_factory() as session:
        normalizer = Normalizer(
            name=f"history-rule-{uuid4()}", rule={"format_version": 1, "variants": []}
        )
        session.add_all(
            [
                KafkaConnection(
                    id=connection_id,
                    name=f"history-{uuid4()}",
                    cluster_identity="legacy-cluster",
                    bootstrap_servers=["localhost:9092"],
                    security_protocol="PLAINTEXT",
                    extra_config={},
                ),
                normalizer,
            ]
        )
        session.flush()
        session.add(
            Source(
                id=source_id,
                source_type="kafka",
                name="Historical source",
                connection_id=connection_id,
                topic_name="legacy-events",
                kafka_topic_identity=None,
                normalizer_id=normalizer.id,
                is_enabled=False,
                is_archived=False,
            )
        )
        if has_history:
            now = datetime.now(UTC)
            session.add(
                ProcessedKafkaRecord(
                    connection_id=connection_id,
                    connection_identity=connection_id,
                    kafka_topic_identity=None,
                    source_id=source_id,
                    normalizer_id=normalizer.id,
                    kafka_topic="legacy-events",
                    kafka_partition=0,
                    kafka_offset=0,
                    result_status="complete",
                    backend_received_at=now,
                    backend_processed_at=now,
                )
            )
        session.commit()
        service = SourceServiceImpl(
            SqlAlchemySourceRepository(session),
            SqlAlchemyKafkaConnectionRepository(session),
            SqlAlchemyNormalizerRepository(session),
            SqlAlchemyUnitOfWork(session),
            LegacyMetadata(),
            5,
        )
        rights = {"sources.read"}
        app = _app(sources_router, get_source_service, service, rights)
        delete_url = f"/sources/{source_id}"
        archive_url = f"{delete_url}/archive-unknown-history"
        with TestClient(app) as client:
            assert client.delete(delete_url).status_code == 403
            rights.add("sources.write")
            response = client.delete(delete_url)
            assert response.status_code == 202
            assert response.json()["removal_warning"] == (
                None if has_history else "topic_identity_unavailable"
            )
            assert client.delete(delete_url).json()["removal_warning"] == (
                None if has_history else "topic_identity_unavailable"
            )
            if has_history:
                assert client.post(f"{delete_url}/enable").status_code == 409
                assert client.post(archive_url).status_code == 404
            else:
                assert client.post(archive_url).status_code == 404
                assert client.post(f"{delete_url}/enable").status_code == 200
                assert service.get(source_id).kafka_topic_identity == "legacy-generation"
        if has_history:
            assert session.get(Source, source_id).origin_connection_name is not None
            assert not session.get(Source, source_id).is_archived
            assert session.get(Source, source_id).normalizer_id == normalizer.id
            assert (
                session.scalar(
                    select(ProcessedKafkaRecord).where(ProcessedKafkaRecord.source_id == source_id)
                )
                is not None
            )
        else:
            assert session.get(Source, source_id).removal_state == "draining"
    with database.session_factory() as reopened:
        persisted = reopened.get(Source, source_id)
        assert persisted.id == source_id
        assert persisted.name == "Historical source"
        if has_history:
            assert not persisted.is_archived
            assert persisted.origin_connection_name is not None
            assert persisted.removal_warning is None
            assert persisted.removal_unknown_checked_at is None
            assert persisted.normalizer_id == normalizer.id
            assert (
                reopened.scalar(
                    select(ProcessedKafkaRecord.id).where(
                        ProcessedKafkaRecord.source_id == source_id
                    )
                )
                is not None
            )
        else:
            assert not persisted.is_archived
            assert persisted.kafka_topic_identity == "legacy-generation"
    if has_history:
        drain = LegacySourceDrainService(
            SqlAlchemyManagedDrainStore(database), LegacyMetadata(), Security(), 5
        )
        assert not drain.reconcile_one()
        with database.session_factory() as session:
            blocked = session.get(Source, source_id)
            assert not blocked.is_archived
            assert blocked.normalizer_id == normalizer.id
            assert blocked.removal_warning == "identity_history_unknown"
            assert blocked.removal_unknown_checked_at is not None
