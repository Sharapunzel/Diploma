"""Legacy source deletion keeps identity until ACL and durable work are settled."""

from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from sqlalchemy import select

from app.api.v1.endpoints.connections import router
from app.core.errors import DomainError
from app.dependencies import get_principal, get_source_service
from app.models import (
    FluentBitAgent,
    FluentBitAgentTopic,
    KafkaConnection,
    KafkaOperationalEvent,
    KafkaProvisioningOperation,
    Normalizer,
    ParsedLog,
    ProcessedKafkaRecord,
    Source,
)
from app.repositories.sqlalchemy import SqlAlchemyUnitOfWork
from app.repositories.sqlalchemy.administration import SqlAlchemyNormalizerRepository
from app.repositories.sqlalchemy.connections import (
    SqlAlchemyKafkaConnectionRepository,
    SqlAlchemySourceRepository,
)
from app.repositories.sqlalchemy.consumers import SqlAlchemyConsumerStateRepository
from app.repositories.sqlalchemy.managed_drain import SqlAlchemyManagedDrainStore
from app.schemas.agents import AgentTopicRequest
from app.schemas.connections import SourceNormalizerUpdate
from app.services.implementations.agents import AgentLifecycleServiceImpl
from app.services.implementations.connections import KafkaConnectionServiceImpl, SourceServiceImpl
from app.services.implementations.legacy_source_drain import LegacySourceDrainService


class Metadata:
    def metadata(self, _config, _timeout):
        return SimpleNamespace(
            cluster_identity="legacy-cluster",
            topics=[SimpleNamespace(name="legacy-events", identity="legacy-generation")],
        )

    def metadata_for_topic(self, _config, _topic, _timeout):
        return SimpleNamespace(
            cluster_identity="legacy-cluster",
            topics=[SimpleNamespace(identity="legacy-generation")],
        )


class Security:
    def client_options(self, _bootstrap):
        return {}


@pytest.mark.parametrize("assigned", [False, True])
@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("gap", [False, True])
def test_legacy_source_removal_tracks_growing_boundary_and_preserves_history(
    isolated_migration_database,
    monkeypatch,
    assigned,
    enabled,
    gap,
):
    _, database = isolated_migration_database
    high = [2]

    class Consumer:
        def __init__(self, _options):
            pass

        def list_topics(self, topic, timeout):
            return SimpleNamespace(
                topics={topic: SimpleNamespace(error=None, partitions={0: object()})}
            )

        def get_watermark_offsets(self, _partition, timeout):
            return 0, high[0]

        def close(self):
            pass

    monkeypatch.setattr("confluent_kafka.Consumer", Consumer)
    monkeypatch.setattr(
        "confluent_kafka.TopicPartition", lambda topic, partition: (topic, partition)
    )
    connection_id, source_id = uuid4(), uuid4()
    agent_id, topic_id = uuid4(), uuid4()
    with database.session_factory() as session:
        normalizer = Normalizer(
            name=f"legacy-rule-{uuid4()}", rule={"format_version": 1, "variants": []}
        )
        session.add_all(
            [
                KafkaConnection(
                    id=connection_id,
                    name=f"legacy-{uuid4()}",
                    cluster_identity="legacy-cluster",
                    bootstrap_servers=["localhost:9092"],
                    security_protocol="PLAINTEXT",
                    extra_config={},
                ),
                normalizer,
            ]
        )
        session.flush()
        source = Source(
            id=source_id,
            source_type="kafka",
            name="Legacy source",
            connection_id=connection_id,
            topic_name="legacy-events",
            kafka_topic_identity="legacy-generation",
            normalizer_id=normalizer.id,
            is_enabled=enabled,
            is_archived=False,
        )
        session.add(source)
        if assigned:
            session.add(
                FluentBitAgent(
                    id=agent_id,
                    name="Old agent",
                    connection_id=connection_id,
                    cluster_identity="legacy-cluster",
                    state="ready",
                    access_revision=1,
                )
            )
            session.flush()
            session.add(
                FluentBitAgentTopic(
                    id=topic_id,
                    agent_id=agent_id,
                    connection_id=connection_id,
                    source_id=source_id,
                    cluster_identity="legacy-cluster",
                    topic_name="legacy-events",
                    topic_identity="legacy-generation",
                    state="ready",
                )
            )
        session.commit()
        now = datetime.now(UTC)
        parsed = ParsedLog(
            source_id=source_id,
            connection_id=connection_id,
            normalizer_version=1,
            normalizer_name=normalizer.name,
            source_name=source.name,
            connection_name=session.get(KafkaConnection, connection_id).name,
            kafka_topic=source.topic_name,
            kafka_partition=0,
            kafka_offset=0,
            deduplication_key=f"legacy-removal-{uuid4()}",
            fluent_bit_collected_at=now,
            backend_received_at=now,
            backend_processed_at=now,
            raw="historical event",
            ecs_data={},
        )
        session.add(parsed)
        session.commit()
        parsed_id = parsed.id
        service = SourceServiceImpl(
            SqlAlchemySourceRepository(session),
            SqlAlchemyKafkaConnectionRepository(session),
            SqlAlchemyNormalizerRepository(session),
            SqlAlchemyUnitOfWork(session),
            Metadata(),
            5,
            agent_lifecycle=AgentLifecycleServiceImpl(session, Metadata(), SimpleNamespace()),
        )
        app = FastAPI()
        app.include_router(router)

        @app.exception_handler(DomainError)
        async def domain_error(_request, exc):
            return JSONResponse({"code": exc.code}, status_code=exc.status_code)

        rights = {"sources.read"}
        app.dependency_overrides[get_principal] = lambda: (
            None,
            None,
            SimpleNamespace(permissions=rights),
        )
        app.dependency_overrides[get_source_service] = lambda: service
        with TestClient(app) as client:
            url = f"/sources/{source_id}"
            links = f"/sources/legacy-links?source_id={source_id}"
            assert client.get(links).json() == [
                {"source_id": str(source_id), "assigned": assigned, "managed": False}
            ]
            assert client.delete(url).status_code == 403
            rights.add("sources.write")
            first = client.delete(url)
            assert first.status_code == 202
            assert first.json()["removal_state"] == ("revoking" if assigned else "draining")
            assert first.json()["is_enabled"]
            assert client.delete(url).json()["removal_state"] == first.json()["removal_state"]
            assert client.get(url).json()["id"] == str(source_id)
            assert not SqlAlchemyConsumerStateRepository(session).archive_recreated(
                source_id, "legacy-generation", "new-generation"
            )
            session.rollback()
            if assigned:
                operation = session.scalar(
                    select(KafkaProvisioningOperation).where(
                        KafkaProvisioningOperation.kind == "remove_topic"
                    )
                )
                assert operation.state == "pending"
                assert session.get(FluentBitAgentTopic, topic_id).state == "removal_pending"
                operation.state = "failed"
                session.get(FluentBitAgent, agent_id).state = "error"
                session.commit()
                blocked_drain = LegacySourceDrainService(
                    SqlAlchemyManagedDrainStore(database), Metadata(), Security(), 5
                )
                assert not blocked_drain.reconcile_one()
                session.expire_all()
                assert session.get(Source, source_id).removal_warning == "acl_revocation_failed"
                retry = client.delete(url)
                assert retry.status_code == 202
                assert retry.json()["removal_state"] == "revoking"
                newer = session.scalar(
                    select(KafkaProvisioningOperation).where(
                        KafkaProvisioningOperation.id != operation.id,
                        KafkaProvisioningOperation.kind == "remove_topic",
                    )
                )
                assert newer is not None and newer.id != operation.id
                newer.state = "succeeded"
                session.delete(session.get(FluentBitAgentTopic, topic_id))
                agent = session.get(FluentBitAgent, agent_id)
                agent.state = "revoked"
                agent.connection_id = None
                session.commit()
            else:
                session.add(
                    FluentBitAgent(
                        id=agent_id,
                        name="Late agent",
                        connection_id=connection_id,
                        cluster_identity="legacy-cluster",
                        state="ready",
                        access_revision=1,
                    )
                )
                session.commit()
                lifecycle = AgentLifecycleServiceImpl(
                    session, Metadata(), SimpleNamespace(kafka_metadata_timeout_seconds=5)
                )
                with pytest.raises(DomainError) as rejected:
                    lifecycle.add_topic(
                        agent_id,
                        AgentTopicRequest(
                            connection_id=connection_id, topic_name="legacy-events", action="attach"
                        ),
                        str(uuid4()),
                    )
                assert rejected.value.code == "source_removal_in_progress"
                session.rollback()
                agent = session.get(FluentBitAgent, agent_id)
                agent.state = "revoked"
                agent.connection_id = None
                session.commit()
        drain = LegacySourceDrainService(
            SqlAlchemyManagedDrainStore(database), Metadata(), Security(), 5
        )
        assert drain.reconcile_one()
        if assigned:
            assert drain.reconcile_one()
        with database.session_factory() as check:
            source = check.get(Source, source_id)
            assert source.removal_boundary["partitions"] == {"0": 2}
            assert source.is_enabled and not source.is_archived
        assert not drain.reconcile_one()  # an empty durable result set is not drained
        now = datetime.now(UTC)
        if gap:
            session.add(
                KafkaOperationalEvent(
                    kind="retention_gap",
                    reason_code="retention_advanced",
                    source_id=source_id,
                    source_identity=source_id,
                    source_name="Legacy source",
                    connection_id=connection_id,
                    connection_identity=connection_id,
                    connection_name=session.get(KafkaConnection, connection_id).name,
                    cluster_identity="legacy-cluster",
                    topic_name="legacy-events",
                    old_topic_identity="legacy-generation",
                    kafka_partition=0,
                    offset_start=1,
                    offset_end=2,
                )
            )
        for offset in (0,) if gap else (0, 1):
            session.add(
                ProcessedKafkaRecord(
                    connection_id=connection_id,
                    connection_identity=connection_id,
                    kafka_topic_identity="legacy-generation",
                    source_id=source_id,
                    normalizer_id=normalizer.id,
                    kafka_topic="legacy-events",
                    kafka_partition=0,
                    kafka_offset=offset,
                    result_status="complete",
                    backend_received_at=now,
                    backend_processed_at=now,
                )
            )
        session.commit()
        high[0] = 3  # an arrival during draining extends the accepted boundary
        assert drain.reconcile_one()
        session.expire_all()
        growing = session.get(Source, source_id)
        assert not growing.is_archived
        assert growing.removal_boundary["partitions"] == {"0": 3}
        assert not drain.reconcile_one()
        session.add(
            ProcessedKafkaRecord(
                connection_id=connection_id,
                connection_identity=connection_id,
                kafka_topic_identity="legacy-generation",
                source_id=source_id,
                normalizer_id=normalizer.id,
                kafka_topic="legacy-events",
                kafka_partition=0,
                kafka_offset=2,
                result_status="complete",
                backend_received_at=now,
                backend_processed_at=now,
            )
        )
        session.commit()
        assert drain.reconcile_one()
        session.expire_all()
        archived = session.get(Source, source_id)
        assert archived.is_archived and not archived.is_enabled
        assert archived.normalizer_id is None
        assert archived.removal_state == "archived"
        assert archived.removal_warning == ("retention_gap_confirmed" if gap else None)
        assert archived.removal_boundary["partitions"] == {"0": 3}
        assert service.list(None, None, None, None, 20, 0)[1] == 0
        assert service.get(source_id).name == "Legacy source"
        assert service.delete(source_id).id == source_id
        with TestClient(app) as client:
            assert client.get("/sources").json()["total"] == 0
            assert client.get(f"/sources/{source_id}").json()["is_archived"]
        assert (
            session.scalar(
                select(ProcessedKafkaRecord).where(ProcessedKafkaRecord.source_id == source_id)
            )
            is not None
        )
        connection_service = KafkaConnectionServiceImpl(
            SqlAlchemyKafkaConnectionRepository(session),
            SqlAlchemyUnitOfWork(session),
            Metadata(),
            5,
        )
        connection_service.delete(connection_id)
        session.expire_all()
        historical = session.get(Source, source_id)
        assert historical.connection_id is None
        assert historical.origin_connection_name is not None
        assert historical.name == "Legacy source"
        persisted_event = session.get(ParsedLog, parsed_id)
        assert persisted_event.source_id == source_id
        assert persisted_event.connection_id is None
        with TestClient(app) as client:
            snapshot = client.get(f"/sources/{source_id}").json()
            assert snapshot["connection_id"] is None
            assert snapshot["origin_connection_name"] == historical.origin_connection_name
            assert snapshot["removal_warning"] == ("retention_gap_confirmed" if gap else None)
        assert (
            session.scalar(
                select(ProcessedKafkaRecord).where(ProcessedKafkaRecord.source_id == source_id)
            )
            is not None
        )


def test_disabled_empty_source_removal_retries_metadata_and_survives_worker_restart(
    isolated_migration_database,
    monkeypatch,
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
            return 0, 0

        def close(self):
            pass

    class FlakyMetadata(Metadata):
        fail_once = True

        def metadata_for_topic(self, *_args):
            if self.fail_once:
                self.fail_once = False
                raise RuntimeError("broker unavailable")
            return super().metadata_for_topic(*_args)

    monkeypatch.setattr("confluent_kafka.Consumer", Consumer)
    monkeypatch.setattr(
        "confluent_kafka.TopicPartition", lambda topic, partition: (topic, partition)
    )
    with database.session_factory() as session:
        normalizer = Normalizer(
            name=f"empty-rule-{uuid4()}", rule={"format_version": 1, "variants": []}
        )
        session.add_all(
            [
                KafkaConnection(
                    id=connection_id,
                    name=f"empty-{uuid4()}",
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
                name="Empty legacy",
                connection_id=connection_id,
                topic_name="legacy-events",
                kafka_topic_identity=None,
                normalizer_id=None,
                is_enabled=False,
                is_archived=False,
            )
        )
        session.commit()
        service = SourceServiceImpl(
            SqlAlchemySourceRepository(session),
            SqlAlchemyKafkaConnectionRepository(session),
            SqlAlchemyNormalizerRepository(session),
            SqlAlchemyUnitOfWork(session),
            Metadata(),
            5,
        )
        blocked = service.delete(source_id)
        assert blocked.removal_state == "draining"
        assert blocked.removal_warning == "normalizer_unavailable"
        assert not blocked.is_enabled
        service.set_normalizer(source_id, SourceNormalizerUpdate(normalizer_id=normalizer.id))
        blocked = service.delete(source_id)
        assert blocked.removal_warning == "topic_identity_unavailable"
        assert not blocked.is_enabled
        assert service.enable(source_id).kafka_topic_identity == "legacy-generation"
        assert service.get(source_id).removal_state == "draining"
        assert service.delete(source_id).is_enabled
        assert service.delete(source_id).removal_state == "draining"
        # A state written by the earlier implementation was left disabled.
        session.get(Source, source_id).is_enabled = False
        session.commit()
    metadata = FlakyMetadata()
    drain = LegacySourceDrainService(SqlAlchemyManagedDrainStore(database), metadata, Security(), 5)
    assert drain.reconcile_one()
    with database.session_factory() as session:
        assert session.get(Source, source_id).is_enabled
    assert not drain.reconcile_one()
    with database.session_factory() as session:
        assert session.get(Source, source_id).removal_warning == "kafka_metadata_unavailable"
    assert drain.reconcile_one()
    restarted = LegacySourceDrainService(
        SqlAlchemyManagedDrainStore(database), metadata, Security(), 5
    )
    assert restarted.reconcile_one()
    with database.session_factory() as session:
        source = session.get(Source, source_id)
        assert source.is_archived and not source.is_enabled
        assert source.removal_boundary["partitions"] == {"0": 0}
