import os
import time
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic, _ConsumerGroupTopicPartitions
from cryptography.fernet import Fernet
from fastapi.testclient import TestClient
from sqlalchemy import select
from test_auth_foundation import admin_headers, create_normalizer, login

from app.agent_kafka_admin import AgentKafkaAdminProfile, ConfluentAgentKafkaAdmin
from app.agent_provisioner import AgentProvisioner
from app.config import Settings
from app.db import Database
from app.kafka import ConfluentKafkaMetadataClient, KafkaConnectionConfig, KafkaMetadataError
from app.kafka_security import KafkaSecurityProfile
from app.main import create_app
from app.models import (
    FluentBitAgent,
    FluentBitAgentTopic,
    KafkaConnection,
    KafkaOperationalEvent,
    Normalizer,
    ParsedLog,
    ProcessedKafkaRecord,
    Source,
)
from app.services.implementations.wal_guard import CaptureGuard, CaptureStatus


@pytest.fixture(autouse=True)
def stage1_kafka_capture_dependency(monkeypatch):
    """Stage-1 broker tests isolate Kafka; TASK-30 checks WAL in its own gate."""
    from datetime import UTC, datetime

    monkeypatch.setattr(
        CaptureGuard,
        "status",
        lambda self: CaptureStatus(
            True,
            "ready",
            0,
            1024 * 1024 * 1024,
            "0/0",
            datetime.now(UTC),
        ),
    )


def kafka_test_profile() -> KafkaSecurityProfile | None:
    password_file = os.getenv("KAFKA_TEST_READER_PASSWORD_FILE")
    if not password_file:
        return None
    ca_file = os.getenv("KAFKA_TEST_CA_FILE")
    return KafkaSecurityProfile(
        os.getenv("KAFKA_TEST_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
        "diploma-reader",
        Path(password_file),
        Path(ca_file) if ca_file else None,
        tuple(
            item.strip()
            for item in os.getenv(
                "KAFKA_TEST_DEV_ALLOWED_BOOTSTRAP_SERVERS",
                "127.0.0.1:9092,localhost:9092,[::1]:9092,kafka:9092",
            ).split(",")
            if item.strip()
        ),
    )


def kafka_test_admin_config() -> dict[str, str]:
    result = {
        "bootstrap.servers": os.getenv("KAFKA_TEST_BOOTSTRAP_SERVERS", "localhost:9092"),
        "security.protocol": os.getenv("KAFKA_TEST_SECURITY_PROTOCOL", "PLAINTEXT"),
    }
    password_file = os.getenv("KAFKA_TEST_ADMIN_PASSWORD_FILE")
    if password_file:
        result.update(
            {
                "sasl.mechanism": "SCRAM-SHA-512",
                "sasl.username": "diploma-kafka-admin",
                "sasl.password": Path(password_file).read_text(encoding="utf-8").strip(),
            }
        )
    if ca_file := os.getenv("KAFKA_TEST_CA_FILE"):
        result["ssl.ca.location"] = ca_file
    return result


@pytest.fixture(scope="module")
def integration_database():
    raw_url = os.environ["TEST_DATABASE_URL"]
    database = Database(raw_url)
    yield database
    database.dispose()


@pytest.fixture
def integration_client(integration_database, tmp_path):
    from test_auth_foundation import clear_auth_state, run_alembic

    run_alembic(os.environ["TEST_DATABASE_URL"], "upgrade", "head")
    clear_auth_state(integration_database)
    profile = kafka_test_profile()
    credentials_key_file = tmp_path / "agent-credentials.key"
    credentials_key_file.write_bytes(Fernet.generate_key())
    settings = Settings(
        environment="test",
        database_url=os.environ["TEST_DATABASE_URL"],
        kafka_security_protocol=profile.protocol if profile else None,
        kafka_runtime_username=profile.username if profile else None,
        kafka_runtime_password_file=profile.password_file if profile else None,
        kafka_ca_file=profile.ca_file if profile else None,
        kafka_dev_allowed_bootstrap_servers=list(profile.dev_allowed_bootstrap_servers)
        if profile
        else [],
        agent_credentials_key_file=credentials_key_file,
    )
    with TestClient(create_app(settings, database=integration_database)) as client:
        yield client
    clear_auth_state(integration_database)


def test_real_kafka_metadata_adapter():
    bootstrap_servers = tuple(
        item.strip()
        for item in os.getenv("KAFKA_TEST_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
        if item.strip()
    )
    assert bootstrap_servers

    metadata = ConfluentKafkaMetadataClient(kafka_test_profile()).metadata(
        KafkaConnectionConfig(bootstrap_servers, "PLAINTEXT"),
        timeout=5,
    )

    assert metadata.broker_count >= 1
    assert metadata.cluster_identity
    assert all(topic.name for topic in metadata.topics)


def test_real_kafka_api_source_lifecycle(integration_client, integration_database):
    bootstrap = os.getenv("KAFKA_TEST_BOOTSTRAP_SERVERS", "localhost:9092")
    topic_name = f"diploma-task4-{uuid4().hex}"
    admin = AdminClient(kafka_test_admin_config())
    create_future = admin.create_topics(
        [NewTopic(topic_name, num_partitions=1, replication_factor=1)]
    )[topic_name]
    create_future.result(10)
    connection_id = None
    source_id = None
    headers = None
    try:
        headers = admin_headers(integration_client, integration_database)
        connection_response = integration_client.post(
            "/api/v1/kafka-connections",
            json={"name": f"real-{uuid4().hex}", "bootstrap_servers": [bootstrap]},
            headers=headers,
        )
        assert connection_response.status_code == 201, connection_response.text
        connection = connection_response.json()
        connection_id = connection["id"]
        assert (
            integration_client.post(
                f"/api/v1/kafka-connections/{connection_id}/test", headers=headers
            ).status_code
            == 200
        )
        deadline = time.monotonic() + 10
        while True:
            topics = integration_client.get(
                f"/api/v1/kafka-connections/{connection_id}/topics"
            ).json()
            if any(item["name"] == topic_name for item in topics["items"]):
                break
            if time.monotonic() >= deadline:
                raise AssertionError("created Kafka topic did not appear in metadata")
            time.sleep(0.1)
        sources = integration_client.get(f"/api/v1/sources?connection_id={connection_id}").json()
        assert sources["total"] == 0
        normalizer = create_normalizer(integration_client, headers, f"real-{uuid4().hex}")
        source_response = integration_client.post(
            "/api/v1/sources",
            json={
                "name": f"source-{uuid4().hex}",
                "connection_id": connection_id,
                "topic_name": topic_name,
            },
            headers=headers,
        )
        assert source_response.status_code == 201, source_response.text
        source = source_response.json()
        source_id = source["id"]
        assert source["is_enabled"] is False and source["normalizer_id"] is None
        assert (
            integration_client.get(f"/api/v1/kafka-connections/{connection_id}/topics").json()[
                "total"
            ]
            >= 1
        )
        assigned = integration_client.put(
            f"/api/v1/sources/{source_id}/normalizer",
            json={"normalizer_id": normalizer["id"]},
            headers=headers,
        )
        assert assigned.status_code == 200, assigned.text
        enabled = integration_client.post(f"/api/v1/sources/{source_id}/enable", headers=headers)
        assert enabled.status_code == 200, enabled.text
        assert enabled.json()["is_enabled"] is True
        disabled = integration_client.post(f"/api/v1/sources/{source_id}/disable", headers=headers)
        assert disabled.status_code == 200 and disabled.json()["is_enabled"] is False
    finally:
        if source_id is not None and headers is not None:
            integration_client.delete(f"/api/v1/sources/{source_id}", headers=headers)
        if connection_id is not None and headers is not None:
            integration_client.delete(f"/api/v1/kafka-connections/{connection_id}", headers=headers)
        delete_error = None
        try:
            admin.delete_topics([topic_name])[topic_name].result(10)
        except KafkaException as error:
            if error.args[0].code() != KafkaError.UNKNOWN_TOPIC_OR_PART:
                delete_error = error
        if delete_error is not None:
            raise delete_error


@pytest.mark.parametrize("assigned", [False, True])
def test_real_kafka_legacy_removal_extends_boundary_before_archive(
    integration_database,
    assigned,
):
    """A new broker offset after the first boundary remains required work."""
    from datetime import UTC, datetime

    from test_auth_foundation import run_alembic

    from app.repositories.sqlalchemy import SqlAlchemyUnitOfWork
    from app.repositories.sqlalchemy.connections import SqlAlchemyKafkaConnectionRepository
    from app.repositories.sqlalchemy.managed_drain import SqlAlchemyManagedDrainStore
    from app.services.implementations.connections import KafkaConnectionServiceImpl
    from app.services.implementations.legacy_source_drain import LegacySourceDrainService

    run_alembic(os.environ["TEST_DATABASE_URL"], "upgrade", "head")
    profile = kafka_test_profile()
    assert profile is not None
    bootstrap = os.environ["KAFKA_TEST_BOOTSTRAP_SERVERS"]
    topic_name = f"diploma-removal-growth-{uuid4().hex}"
    admin = AdminClient(kafka_test_admin_config())
    admin.create_topics([NewTopic(topic_name, num_partitions=1, replication_factor=1)])[
        topic_name
    ].result(10)
    producer = Producer(kafka_test_admin_config())
    source_id, connection_id = uuid4(), uuid4()
    try:
        metadata = ConfluentKafkaMetadataClient(profile)
        config = KafkaConnectionConfig((bootstrap,), profile.protocol)
        deadline = time.monotonic() + 10
        while True:
            snapshot = metadata.metadata_for_topic(config, topic_name, 5)
            if snapshot.topics and snapshot.topics[0].identity:
                break
            if time.monotonic() >= deadline:
                raise AssertionError("new Kafka topic identity unavailable")
            time.sleep(0.1)
        identity = snapshot.topics[0].identity
        for offset in range(2):
            producer.produce(topic_name, f"initial-{offset}".encode())
        assert producer.flush(10) == 0
        with integration_database.session_factory() as session:
            normalizer = Normalizer(
                name=f"growth-rule-{uuid4()}", rule={"format_version": 1, "variants": []}
            )
            session.add_all(
                [
                    KafkaConnection(
                        id=connection_id,
                        name=f"growth-{uuid4()}",
                        cluster_identity=snapshot.cluster_identity,
                        bootstrap_servers=[bootstrap],
                        security_protocol=profile.protocol,
                        extra_config={},
                    ),
                    normalizer,
                ]
            )
            session.flush()
            source = Source(
                id=source_id,
                source_type="kafka",
                name="Growth source",
                connection_id=connection_id,
                topic_name=topic_name,
                kafka_topic_identity=identity,
                normalizer_id=normalizer.id,
                is_enabled=True,
                is_archived=False,
                removal_state="revoking" if assigned else "draining",
            )
            session.add(source)
            if assigned:
                agent = FluentBitAgent(
                    id=uuid4(),
                    name=f"growth-agent-{uuid4()}",
                    connection_id=connection_id,
                    cluster_identity=snapshot.cluster_identity,
                    state="ready",
                    access_revision=1,
                )
                session.add(agent)
                session.flush()
                session.add(
                    FluentBitAgentTopic(
                        id=uuid4(),
                        agent_id=agent.id,
                        connection_id=connection_id,
                        source_id=source_id,
                        cluster_identity=snapshot.cluster_identity,
                        topic_name=topic_name,
                        topic_identity=identity,
                        state="removal_pending",
                    )
                )
            session.commit()
            normalizer_id = normalizer.id
        drain = LegacySourceDrainService(
            SqlAlchemyManagedDrainStore(integration_database), metadata, profile, 5
        )
        if assigned:
            assert not drain.reconcile_one()  # ACL assignment still exists.
            with integration_database.session_factory() as session:
                session.delete(
                    session.scalar(
                        select(FluentBitAgentTopic).where(
                            FluentBitAgentTopic.source_id == source_id
                        )
                    )
                )
                session.commit()
            assert drain.reconcile_one()  # Confirmed revoke enters draining.
        assert drain.reconcile_one()
        with integration_database.session_factory() as session:
            assert session.get(Source, source_id).removal_boundary["partitions"] == {"0": 2}
            now = datetime.now(UTC)
            for offset in range(2):
                session.add(
                    ProcessedKafkaRecord(
                        connection_id=connection_id,
                        connection_identity=connection_id,
                        kafka_topic_identity=identity,
                        source_id=source_id,
                        normalizer_id=normalizer_id,
                        kafka_topic=topic_name,
                        kafka_partition=0,
                        kafka_offset=offset,
                        result_status="complete",
                        backend_received_at=now,
                        backend_processed_at=now,
                    )
                )
            session.commit()
        producer.produce(topic_name, b"arrived-during-drain")
        assert producer.flush(10) == 0
        assert drain.reconcile_one()
        with integration_database.session_factory() as session:
            source = session.get(Source, source_id)
            assert not source.is_archived
            assert source.removal_boundary["partitions"] == {"0": 3}
            now = datetime.now(UTC)
            session.add(
                ProcessedKafkaRecord(
                    connection_id=connection_id,
                    connection_identity=connection_id,
                    kafka_topic_identity=identity,
                    source_id=source_id,
                    normalizer_id=normalizer_id,
                    kafka_topic=topic_name,
                    kafka_partition=0,
                    kafka_offset=2,
                    result_status="complete",
                    backend_received_at=now,
                    backend_processed_at=now,
                )
            )
            session.commit()
        assert drain.reconcile_one()
        with integration_database.session_factory() as session:
            assert session.get(Source, source_id).is_archived
            if assigned:
                session.delete(
                    session.scalar(
                        select(FluentBitAgent).where(FluentBitAgent.connection_id == connection_id)
                    )
                )
                session.commit()
            KafkaConnectionServiceImpl(
                SqlAlchemyKafkaConnectionRepository(session),
                SqlAlchemyUnitOfWork(session),
                metadata,
                5,
            ).delete(connection_id)
    finally:
        producer.flush(5)
        admin.delete_topics([topic_name])[topic_name].result(10)


def test_real_kafka_disabled_legacy_source_processes_backlog_during_removal(
    integration_database,
):
    from test_auth_foundation import clear_auth_state, run_alembic

    from app.repositories.sqlalchemy.managed_drain import SqlAlchemyManagedDrainStore
    from app.services.implementations.legacy_source_drain import LegacySourceDrainService

    bootstrap = os.environ["KAFKA_TEST_BOOTSTRAP_SERVERS"]
    topic_name = f"diploma-disabled-removal-{uuid4().hex}"
    admin = AdminClient(kafka_test_admin_config())
    admin.create_topics([NewTopic(topic_name, num_partitions=1, replication_factor=1)])[
        topic_name
    ].result(10)
    run_alembic(os.environ["TEST_DATABASE_URL"], "upgrade", "head")
    clear_auth_state(integration_database)
    profile = kafka_test_profile()
    assert profile is not None
    settings = Settings(
        environment="test",
        database_url=os.environ["TEST_DATABASE_URL"],
        kafka_consumer_poll_timeout_seconds=0.1,
        kafka_consumer_retry_delay_seconds=0.1,
        kafka_supervisor_sync_seconds=0.1,
        kafka_security_protocol=profile.protocol,
        kafka_runtime_username=profile.username,
        kafka_runtime_password_file=profile.password_file,
        kafka_ca_file=profile.ca_file,
        kafka_dev_allowed_bootstrap_servers=list(profile.dev_allowed_bootstrap_servers),
    )
    source_id = None
    normalizer_id = None
    try:
        with TestClient(
            create_app(settings, database=integration_database, start_consumers=True)
        ) as client:
            headers = admin_headers(client, integration_database)
            connection = client.post(
                "/api/v1/kafka-connections",
                json={
                    "name": f"disabled-removal-{uuid4().hex}",
                    "bootstrap_servers": [bootstrap],
                },
                headers=headers,
            )
            assert connection.status_code == 201, connection.text
            normalizer = create_normalizer(client, headers, f"disabled-removal-{uuid4().hex}")
            normalizer_id = normalizer["id"]
            source = client.post(
                "/api/v1/sources",
                json={
                    "name": f"disabled-removal-{uuid4().hex}",
                    "connection_id": connection.json()["id"],
                    "topic_name": topic_name,
                },
                headers=headers,
            )
            assert source.status_code == 201, source.text
            source_id = source.json()["id"]
            assert (
                client.put(
                    f"/api/v1/sources/{source_id}/normalizer",
                    json={
                        "normalizer_id": normalizer_id,
                    },
                    headers=headers,
                ).status_code
                == 200
            )
            assert (
                client.post(f"/api/v1/sources/{source_id}/enable", headers=headers).status_code
                == 200
            )
            assert (
                client.post(f"/api/v1/sources/{source_id}/disable", headers=headers).status_code
                == 200
            )
            producer = Producer(kafka_test_admin_config())
            producer.produce(
                topic_name, b'{"timestamp":"2026-03-02T11:59:00Z","log":"disabled backlog"}'
            )
            assert producer.flush(10) == 0
            with integration_database.session_factory() as session:
                assert (
                    session.scalar(
                        select(ProcessedKafkaRecord.id).where(
                            ProcessedKafkaRecord.source_id == UUID(source_id)
                        )
                    )
                    is None
                )
            removal = client.delete(f"/api/v1/sources/{source_id}", headers=headers)
            assert removal.status_code == 202, removal.text
            assert removal.json()["removal_state"] == "draining"
            assert removal.json()["is_enabled"]
            drain = LegacySourceDrainService(
                SqlAlchemyManagedDrainStore(integration_database),
                ConfluentKafkaMetadataClient(profile),
                profile,
                5,
            )
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                drain.reconcile_one()
                with integration_database.session_factory() as session:
                    result = session.scalar(
                        select(ProcessedKafkaRecord).where(
                            ProcessedKafkaRecord.source_id == UUID(source_id),
                            ProcessedKafkaRecord.kafka_offset == 0,
                        )
                    )
                    event = session.scalar(
                        select(ParsedLog).where(
                            ParsedLog.source_id == UUID(source_id), ParsedLog.kafka_offset == 0
                        )
                    )
                if result is not None and event is not None:
                    break
                time.sleep(0.1)
            else:
                raise AssertionError("disabled backlog was not processed during removal")
            assert result.normalizer_id == UUID(normalizer_id)
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                drain.reconcile_one()
                card = client.get(f"/api/v1/sources/{source_id}")
                if card.json()["is_archived"]:
                    break
                time.sleep(0.1)
            else:
                raise AssertionError("processed disabled source was not archived")
            assert card.json()["removal_warning"] is None
            assert (
                client.delete(
                    f"/api/v1/kafka-connections/{connection.json()['id']}",
                    headers=headers,
                ).status_code
                == 204
            )
    finally:
        clear_auth_state(integration_database)
        admin.delete_topics([topic_name])[topic_name].result(10)


def test_real_agent_registration_acl_rotation_and_revoke(integration_client, integration_database):
    from test_auth_foundation import create_normalizer

    bootstrap = os.getenv("KAFKA_TEST_BOOTSTRAP_SERVERS", "localhost:9092")
    admin = AdminClient(kafka_test_admin_config())
    existing_topic = f"diploma-task20-existing-{uuid4().hex}"
    foreign_topic = f"diploma-task20-foreign-{uuid4().hex}"
    new_topic = f"diploma-task20-new-{uuid4().hex}"
    added_topic = f"diploma-task20-added-{uuid4().hex}"
    admin.create_topics(
        [
            NewTopic(existing_topic, num_partitions=1, replication_factor=1),
            NewTopic(foreign_topic, num_partitions=1, replication_factor=1),
        ]
    )
    for name in (existing_topic, foreign_topic):
        admin.list_topics(topic=name, timeout=10)

    headers = admin_headers(integration_client, integration_database)
    connection_id = None
    source_id = None
    agent_id = None
    worker = None
    producers = []
    try:
        connection_response = integration_client.post(
            "/api/v1/kafka-connections",
            json={"name": f"agent-{uuid4().hex}", "bootstrap_servers": [bootstrap]},
            headers=headers,
        )
        assert connection_response.status_code == 201, connection_response.text
        connection_id = connection_response.json()["id"]
        normalizer = create_normalizer(integration_client, headers, f"agent-{uuid4().hex}")
        source_response = integration_client.post(
            "/api/v1/sources",
            json={
                "name": f"existing-{uuid4().hex}",
                "connection_id": connection_id,
                "topic_name": existing_topic,
            },
            headers=headers,
        )
        assert source_response.status_code == 201, source_response.text
        source_id = source_response.json()["id"]
        linked = integration_client.put(
            f"/api/v1/sources/{source_id}/normalizer",
            json={"normalizer_id": normalizer["id"]},
            headers=headers,
        )
        assert linked.status_code == 200

        created = integration_client.post(
            "/api/v1/agents",
            headers={**headers, "Idempotency-Key": str(uuid4())},
            json={
                "name": "integration-agent",
                "topics": [
                    {"connection_id": connection_id, "topic_name": new_topic, "action": "create"},
                    {
                        "connection_id": connection_id,
                        "topic_name": existing_topic,
                        "action": "attach",
                    },
                ],
            },
        )
        assert created.status_code == 202, created.text
        agent = created.json()
        agent_id = agent["id"]
        assert agent["operation_id"]

        profile = kafka_test_profile()
        assert profile is not None
        admin_password_file = Path(os.environ["KAFKA_TEST_ADMIN_PASSWORD_FILE"])
        worker = AgentProvisioner(
            integration_database,
            ConfluentAgentKafkaAdmin(
                AgentKafkaAdminProfile(
                    profile.protocol, "diploma-kafka-admin", admin_password_file, profile.ca_file
                )
            ),
            integration_client.app.state.kafka_client,
            timeout=10,
            credentials_key_file=integration_client.app.state.settings.agent_credentials_key_file,
        )
        assert str(worker.claim()) == agent["operation_id"]
        worker.execute(UUID(agent["operation_id"]))
        ready = integration_client.get(f"/api/v1/agents/{agent_id}").json()
        operation_state = integration_client.get(
            f"/api/v1/agents/{agent_id}/operations/{agent['operation_id']}"
        ).json()
        assert ready["state"] == "ready", operation_state
        assert len(ready["topics"]) == 2
        assert (
            next(item for item in ready["topics"] if item["topic_name"] == existing_topic)[
                "source_id"
            ]
            == source_id
        )
        with integration_database.session_factory() as session:
            preserved = session.get(Source, UUID(source_id))
            assert (
                preserved.is_enabled is False and str(preserved.normalizer_id) == normalizer["id"]
            )

        credentials_response = integration_client.post(
            f"/api/v1/agents/{agent_id}/credentials/claim", headers=headers
        )
        assert credentials_response.status_code == 200
        assert credentials_response.headers["cache-control"] == "no-store"
        credentials = credentials_response.json()
        assert (
            integration_client.post(
                f"/api/v1/agents/{agent_id}/credentials/claim", headers=headers
            ).status_code
            == 409
        )

        producer_config = {
            "bootstrap.servers": bootstrap,
            "security.protocol": profile.protocol,
            "sasl.mechanism": "SCRAM-SHA-512",
            "sasl.username": credentials["username"],
            "sasl.password": credentials["password"],
            "error_cb": lambda error: None,
        }

        def send(producer, topic):
            errors = []
            producer.produce(
                topic,
                value=b"agent integration",
                callback=lambda error, _message: errors.append(error),
            )
            pending = producer.flush(10)
            return errors[-1] if errors else (KafkaError._AUTHENTICATION if pending else None)

        producer = Producer(producer_config)
        producers.append(producer)
        assert send(producer, new_topic) is None
        assert send(producer, foreign_topic) is not None
        unknown_topic = f"diploma-task20-unknown-{uuid4().hex}"
        assert send(producer, unknown_topic) is not None
        assert unknown_topic not in admin.list_topics(timeout=10).topics
        invalid_password = Producer({**producer_config, "sasl.password": "invalid-password"})
        unknown_agent = Producer(
            {
                **producer_config,
                "sasl.username": f"diploma-agent-unknown-{uuid4().hex}",
                "sasl.password": "invalid-agent-password",
            }
        )
        producers.extend([invalid_password, unknown_agent])
        assert send(invalid_password, new_topic) is not None
        assert send(unknown_agent, new_topic) is not None

        added = integration_client.post(
            f"/api/v1/agents/{agent_id}/topics",
            headers={**headers, "Idempotency-Key": str(uuid4())},
            json={"connection_id": connection_id, "topic_name": added_topic, "action": "create"},
        )
        assert added.status_code == 202, added.text
        worker_operation = integration_client.get(f"/api/v1/agents/{agent_id}").json()[
            "operation_id"
        ]
        assert str(worker.claim()) == worker_operation
        worker.execute(UUID(worker_operation))
        assert integration_client.get(f"/api/v1/agents/{agent_id}").json()["state"] == "ready"

        topic_assignment = next(
            item for item in ready["topics"] if item["topic_name"] == existing_topic
        )
        removed = integration_client.delete(
            f"/api/v1/agents/{agent_id}/topics/{topic_assignment['id']}",
            headers={**headers, "Idempotency-Key": str(uuid4())},
        )
        assert removed.status_code == 202, removed.text
        remove_operation = integration_client.get(f"/api/v1/agents/{agent_id}").json()[
            "operation_id"
        ]
        assert str(worker.claim()) == remove_operation
        worker.execute(UUID(remove_operation))
        assert send(producer, existing_topic) is not None

        rotated = integration_client.post(
            f"/api/v1/agents/{agent_id}/credentials/rotate",
            headers={**headers, "Idempotency-Key": str(uuid4())},
        )
        assert rotated.status_code == 202, rotated.text
        rotate_operation = integration_client.get(f"/api/v1/agents/{agent_id}").json()[
            "operation_id"
        ]
        assert str(worker.claim()) == rotate_operation
        worker.execute(UUID(rotate_operation))
        assert send(producer, new_topic) is not None
        rotated_credentials = integration_client.post(
            f"/api/v1/agents/{agent_id}/credentials/claim", headers=headers
        ).json()
        current_producer = Producer(
            {
                **producer_config,
                "sasl.username": rotated_credentials["username"],
                "sasl.password": rotated_credentials["password"],
            }
        )
        producers.append(current_producer)
        assert send(current_producer, new_topic) is None

        revoked = integration_client.post(
            f"/api/v1/agents/{agent_id}/revoke",
            headers={**headers, "Idempotency-Key": str(uuid4())},
        )
        assert revoked.status_code == 202, revoked.text
        revoke_operation = integration_client.get(f"/api/v1/agents/{agent_id}").json()[
            "operation_id"
        ]
        assert str(worker.claim()) == revoke_operation
        worker.execute(UUID(revoke_operation))
        assert integration_client.get(f"/api/v1/agents/{agent_id}").json()["state"] == "revoked"
        assert send(current_producer, new_topic) is not None
    finally:
        for producer in producers:
            producer.flush(5)
        if agent_id is not None:
            state = integration_client.get(f"/api/v1/agents/{agent_id}")
            if state.status_code == 200 and state.json()["state"] != "revoked":
                operation = integration_client.post(
                    f"/api/v1/agents/{agent_id}/revoke",
                    headers={**headers, "Idempotency-Key": str(uuid4())},
                )
                if operation.status_code == 202:
                    worker_operation = integration_client.get(f"/api/v1/agents/{agent_id}").json()[
                        "operation_id"
                    ]
                    if worker is not None and str(worker.claim()) == worker_operation:
                        worker.execute(UUID(worker_operation))
        if source_id is not None:
            integration_client.delete(f"/api/v1/sources/{source_id}", headers=headers)
        if connection_id is not None:
            integration_client.delete(f"/api/v1/kafka-connections/{connection_id}", headers=headers)
        try:
            admin.delete_topics([existing_topic, foreign_topic, new_topic, added_topic])
        except KafkaException:
            pass


def test_real_kafka_consumer_persists_before_offset_commit(integration_database):
    from test_auth_foundation import clear_auth_state, run_alembic

    bootstrap = os.getenv("KAFKA_TEST_BOOTSTRAP_SERVERS", "localhost:9092")
    topic_name = f"diploma-task8-{uuid4().hex}"
    admin = AdminClient(kafka_test_admin_config())
    admin.create_topics([NewTopic(topic_name, num_partitions=1, replication_factor=1)])[
        topic_name
    ].result(10)
    run_alembic(os.environ["TEST_DATABASE_URL"], "upgrade", "head")
    clear_auth_state(integration_database)
    profile = kafka_test_profile()
    settings = Settings(
        environment="test",
        database_url=os.environ["TEST_DATABASE_URL"],
        kafka_consumer_poll_timeout_seconds=0.1,
        kafka_consumer_retry_delay_seconds=0.1,
        kafka_supervisor_sync_seconds=0.1,
        kafka_security_protocol=profile.protocol if profile else None,
        kafka_runtime_username=profile.username if profile else None,
        kafka_runtime_password_file=profile.password_file if profile else None,
        kafka_ca_file=profile.ca_file if profile else None,
        kafka_dev_allowed_bootstrap_servers=(
            list(profile.dev_allowed_bootstrap_servers) if profile else []
        ),
    )
    connection_id = None
    source_id = None
    consumer_group = None
    try:
        with TestClient(
            create_app(settings, database=integration_database, start_consumers=True)
        ) as client:
            headers = admin_headers(client, integration_database)
            connection = client.post(
                "/api/v1/kafka-connections",
                json={"name": f"task8-{uuid4().hex}", "bootstrap_servers": [bootstrap]},
                headers=headers,
            )
            assert connection.status_code == 201, connection.text
            connection_id = connection.json()["id"]
            normalizer = create_normalizer(client, headers, f"task8-{uuid4().hex}")
            source = client.post(
                "/api/v1/sources",
                json={
                    "name": f"task8-source-{uuid4().hex}",
                    "connection_id": connection_id,
                    "topic_name": topic_name,
                },
                headers=headers,
            )
            assert source.status_code == 201, source.text
            source_id = source.json()["id"]
            consumer_group = f"diploma-source-{source_id}"
            assert (
                client.put(
                    f"/api/v1/sources/{source_id}/normalizer",
                    json={"normalizer_id": normalizer["id"]},
                    headers=headers,
                ).status_code
                == 200
            )
            assert (
                client.post(f"/api/v1/sources/{source_id}/enable", headers=headers).status_code
                == 200
            )
            producer = Producer(kafka_test_admin_config())
            producer.produce(
                topic_name,
                b'{"timestamp":"2026-03-02T11:59:00Z","log":"real event"}',
            )
            assert producer.flush(10) == 0
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                with integration_database.session_factory() as session:
                    stored = session.scalar(
                        select(ParsedLog).where(ParsedLog.source_id == source_id)
                    )
                    record = session.scalar(
                        select(ProcessedKafkaRecord).where(
                            ProcessedKafkaRecord.source_id == source_id
                        )
                    )
                if stored is not None and record is not None:
                    break
                time.sleep(0.1)
            else:
                raise AssertionError("Kafka message was not stored durably")
            assert stored.kafka_offset == 0
            assert record.result_status in {"complete", "partial"}
        assert consumer_group is not None

        def committed_offset() -> int:
            request = _ConsumerGroupTopicPartitions(consumer_group, [TopicPartition(topic_name, 0)])
            offsets = admin.list_consumer_group_offsets([request])[consumer_group].result(10)
            partition = next(
                item
                for item in offsets.topic_partitions
                if item.topic == topic_name and item.partition == 0
            )
            return partition.offset

        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and committed_offset() != 1:
            time.sleep(0.1)
        assert committed_offset() == 1

        with TestClient(
            create_app(settings, database=integration_database, start_consumers=True)
        ) as restarted_client:
            assert login(restarted_client, "admin").status_code == 200
            restarted_headers = {
                "X-CSRF-Token": restarted_client.get("/api/v1/auth/session").json()["csrf_token"]
            }
            producer = Producer(kafka_test_admin_config())
            producer.produce(
                topic_name,
                b'{"timestamp":"2026-03-02T11:59:00Z","log":"after restart"}',
            )
            assert producer.flush(10) == 0
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                with integration_database.session_factory() as session:
                    resumed = session.scalar(
                        select(ParsedLog).where(
                            ParsedLog.source_id == source_id,
                            ParsedLog.kafka_offset == 1,
                        )
                    )
                if resumed is not None:
                    break
                time.sleep(0.1)
            else:
                raise AssertionError("consumer did not resume from confirmed offset")
            assert (
                restarted_client.post(
                    f"/api/v1/sources/{source_id}/disable", headers=restarted_headers
                ).status_code
                == 200
            )
        assert committed_offset() == 2
    finally:
        clear_auth_state(integration_database)
        try:
            admin.delete_topics([topic_name])[topic_name].result(10)
        except KafkaException as error:
            if error.args[0].code() != KafkaError.UNKNOWN_TOPIC_OR_PART:
                raise


def test_real_kafka_retention_and_recreated_topic_generation(integration_database):
    from test_auth_foundation import clear_auth_state, run_alembic

    bootstrap = os.getenv("KAFKA_TEST_BOOTSTRAP_SERVERS", "localhost:9092")
    topic_name = f"diploma-task8-gap-{uuid4().hex}"
    admin = AdminClient(kafka_test_admin_config())
    admin.create_topics([NewTopic(topic_name, num_partitions=1, replication_factor=1)])[
        topic_name
    ].result(10)
    run_alembic(os.environ["TEST_DATABASE_URL"], "upgrade", "head")
    clear_auth_state(integration_database)
    profile = kafka_test_profile()
    settings = Settings(
        environment="test",
        database_url=os.environ["TEST_DATABASE_URL"],
        kafka_consumer_poll_timeout_seconds=0.1,
        kafka_consumer_retry_delay_seconds=0.1,
        kafka_supervisor_sync_seconds=0.1,
        kafka_security_protocol=profile.protocol if profile else None,
        kafka_runtime_username=profile.username if profile else None,
        kafka_runtime_password_file=profile.password_file if profile else None,
        kafka_ca_file=profile.ca_file if profile else None,
        kafka_dev_allowed_bootstrap_servers=list(profile.dev_allowed_bootstrap_servers)
        if profile
        else [],
    )
    metadata_client = ConfluentKafkaMetadataClient(profile)
    config = KafkaConnectionConfig((bootstrap,), "PLAINTEXT")

    def eventually(predicate, reason, timeout=25):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            result = predicate()
            if result:
                return result
            time.sleep(0.1)
        raise AssertionError(reason)

    def topic_id():
        try:
            metadata = metadata_client.metadata(config, 3)
        except KafkaMetadataError:
            return None
        return next((item.identity for item in metadata.topics if item.name == topic_name), None)

    def stored(source_id, offset):
        with integration_database.session_factory() as session:
            return session.scalar(
                select(ParsedLog).where(
                    ParsedLog.source_id == source_id, ParsedLog.kafka_offset == offset
                )
            )

    producer = Producer(kafka_test_admin_config())
    try:
        old_topic_id = eventually(topic_id, "initial topic ID unavailable")
        with TestClient(
            create_app(settings, database=integration_database, start_consumers=True)
        ) as client:
            headers = admin_headers(client, integration_database)
            connection = client.post(
                "/api/v1/kafka-connections",
                json={"name": f"gap-{uuid4().hex}", "bootstrap_servers": [bootstrap]},
                headers=headers,
            )
            assert connection.status_code == 201, connection.text
            connection_id = connection.json()["id"]
            normalizer = create_normalizer(client, headers, f"gap-{uuid4().hex}")
            old = client.post(
                "/api/v1/sources",
                json={"name": "old", "connection_id": connection_id, "topic_name": topic_name},
                headers=headers,
            )
            assert old.status_code == 201, old.text
            old_source_id = UUID(old.json()["id"])
            assert (
                client.put(
                    f"/api/v1/sources/{old_source_id}/normalizer",
                    json={"normalizer_id": normalizer["id"]},
                    headers=headers,
                ).status_code
                == 200
            )
            producer.produce(
                topic_name, b'{"timestamp":"2026-03-02T11:59:00Z","log":"first event"}'
            )
            assert producer.flush(10) == 0
            assert (
                client.post(f"/api/v1/sources/{old_source_id}/enable", headers=headers).status_code
                == 200
            )
            eventually(lambda: stored(old_source_id, 0), "first Kafka record not stored")

            def committed():
                request = _ConsumerGroupTopicPartitions(
                    f"diploma-source-{old_source_id}", [TopicPartition(topic_name, 0)]
                )
                rows = admin.list_consumer_group_offsets([request])[
                    f"diploma-source-{old_source_id}"
                ].result(10)
                return rows.topic_partitions[0].offset

            eventually(lambda: committed() == 1, "first Kafka offset not committed")
            assert (
                client.post(f"/api/v1/sources/{old_source_id}/disable", headers=headers).status_code
                == 200
            )
            for number in (1, 2, 3):
                producer.produce(
                    topic_name,
                    (f'{{"timestamp":"2026-03-02T11:59:00Z","log":"record {number}"}}').encode(),
                )
            assert producer.flush(10) == 0
            future = admin.delete_records([TopicPartition(topic_name, 0, 3)])
            next(iter(future.values())).result(10)
            inspector = Consumer(
                {
                    **kafka_test_admin_config(),
                    "group.id": f"inspect-{uuid4().hex}",
                    "enable.auto.commit": False,
                }
            )
            try:
                eventually(
                    lambda: (
                        inspector.get_watermark_offsets(TopicPartition(topic_name, 0), timeout=3)[0]
                        == 3
                    ),
                    "test topic low watermark did not reach 3",
                )
            finally:
                inspector.close()
            assert (
                client.post(f"/api/v1/sources/{old_source_id}/enable", headers=headers).status_code
                == 200
            )
            eventually(
                lambda: stored(old_source_id, 3), "consumer did not resume from low watermark"
            )
            with integration_database.session_factory() as session:
                gap = session.scalar(
                    select(KafkaOperationalEvent).where(
                        KafkaOperationalEvent.source_identity == old_source_id,
                        KafkaOperationalEvent.kind == "retention_gap",
                    )
                )
                assert gap is not None and (gap.offset_start, gap.offset_end) == (1, 3)
                assert gap.old_topic_identity == old_topic_id
                assert (
                    session.scalar(
                        select(ParsedLog).where(
                            ParsedLog.source_id == old_source_id,
                            ParsedLog.kafka_offset.in_((1, 2)),
                        )
                    )
                    is None
                )

            admin.delete_topics([topic_name])[topic_name].result(10)
            eventually(lambda: topic_id() is None, "old topic remained visible")
            admin.create_topics([NewTopic(topic_name, num_partitions=1, replication_factor=1)])[
                topic_name
            ].result(10)
            new_topic_id = eventually(
                lambda: found if (found := topic_id()) != old_topic_id else None,
                "recreated topic ID did not change",
            )

            def archived():
                with integration_database.session_factory() as session:
                    source = session.get(Source, old_source_id)
                    return source.is_archived and not source.is_enabled

            eventually(archived, "old source was not archived", timeout=35)
            with integration_database.session_factory() as session:
                event = session.scalar(
                    select(KafkaOperationalEvent).where(
                        KafkaOperationalEvent.source_identity == old_source_id,
                        KafkaOperationalEvent.kind == "topic_recreated",
                    )
                )
                assert event is not None and event.new_topic_identity == new_topic_id
            topics = client.get(f"/api/v1/kafka-connections/{connection_id}/topics").json()
            assert (
                next(item for item in topics["items"] if item["name"] == topic_name)[
                    "is_registered"
                ]
                is False
            )
            new = client.post(
                "/api/v1/sources",
                json={"name": "new", "connection_id": connection_id, "topic_name": topic_name},
                headers=headers,
            )
            assert new.status_code == 201, new.text
            new_source_id = UUID(new.json()["id"])
            assert new_source_id != old_source_id and not new.json()["is_enabled"]
            assert (
                client.put(
                    f"/api/v1/sources/{new_source_id}/normalizer",
                    json={"normalizer_id": normalizer["id"]},
                    headers=headers,
                ).status_code
                == 200
            )
            assert (
                client.post(f"/api/v1/sources/{new_source_id}/enable", headers=headers).status_code
                == 200
            )
            producer.produce(
                topic_name, b'{"timestamp":"2026-03-02T11:59:00Z","log":"new generation"}'
            )
            assert producer.flush(10) == 0
            eventually(lambda: stored(new_source_id, 0), "new generation record not stored")
            with integration_database.session_factory() as session:
                generations = set(
                    session.scalars(
                        select(ProcessedKafkaRecord.kafka_topic_identity).where(
                            ProcessedKafkaRecord.kafka_topic == topic_name,
                            ProcessedKafkaRecord.kafka_offset == 0,
                        )
                    )
                )
                assert generations == {old_topic_id, new_topic_id}
    finally:
        clear_auth_state(integration_database)
        try:
            admin.delete_topics([topic_name])[topic_name].result(10)
        except KafkaException as error:
            if error.args[0].code() != KafkaError.UNKNOWN_TOPIC_OR_PART:
                raise


def _mock_security_profile() -> KafkaSecurityProfile:
    return KafkaSecurityProfile("SASL_SSL", "reader", Path(__file__), Path(__file__))


def test_kafka_timeout_and_unexpected_errors_are_classified(monkeypatch):
    class TimeoutAdmin:
        def __init__(self, _config):
            pass

        def list_topics(self, timeout):
            raise KafkaException(KafkaError(KafkaError._TIMED_OUT))

    monkeypatch.setattr("confluent_kafka.admin.AdminClient", TimeoutAdmin)
    client = ConfluentKafkaMetadataClient(_mock_security_profile())
    try:
        client.metadata(KafkaConnectionConfig(("localhost:9092",), "PLAINTEXT"), 1)
    except KafkaMetadataError as error:
        assert error.kind == "timeout"
    else:
        raise AssertionError("timeout must be classified")

    class UnavailableAdmin(TimeoutAdmin):
        def list_topics(self, timeout):
            raise KafkaException(KafkaError(KafkaError._ALL_BROKERS_DOWN))

    monkeypatch.setattr("confluent_kafka.admin.AdminClient", UnavailableAdmin)
    client = ConfluentKafkaMetadataClient(_mock_security_profile())
    try:
        client.metadata(KafkaConnectionConfig(("localhost:9092",), "PLAINTEXT"), 1)
    except KafkaMetadataError as error:
        assert error.kind == "unavailable"
    else:
        raise AssertionError("non-timeout Kafka errors must be classified")

    class BrokenAdmin(TimeoutAdmin):
        def list_topics(self, timeout):
            raise RuntimeError("adapter bug")

    monkeypatch.setattr("confluent_kafka.admin.AdminClient", BrokenAdmin)
    client = ConfluentKafkaMetadataClient(_mock_security_profile())
    try:
        client.metadata(KafkaConnectionConfig(("localhost:9092",), "PLAINTEXT"), 1)
    except RuntimeError:
        pass
    else:
        raise AssertionError("unexpected adapter errors must propagate")


def test_topic_metadata_reuses_bounded_admin_client_but_fetches_live_identity(monkeypatch):
    from types import SimpleNamespace

    created = []

    class Future:
        def __init__(self, owner):
            self.owner = owner

        def result(self, timeout):
            return SimpleNamespace(topic_id=self.owner.topic_id, partitions=(0,))

    class Admin:
        def __init__(self, config):
            self.topic_id = "first-id"
            self.full_calls = 0
            self.targeted_calls = 0
            created.append(self)

        def list_topics(self, timeout, topic=None):
            self.full_calls += 1
            return SimpleNamespace(
                cluster_id="cluster-id",
                brokers={0: object()},
                topics={"events": SimpleNamespace(partitions={0: object()}, error=None)},
            )

        def describe_topics(self, collection):
            self.targeted_calls += 1
            return {"events": Future(self)}

    monkeypatch.setattr("confluent_kafka.admin.AdminClient", Admin)
    client = ConfluentKafkaMetadataClient(_mock_security_profile())
    config = KafkaConnectionConfig(("localhost:9092",), "PLAINTEXT")
    assert client.metadata(config, 1).topics[0].identity == "first-id"
    for _ in range(8):
        assert client.metadata_for_topic(config, "events", 1).topics[0].identity == "first-id"
    assert len(created) == 1
    assert created[0].full_calls == 9
    assert created[0].targeted_calls == 9
    created[0].topic_id = "recreated-id"
    assert client.metadata_for_topic(config, "events", 1).topics[0].identity == "recreated-id"
    assert len(created) == 1
    created_at, admin, observer = client._thread_clients.clients[config]
    client._thread_clients.clients[config] = (created_at - 31, admin, observer)
    assert client.metadata_for_topic(config, "events", 1).topics[0].identity == "first-id"
    assert len(created) == 2


def test_real_kafka_legacy_unknown_generation_keeps_pending_work(integration_database):
    """An old result from another source cannot justify archiving live backlog."""
    from datetime import UTC, datetime

    from test_auth_foundation import run_alembic

    from app.repositories.sqlalchemy import SqlAlchemyUnitOfWork
    from app.repositories.sqlalchemy.administration import SqlAlchemyNormalizerRepository
    from app.repositories.sqlalchemy.connections import (
        SqlAlchemyKafkaConnectionRepository,
        SqlAlchemySourceRepository,
    )
    from app.repositories.sqlalchemy.managed_drain import SqlAlchemyManagedDrainStore
    from app.services.implementations.connections import SourceServiceImpl
    from app.services.implementations.legacy_source_drain import LegacySourceDrainService

    run_alembic(os.environ["TEST_DATABASE_URL"], "upgrade", "head")
    profile = kafka_test_profile()
    assert profile is not None
    bootstrap = os.environ["KAFKA_TEST_BOOTSTRAP_SERVERS"]
    topic_name = f"diploma-unknown-generation-{uuid4().hex}"
    admin = AdminClient(kafka_test_admin_config())
    admin.create_topics([NewTopic(topic_name, num_partitions=1, replication_factor=1)])[
        topic_name
    ].result(10)
    producer = Producer(kafka_test_admin_config())
    target_id, older_id, connection_id = uuid4(), uuid4(), uuid4()
    try:
        for offset in range(2):
            producer.produce(topic_name, f"pending-{offset}".encode())
        assert producer.flush(10) == 0
        observer = Consumer(
            {
                **kafka_test_admin_config(),
                "group.id": f"diploma-unknown-check-{uuid4().hex}",
                "enable.auto.commit": False,
            }
        )
        try:
            _low, high = observer.get_watermark_offsets(TopicPartition(topic_name, 0), timeout=5)
            assert high == 2
        finally:
            observer.close()
        cluster_identity = (
            ConfluentKafkaMetadataClient(profile)
            .metadata_for_topic(
                KafkaConnectionConfig((bootstrap,), profile.protocol), topic_name, 5
            )
            .cluster_identity
        )
        with integration_database.session_factory() as session:
            normalizer = Normalizer(
                name=f"unknown-rule-{uuid4()}", rule={"format_version": 1, "variants": []}
            )
            session.add(normalizer)
            session.flush()
            session.add(
                KafkaConnection(
                    id=connection_id,
                    name=f"unknown-{uuid4()}",
                    cluster_identity=cluster_identity,
                    bootstrap_servers=[bootstrap],
                    security_protocol=profile.protocol,
                    extra_config={},
                )
            )
            session.add(
                Source(
                    id=older_id,
                    source_type="kafka",
                    name="Older generation",
                    connection_id=connection_id,
                    topic_name=topic_name,
                    kafka_topic_identity=None,
                    normalizer_id=None,
                    is_enabled=False,
                    is_archived=True,
                    removal_state="archived",
                    origin_connection_name="Earlier connection",
                )
            )
            session.add(
                Source(
                    id=target_id,
                    source_type="kafka",
                    name="Unknown generation",
                    connection_id=connection_id,
                    topic_name=topic_name,
                    kafka_topic_identity=None,
                    normalizer_id=normalizer.id,
                    is_enabled=False,
                    is_archived=False,
                )
            )
            now = datetime.now(UTC)
            session.add(
                ProcessedKafkaRecord(
                    connection_id=connection_id,
                    connection_identity=connection_id,
                    kafka_topic_identity=None,
                    source_id=older_id,
                    normalizer_id=normalizer.id,
                    kafka_topic=topic_name,
                    kafka_partition=0,
                    kafka_offset=0,
                    result_status="complete",
                    backend_received_at=now,
                    backend_processed_at=now,
                )
            )
            session.commit()
            normalizer_id = normalizer.id
            service = SourceServiceImpl(
                SqlAlchemySourceRepository(session),
                SqlAlchemyKafkaConnectionRepository(session),
                SqlAlchemyNormalizerRepository(session),
                SqlAlchemyUnitOfWork(session),
                ConfluentKafkaMetadataClient(profile),
                5,
            )
            blocked = service.delete(target_id)
            assert blocked.removal_state == "draining"
            assert blocked.removal_warning is None
            assert blocked.removal_unknown_checked_at is None
            assert not blocked.is_archived
        drain = LegacySourceDrainService(
            SqlAlchemyManagedDrainStore(integration_database),
            ConfluentKafkaMetadataClient(profile),
            profile,
            5,
        )
        assert not drain.reconcile_one()
        restarted = LegacySourceDrainService(
            SqlAlchemyManagedDrainStore(integration_database),
            ConfluentKafkaMetadataClient(profile),
            profile,
            5,
        )
        assert not restarted.reconcile_one()
        with integration_database.session_factory() as session:
            target = session.get(Source, target_id)
            assert target.id == target_id and not target.is_archived
            assert target.normalizer_id == normalizer_id
            assert target.removal_warning == "identity_history_unknown"
            assert target.removal_unknown_checked_at is not None
            assert target.removal_boundary is None
            assert target.origin_connection_name is not None
            assert (
                session.scalar(
                    select(ProcessedKafkaRecord.id).where(
                        ProcessedKafkaRecord.source_id == target_id
                    )
                )
                is None
            )
            assert (
                session.scalar(
                    select(ProcessedKafkaRecord.id).where(
                        ProcessedKafkaRecord.source_id == older_id
                    )
                )
                is not None
            )
            service = SourceServiceImpl(
                SqlAlchemySourceRepository(session),
                SqlAlchemyKafkaConnectionRepository(session),
                SqlAlchemyNormalizerRepository(session),
                SqlAlchemyUnitOfWork(session),
                ConfluentKafkaMetadataClient(profile),
                5,
            )
            archived = service.accept_unproven_removal(
                target_id, uuid4(), target.removal_unknown_checked_at
            )
            assert archived.is_archived and archived.removal_risk_accepted
            assert archived.removal_boundary is None
            assert archived.normalizer_id is None
            assert (
                session.scalar(
                    select(ProcessedKafkaRecord.id).where(
                        ProcessedKafkaRecord.source_id == older_id
                    )
                )
                is not None
            )
    finally:
        producer.flush(5)
        admin.delete_topics([topic_name])[topic_name].result(10)
