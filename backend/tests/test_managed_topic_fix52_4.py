"""A broker failure for one managed topic must not starve another source."""

from __future__ import annotations

import os
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from confluent_kafka.admin import (
    AclBindingFilter,
    AclOperation,
    AclPermissionType,
    ResourcePatternType,
    ResourceType,
)
from fastapi import HTTPException

from app.agent_kafka_admin import AgentKafkaAdminProfile, ConfluentAgentKafkaAdmin
from app.kafka import ConfluentKafkaMetadataClient, KafkaConnectionConfig
from app.kafka_security import KafkaSecurityProfile
from app.managed_topic_provisioner import ManagedTopicProvisioner
from app.models import KafkaConnection, ManagedAgent, ManagedInput, ManagedTopic, Source
from app.repositories.sqlalchemy.managed_ingest import SqlAlchemyManagedIngestStore
from app.schemas.agent_ingest import IngestBatch, IngestRecord
from app.services.implementations.agent_ingest import ManagedIngestService


@pytest.fixture
def isolated_database(isolated_migration_database):
    # Keep the temporary connection URL (and its password) out of failure reports.
    return isolated_migration_database[1]


def _broker():
    bootstrap = os.environ["KAFKA_TEST_BOOTSTRAP_SERVERS"]
    protocol = os.environ["KAFKA_TEST_SECURITY_PROTOCOL"]
    admin = ConfluentAgentKafkaAdmin(AgentKafkaAdminProfile(
        protocol, "diploma-kafka-admin",
        Path(os.environ["KAFKA_TEST_ADMIN_PASSWORD_FILE"])))
    metadata = ConfluentKafkaMetadataClient(KafkaSecurityProfile(
        protocol, "diploma-reader",
        Path(os.environ["KAFKA_TEST_READER_PASSWORD_FILE"]), None,
        tuple(bootstrap.split(","))))
    return admin, metadata, KafkaConnectionConfig(tuple(bootstrap.split(",")), protocol)


def _seed(database, config, topic_id: UUID, connection_id: UUID | None = None):
    agent_id, source_id, input_id = uuid4(), uuid4(), uuid4()
    name = f"managed.work.{source_id.hex}"
    with database.session_factory() as session:
        if connection_id is None:
            connection_id = uuid4()
            session.add(KafkaConnection(
                id=connection_id, name=f"synthetic-{connection_id.hex}",
                bootstrap_servers=list(config.bootstrap_servers),
                security_protocol=config.security_protocol, extra_config={}))
        session.add(ManagedAgent(
            id=agent_id, name="synthetic agent", connection_id=connection_id,
            desired_settings={}, applied_settings={}, observations={}))
        session.add(Source(
            id=source_id, name=f"synthetic-{source_id.hex}", source_type="kafka",
            connection_id=connection_id, topic_name=name,
            is_enabled=False, is_archived=False))
        session.add(ManagedInput(
            id=input_id, agent_id=agent_id, source_id=source_id, draft_id=uuid4(),
            desired_settings={}, applied_settings={}, state="provisioning"))
        session.add(ManagedTopic(
            id=topic_id, agent_id=agent_id, source_id=source_id,
            name=name, state="pending"))
        session.commit()
    return topic_id, agent_id, source_id, input_id, name, connection_id


def _acl(admin, config, name):
    binding = AclBindingFilter(
        ResourceType.TOPIC, name, ResourcePatternType.LITERAL,
        "User:diploma-ingest", None, AclOperation.WRITE, AclPermissionType.ALLOW)
    client = admin._client(config)
    return client.describe_acls(binding).result(10)


def _assert_boundary(database, metadata, config, row, state):
    topic_id, _, source_id, _, name, connection_id = row
    with database.session_factory() as session:
        topic = session.get(ManagedTopic, topic_id)
        source = session.get(Source, source_id)
        connection = session.get(KafkaConnection, connection_id)
        assert topic.state == state
        if state == "ready":
            snapshot = metadata.metadata_for_topic(config, name, 10)
            assert len(snapshot.topics) == 1
            assert topic.topic_identity == source.kafka_topic_identity == snapshot.topics[0].identity
            assert connection.cluster_identity == snapshot.cluster_identity
        elif state in {"pending", "creating"}:
            assert topic.topic_identity is None
            assert source.kafka_topic_identity is None
            assert not source.is_enabled


def _assert_admission(database, first, second):
    # Even an erroneously enabled source cannot pass the topic readiness fence.
    with database.session_factory() as session:
        for row in (first, second):
            session.get(Source, row[2]).is_enabled = True
            session.get(ManagedInput, row[3]).state = "active"
        session.commit()
    service = ManagedIngestService(SqlAlchemyManagedIngestStore(database), None)

    def batch(row):
        return IngestBatch(
            protocol_version="agent_ingest_v1", batch_id=uuid4(),
            agent_id=row[1], input_id=row[3], source_id=row[2], kind="work",
            records=[IngestRecord(delivery_id=uuid4(),
                                  timestamp="2026-12-04T00:00:00Z", log="synthetic")])

    with pytest.raises(HTTPException) as error:
        service._target(batch(first))
    assert error.value.status_code == 503
    assert service._target(batch(second)) == second[4]


class _FaultAdmin:
    def __init__(self, real, name, method):
        self.real, self.name, self.method = real, name, method
        self.enabled = True
        self.attempts = 0

    def __getattr__(self, method):
        delegate = getattr(self.real, method)

        def call(*args, **kwargs):
            if self.enabled and method == self.method and args[1] == self.name:
                self.attempts += 1
                raise RuntimeError("synthetic address-specific broker failure")
            return delegate(*args, **kwargs)

        return call


class _FaultMetadata:
    def __init__(self, real, name):
        self.real, self.name = real, name
        self.enabled = True
        self.attempts = 0

    def metadata_for_topic(self, config, name, timeout):
        if self.enabled and name == self.name:
            self.attempts += 1
            raise RuntimeError("synthetic address-specific metadata failure")
        return self.real.metadata_for_topic(config, name, timeout)


def _cleanup(admin, metadata, config, rows):
    for row in rows:
        name = row[4]
        admin.remove_write(config, name, "diploma-ingest", 10)
        if metadata.metadata_for_topic(config, name, 10).topics:
            admin.delete_topic(config, name, 10)


@pytest.mark.parametrize("failure", ("metadata", "create_topic"))
def test_failed_creation_does_not_starve_other_source(
    isolated_database, failure,
):
    database = isolated_database
    admin, metadata, config = _broker()
    first = _seed(database, config, UUID(int=1))
    second = _seed(database, config, UUID(int=2), first[5])
    fault = (_FaultMetadata(metadata, first[4]) if failure == "metadata"
             else _FaultAdmin(admin, first[4], "create_topic"))
    worker = ManagedTopicProvisioner(
        database, admin if failure == "metadata" else fault,
        fault if failure == "metadata" else metadata,
        Path(os.environ["KAFKA_INGEST_PASSWORD_FILE"]))
    try:
        assert not worker.reconcile_one()
        _assert_boundary(database, metadata, config, first,
                         "pending" if failure == "metadata" else "creating")
        assert worker.reconcile_one()
        assert fault.attempts == 1  # no immediate retry of the broken topic
        _assert_boundary(database, metadata, config, second, "ready")
        assert not _acl(admin, config, first[4])
        assert _acl(admin, config, second[4])
        _assert_admission(database, first, second)
        fault.enabled = False
        assert worker.reconcile_one()
        _assert_boundary(database, metadata, config, first, "ready")
        assert _acl(admin, config, first[4])
        assert _acl(admin, config, second[4])
    finally:
        _cleanup(admin, metadata, config, (first, second))


def test_failed_deletion_does_not_starve_other_source(isolated_database):
    database = isolated_database
    admin, metadata, config = _broker()
    first = _seed(database, config, UUID(int=1))
    initial = ManagedTopicProvisioner(
        database, admin, metadata, Path(os.environ["KAFKA_INGEST_PASSWORD_FILE"]))
    rows = [first]
    try:
        assert initial.reconcile_one()
        _assert_boundary(database, metadata, config, first, "ready")
        second = _seed(database, config, UUID(int=2), first[5])
        rows.append(second)
        with database.session_factory() as session:
            session.get(ManagedTopic, first[0]).state = "removing"
            session.commit()
        fault = _FaultAdmin(admin, first[4], "delete_topic")
        worker = ManagedTopicProvisioner(
            database, fault, metadata, Path(os.environ["KAFKA_INGEST_PASSWORD_FILE"]))
        assert not worker.reconcile_one()
        assert metadata.metadata_for_topic(config, first[4], 10).topics
        assert worker.reconcile_one()
        assert fault.attempts == 1
        _assert_boundary(database, metadata, config, second, "ready")
        assert _acl(admin, config, second[4])
        _assert_admission(database, first, second)
        fault.enabled = False
        assert worker.reconcile_one()
        with database.session_factory() as session:
            assert session.get(ManagedTopic, first[0]).state == "removed"
            assert session.get(Source, second[2]).kafka_topic_identity
        assert not metadata.metadata_for_topic(config, first[4], 10).topics
        assert not _acl(admin, config, first[4])
        assert _acl(admin, config, second[4])
    finally:
        _cleanup(admin, metadata, config, rows)
