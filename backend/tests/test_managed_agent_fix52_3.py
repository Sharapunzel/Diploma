"""Never-opened stops, fair drain selection, and control/drain lock order."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from threading import Event
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException
from sqlalchemy import select
from test_managed_agent_fix52_2 import _source

from app.agent_ingest_app import AgentIngestService
from app.core.errors import DomainError
from app.managed_drain import ManagedDrainSupervisor
from app.managed_topic_provisioner import ManagedTopicProvisioner
from app.models import (
    AgentDelivery,
    ManagedAgent,
    ManagedCommand,
    ManagedIngestUncertain,
    ManagedInput,
    ManagedTopic,
    ProcessedKafkaRecord,
    Source,
)
from app.repositories.sqlalchemy.managed_agents import SqlAlchemyManagedAgentRepository
from app.services.implementations.managed_agents import ManagedAgentService


class _EmptyConsumer:
    def __init__(self, _options):
        pass

    def list_topics(self, *, topic, timeout):
        return SimpleNamespace(topics={topic: SimpleNamespace(
            error=None, partitions={0: object()})})

    def get_watermark_offsets(self, _partition, *, timeout):
        return 0, 0

    def close(self):
        pass


class _Metadata:
    def metadata_for_topic(self, *_args):
        return SimpleNamespace(
            topics=(SimpleNamespace(identity="synthetic-topic-identity"),),
            cluster_identity="synthetic-cluster")


def _drain(database, metadata=None):
    return ManagedDrainSupervisor(
        database, metadata or _Metadata(),
        SimpleNamespace(client_options=lambda _bootstrap: {}))


def _report_stop(database, agent_id, secret, *, operation):
    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        if operation == "revoke":
            assert service.revoke_agent(agent_id)["status"] == "revoked"
            return
        assert operation == "stop"
        assert service.stop_agent(agent_id)["status"] == "stopping"
        command = session.scalar(select(ManagedCommand).where(
            ManagedCommand.agent_id == agent_id,
            ManagedCommand.kind == "stop_all_sources"))
        service.report(service.authenticate(agent_id, secret["control_secret"]), {
            "report_seq": 1, "command_id": str(command.id),
            "status": "applied", "revision": command.revision, "outcome": {},
        })


@pytest.mark.parametrize("revoke", (False, True))
def test_never_opened_provisioning_stop_and_revoke_without_kafka(
    isolated_migration_database, revoke,
):
    _, database = isolated_migration_database
    agent_id, secret, input_id, source_id, _ = _source(database)
    with database.session_factory() as session:
        entry = session.get(ManagedInput, input_id)
        source = session.get(Source, source_id)
        topic = session.scalar(select(ManagedTopic).where(ManagedTopic.source_id == source_id))
        entry.state = "provisioning"
        entry.first_started_at = None
        source.is_enabled = False
        source.kafka_topic_identity = None
        topic.state = "error"  # terminal provisioner failure
        topic.topic_identity = None
        session.commit()
    _report_stop(database, agent_id, secret,
                 operation="revoke" if revoke else "stop")

    class NoMetadata:
        def metadata_for_topic(self, *_args):
            raise AssertionError("never-opened source needs no Kafka snapshot")

    assert _drain(database, NoMetadata()).reconcile_one() is (not revoke)
    with database.session_factory() as session:
        assert session.get(ManagedInput, input_id).state == (
            "provisioning" if revoke else "paused")
        assert session.get(ManagedInput, input_id).drain_warning is None
        assert (session.get(ManagedAgent, agent_id).revoked_at is not None) is revoke
        assert not session.get(Source, source_id).is_enabled
        assert session.scalar(select(ManagedTopic).where(
            ManagedTopic.source_id == source_id)).state == "error"
        assert not session.scalar(select(ManagedIngestUncertain).where(
            ManagedIngestUncertain.input_id == input_id))
        assert not session.scalar(select(AgentDelivery).where(
            AgentDelivery.source_id == source_id))
        assert not session.scalar(select(ProcessedKafkaRecord).where(
            ProcessedKafkaRecord.source_id == source_id))
    if revoke:
        with database.session_factory() as session:
            entry = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).remove_input(input_id)
            assert entry.state == "draining"
            assert entry.drain_warning == "revoked_host_unknown"
        assert _drain(database, NoMetadata()).reconcile_one()
        with database.session_factory() as session:
            entry = session.get(ManagedInput, input_id)
            source = session.get(Source, source_id)
            assert entry.state == "removed"
            assert source.is_archived and not source.is_enabled
            assert source.normalizer_id is None
            assert session.scalar(select(ManagedTopic).where(
                ManagedTopic.source_id == source_id)).state == "removing"


def test_missing_identity_after_ready_waits_for_provisioner_recovery(
    isolated_migration_database, monkeypatch,
):
    _, database = isolated_migration_database
    agent_id, secret, input_id, source_id, _ = _source(database)
    with database.session_factory() as session:
        entry = session.get(ManagedInput, input_id)
        source = session.get(Source, source_id)
        entry.state = "provisioning"
        entry.first_started_at = None
        source.is_enabled = False
        source.kafka_topic_identity = None
        session.commit()
    _report_stop(database, agent_id, secret, operation="stop")
    drain = _drain(database)
    assert not drain.reconcile_one()
    with database.session_factory() as session:
        assert session.get(ManagedInput, input_id).drain_warning == "topic_identity_unavailable"
        assert session.get(ManagedAgent, agent_id).revoked_at is None
        session.get(Source, source_id).kafka_topic_identity = "synthetic-topic-identity"
        session.commit()
    monkeypatch.setattr("confluent_kafka.Consumer", _EmptyConsumer)
    assert drain.reconcile_one()
    with database.session_factory() as session:
        assert session.get(ManagedInput, input_id).state == "paused"
        assert session.get(ManagedAgent, agent_id).revoked_at is None


def test_missing_identity_with_admitted_work_stays_explained_and_unpaused(
    isolated_migration_database,
):
    _, database = isolated_migration_database
    agent_id, secret, input_id, source_id, _ = _source(database)
    with database.session_factory() as session:
        session.get(Source, source_id).kafka_topic_identity = None
        session.commit()
    _report_stop(database, agent_id, secret, operation="stop")
    assert not _drain(database).reconcile_one()
    with database.session_factory() as session:
        entry = session.get(ManagedInput, input_id)
        assert entry.state == "draining"
        assert entry.drain_warning == "topic_identity_unavailable"
        assert session.get(ManagedAgent, agent_id).revoked_at is None


def test_revoked_missing_identity_keeps_admitted_work_visible(
    isolated_migration_database,
):
    _, database = isolated_migration_database
    agent_id, secrets, input_id, source_id, normalizer_id = _source(database)
    with database.session_factory() as session:
        source = session.get(Source, source_id)
        now = datetime.now(UTC)
        session.add(ProcessedKafkaRecord(
            id=uuid4(), connection_id=source.connection_id,
            connection_identity=source.connection_id,
            kafka_topic_identity="synthetic-topic-identity", source_id=source_id,
            normalizer_id=normalizer_id, kafka_topic=source.topic_name,
            kafka_partition=0, kafka_offset=0, result_status="complete",
            backend_received_at=now, backend_processed_at=now,
        ))
        source.kafka_topic_identity = None
        session.commit()
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        assert service.revoke_agent(agent_id)["status"] == "revoked"
        assert service.remove_input(input_id).state == "draining"
        with pytest.raises(DomainError):
            service.authenticate(agent_id, secrets["control_secret"])
    assert not _drain(database).reconcile_one()
    with database.session_factory() as session:
        entry = session.get(ManagedInput, input_id)
        source = session.get(Source, source_id)
        assert entry.state == "draining"
        assert entry.drain_warning == "topic_identity_unavailable"
        assert not source.is_archived
        assert session.scalar(select(ProcessedKafkaRecord).where(
            ProcessedKafkaRecord.source_id == source_id,
            ProcessedKafkaRecord.kafka_offset == 0)) is not None


def test_provisioner_failure_then_recovery_preserves_stop_boundary(
    isolated_migration_database, monkeypatch,
):
    _, database = isolated_migration_database
    agent_id, secret, input_id, source_id, _ = _source(database)
    with database.session_factory() as session:
        entry = session.get(ManagedInput, input_id)
        source = session.get(Source, source_id)
        work_topic = session.scalar(select(ManagedTopic).where(ManagedTopic.source_id == source_id))
        sample_topic = session.scalar(select(ManagedTopic).where(
            ManagedTopic.agent_id == agent_id, ManagedTopic.source_id.is_(None)))
        entry.state = "provisioning"
        entry.first_started_at = None
        source.is_enabled = False
        source.kafka_topic_identity = None
        work_topic.state = "pending"
        work_topic.topic_identity = None
        sample_topic.state = "ready"
        session.commit()

    class Admin:
        created = False

        def create_topic(self, *_args):
            self.created = True

        def set_credential(self, *_args):
            pass

        def grant_write(self, *_args):
            pass

    class Metadata:
        attempts = 0

        def metadata_for_topic(self, *_args):
            self.attempts += 1
            if self.attempts == 1:
                raise RuntimeError("synthetic metadata outage")
            return SimpleNamespace(
                topics=(SimpleNamespace(identity="synthetic-topic-identity"),)
                if admin.created else (), cluster_identity="synthetic-cluster")

    admin = Admin()
    provisioner = ManagedTopicProvisioner(
        database, admin, Metadata(), SimpleNamespace(read_text=lambda **_kw: "synthetic"))
    assert not provisioner.reconcile_one()
    _report_stop(database, agent_id, secret, operation="stop")
    assert provisioner.reconcile_one()
    with database.session_factory() as session:
        assert session.get(Source, source_id).kafka_topic_identity == "synthetic-topic-identity"
        assert session.get(ManagedInput, input_id).state == "draining"
        assert not session.get(Source, source_id).is_enabled
    monkeypatch.setattr("confluent_kafka.Consumer", _EmptyConsumer)
    assert _drain(database).reconcile_one()
    with database.session_factory() as session:
        assert session.get(ManagedInput, input_id).state == "paused"
        assert session.get(ManagedAgent, agent_id).revoked_at is None


def test_unresolved_first_input_does_not_starve_durable_second(
    isolated_migration_database, monkeypatch,
):
    _, database = isolated_migration_database
    first = _source(database)
    second = _source(database, name="second source",
                     topic_identity="synthetic-second-topic-identity")
    ordered = sorted((first, second), key=lambda values: values[2])
    waiting, durable = ordered
    with database.session_factory() as session:
        for values in ordered:
            session.get(ManagedInput, values[2]).state = "draining"
        session.add(ManagedIngestUncertain(
            input_id=waiting[2], delivery_id=UUID("00000000-0000-0000-0000-000000000001"),
            payload_hash="synthetic"))
        session.commit()
    monkeypatch.setattr("confluent_kafka.Consumer", _EmptyConsumer)
    class Metadata:
        def metadata_for_topic(self, _config, topic_name, _timeout):
            identity = ("synthetic-second-topic-identity" if topic_name.endswith(second[3].hex)
                        else "synthetic-topic-identity")
            return SimpleNamespace(topics=(SimpleNamespace(identity=identity),),
                                   cluster_identity="synthetic-cluster")

    assert _drain(database, Metadata()).reconcile_one()
    with database.session_factory() as session:
        assert session.get(ManagedInput, waiting[2]).state == "draining"
        assert session.get(ManagedInput, waiting[2]).drain_warning == "delivery_outcome_unknown"
        assert session.get(ManagedInput, durable[2]).state == "paused"


def test_repeated_control_waits_for_drain_lock_without_deadlock(
    isolated_migration_database, monkeypatch,
):
    _, database = isolated_migration_database
    agent_id, _, input_id, source_id, _ = _source(database)
    entered, release = Event(), Event()

    class HeldMetadata(_Metadata):
        def metadata_for_topic(self, *_args):
            entered.set()
            assert release.wait(5)
            return super().metadata_for_topic(*_args)

    with database.session_factory() as session:
        session.get(ManagedInput, input_id).state = "draining"
        session.commit()
    monkeypatch.setattr("confluent_kafka.Consumer", _EmptyConsumer)
    drain = _drain(database, HeldMetadata())

    def repeat_control():
        with database.session_factory() as session:
            service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
            return service.stop_agent(agent_id)

    with ThreadPoolExecutor(max_workers=2) as workers:
        draining = workers.submit(drain.reconcile_one)
        assert entered.wait(3)
        revoking = workers.submit(repeat_control)
        assert not revoking.done()
        with database.session_factory() as session:
            assert session.get(ManagedInput, input_id).state == "draining"
            assert session.get(ManagedAgent, agent_id).revoked_at is None
        release.set()
        assert draining.result(timeout=5)
        assert revoking.result(timeout=5)["status"] == "already_stopped"
    with database.session_factory() as session:
        assert session.get(ManagedInput, input_id).state == "paused"
        assert session.get(Source, source_id).is_enabled is False
        assert session.get(ManagedAgent, agent_id).revoked_at is None


def test_revoke_waits_for_drain_lock_and_keeps_uncovered_work(
    isolated_migration_database, monkeypatch,
):
    _, database = isolated_migration_database
    agent_id, secrets, input_id, source_id, normalizer_id = _source(database)
    entered, release = Event(), Event()

    class HeldMetadata(_Metadata):
        def metadata_for_topic(self, *_args):
            entered.set()
            assert release.wait(10)
            return super().metadata_for_topic(*_args)

    class OneRecordConsumer(_EmptyConsumer):
        def get_watermark_offsets(self, _partition, *, timeout):
            return 0, 1

    with database.session_factory() as session:
        session.get(ManagedInput, input_id).state = "draining"
        session.commit()
    monkeypatch.setattr("confluent_kafka.Consumer", OneRecordConsumer)
    drain = _drain(database, HeldMetadata())

    def revoke():
        with database.session_factory() as session:
            return ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).revoke_agent(
                agent_id)

    with ThreadPoolExecutor(max_workers=2) as workers:
        draining = workers.submit(drain.reconcile_one)
        assert entered.wait(5)
        revoking = workers.submit(revoke)
        assert not revoking.done()
        with database.session_factory() as session:
            assert session.get(ManagedInput, input_id).state == "draining"
            assert session.get(ManagedAgent, agent_id).revoked_at is None
        release.set()
        assert not draining.result(timeout=10)
        assert revoking.result(timeout=10) == {
            "source_ids": [source_id], "status": "revoked"}
    with database.session_factory() as session:
        agent = session.get(ManagedAgent, agent_id)
        entry = session.get(ManagedInput, input_id)
        source = session.get(Source, source_id)
        assert agent.revoked_at is not None
        assert agent.control_secret_hash is None and agent.ingest_secret_hash is None
        assert entry.state == "draining"
        assert entry.drain_warning == "offset_history_incomplete"
        assert not source.is_archived
        with pytest.raises(DomainError):
            ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).authenticate(
                agent_id, secrets["control_secret"])
    ingest = AgentIngestService(database, SimpleNamespace())
    try:
        with pytest.raises(HTTPException) as denied:
            ingest.authenticate(agent_id, secrets["ingest_secret"])
        assert denied.value.status_code == 401
    finally:
        ingest.workers.shutdown(wait=True)
    assert drain.reconcile_one()
    with database.session_factory() as session:
        entry = session.get(ManagedInput, input_id)
        assert entry.drain_boundary["partitions"] == {"0": 1}
        assert entry.drain_warning == "revoked_host_unknown"
        assert entry.state == "draining"
    assert not drain.reconcile_one()
    with database.session_factory() as session:
        source = session.get(Source, source_id)
        entry = session.get(ManagedInput, input_id)
        assert entry.drain_warning == "offset_history_incomplete"
        assert not source.is_archived
        now = datetime.now(UTC)
        session.add(ProcessedKafkaRecord(
            id=uuid4(), connection_id=source.connection_id,
            connection_identity=source.connection_id,
            kafka_topic_identity="synthetic-topic-identity", source_id=source_id,
            normalizer_id=normalizer_id, kafka_topic=source.topic_name,
            kafka_partition=0, kafka_offset=0, result_status="complete",
            backend_received_at=now, backend_processed_at=now,
        ))
        session.commit()
    assert drain.reconcile_one()
    with database.session_factory() as session:
        entry = session.get(ManagedInput, input_id)
        source = session.get(Source, source_id)
        assert entry.state == "removed"
        assert source.is_archived and not source.is_enabled
        assert source.normalizer_id is None
