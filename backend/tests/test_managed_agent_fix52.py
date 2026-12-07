"""Regression checks for server-owned managed agent boundaries."""

import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, text

from app.core.errors import DomainError
from app.managed_drain import ManagedDrainSupervisor
from app.managed_identity import (
    INTERNAL_BOOTSTRAP,
    INTERNAL_CONNECTION_ID,
    INTERNAL_CONNECTION_NAME,
)
from app.models import (
    KafkaConnection,
    KafkaOperationalEvent,
    ManagedAgent,
    ManagedCommand,
    ManagedInput,
    ManagedSample,
    ManagedTopic,
    Normalizer,
    ProcessedKafkaRecord,
)
from app.normalization.schema import RULE_EXAMPLE
from app.repositories.sqlalchemy import SqlAlchemyUnitOfWork
from app.repositories.sqlalchemy.administration import SqlAlchemyNormalizerRepository
from app.repositories.sqlalchemy.connections import (
    SqlAlchemyKafkaConnectionRepository,
    SqlAlchemySourceRepository,
)
from app.repositories.sqlalchemy.managed_agents import SqlAlchemyManagedAgentRepository
from app.repositories.sqlalchemy.managed_drain import SqlAlchemyManagedDrainUnit
from app.schemas.administration import NormalizerPatch
from app.schemas.connections import (
    KafkaConnectionCreate,
    KafkaConnectionPatch,
    SourceNormalizerUpdate,
    SourcePatch,
)
from app.services.implementations.administration import NormalizerAdministration
from app.services.implementations.connections import (
    KafkaConnectionServiceImpl,
    SourceServiceImpl,
)
from app.services.implementations.managed_agents import ManagedAgentService


def _enrolled(session):
    service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
    created = service.create_agent("synthetic edge", "linux")
    agent_id = UUID(created["agent_id"])
    secret = service.enroll(created["registration_code"], verifier=str(uuid4()))
    return service, created, agent_id, secret


def _bound_source(session):
    service, _, agent_id, secret = _enrolled(session)
    entry = service.create_input(agent_id, {
        "kind": "file", "selector": "/tmp/synthetic.log"})
    command = session.scalar(select(ManagedCommand).where(
        ManagedCommand.input_id == entry.id))
    command.state = "applied"
    entry.state = "prepared"
    entry.sample_ready = True
    normalizer = Normalizer(name=f"synthetic-{uuid4()}",
                            rule={"format_version": 1, "variants": []})
    session.add(normalizer)
    session.commit()
    source = service.activate(entry.id, "synthetic source", normalizer.id)
    return service, agent_id, secret, entry, source, normalizer


def _migration(url: str, *args: str, succeeds: bool = True) -> str:
    backend = Path(__file__).resolve().parents[1]
    environment = {**os.environ, "DATABASE_URL": url}
    environment.pop("DATABASE_URL_FILE", None)
    result = subprocess.run([sys.executable, "-B", "-m", "alembic", *args],
                            cwd=backend, env=environment, capture_output=True,
                            text=True, check=False)
    assert (result.returncode == 0) is succeeds, (result.stdout + result.stderr)[-1000:]
    return result.stdout + result.stderr


def _revision(session) -> str:
    return session.scalar(text("SELECT version_num FROM alembic_version"))


def test_lost_enrollment_response_requires_original_verifier(isolated_migration_database):
    _, database = isolated_migration_database
    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        created = service.create_agent("synthetic edge", "linux")
        agent_id = UUID(created["agent_id"])
        verifier = str(uuid4())
        first = service.enroll(created["registration_code"], verifier=verifier)
        with pytest.raises(DomainError) as rejected:
            service.enroll(created["registration_code"], verifier=str(uuid4()))
        assert rejected.value.status_code == 401
        resumed = service.enroll(created["registration_code"], verifier=verifier)
        assert resumed["agent_id"] == first["agent_id"]
        assert resumed["control_secret"] != first["control_secret"]
        with pytest.raises(DomainError):
            service.authenticate(agent_id, first["control_secret"])
        service.poll(service.authenticate(agent_id, resumed["control_secret"]), 0)
        with pytest.raises(DomainError) as consumed:
            service.enroll(created["registration_code"], verifier=verifier)
        assert consumed.value.status_code == 401


def test_failed_report_keeps_applied_revision_until_same_command_recovers(
    isolated_migration_database,
):
    _, database = isolated_migration_database
    with database.session_factory() as session:
        service, _, agent_id, secret = _enrolled(session)
        agent = service.update_endpoint(agent_id, "https://first.example", None)
        first = session.scalar(select(ManagedCommand).where(
            ManagedCommand.agent_id == agent_id))
        report = {"report_seq": 1, "command_id": str(first.id),
                  "status": "waiting", "revision": 0,
                  "outcome": {"reason": "synthetic TLS refusal"}}
        service.report(service.authenticate(agent_id, secret["control_secret"]), report)
        transition_at = first.updated_at
        service.report(service.authenticate(agent_id, secret["control_secret"]), {
            **report, "report_seq": 2,
        })
        assert first.updated_at == transition_at
        report = {**report, "report_seq": 3, "status": "failed", "revision": 1}
        service.report(service.authenticate(agent_id, secret["control_secret"]), report)
        assert (agent.desired_revision, agent.terminal_revision,
                agent.applied_revision) == (1, 1, 0)
        assert service.report(service.authenticate(
            agent_id, secret["control_secret"]), report)["report_seq"] == 3
        assert first.outcome["reason"] == "synthetic TLS refusal"
        service.update_endpoint(agent_id, "https://second.example", None)
        second = session.scalar(select(ManagedCommand).where(
            ManagedCommand.agent_id == agent_id, ManagedCommand.revision == 2))
        service.report(service.authenticate(agent_id, secret["control_secret"]), {
            "report_seq": 4, "command_id": str(second.id),
            "status": "applied", "revision": 2, "outcome": {},
        })
        assert (agent.desired_revision, agent.terminal_revision,
                agent.applied_revision) == (2, 2, 2)
        assert first.state == "superseded"
        assert first.outcome["reason"] == "synthetic TLS refusal"
        assert agent.applied_settings["server"] == "https://second.example"


def test_internal_connection_identity_and_name_cannot_be_hijacked(
    isolated_migration_database,
):
    _, database = isolated_migration_database
    with database.session_factory() as session:
        user_row = KafkaConnection(name=INTERNAL_CONNECTION_NAME,
                                   bootstrap_servers=["foreign:9092"])
        session.add(user_row)
        session.commit()
        with pytest.raises(DomainError) as conflict:
            ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).create_agent("synthetic edge", "linux")
        assert conflict.value.code == "managed_connection_name_conflict"
        session.delete(user_row)
        session.commit()
        _, _, agent_id, _ = _enrolled(session)
        connection = session.get(KafkaConnection, INTERNAL_CONNECTION_ID)
        assert connection.id == session.get(ManagedAgent, agent_id).connection_id
        assert tuple(connection.bootstrap_servers) == INTERNAL_BOOTSTRAP
        adapter = KafkaConnectionServiceImpl(
            SqlAlchemyKafkaConnectionRepository(session), SqlAlchemyUnitOfWork(session),
            object(), 1)
        with pytest.raises(DomainError) as reserved:
            adapter.create(KafkaConnectionCreate(name=INTERNAL_CONNECTION_NAME,
                                                 bootstrap_servers=["foreign:9092"]))
        assert reserved.value.status_code == 409
        with pytest.raises(DomainError):
            adapter.update(connection.id, KafkaConnectionPatch(name="renamed"))
        with pytest.raises(DomainError):
            adapter.delete(connection.id)
        session.refresh(connection)
        assert connection.name == INTERNAL_CONNECTION_NAME
        assert tuple(connection.bootstrap_servers) == INTERNAL_BOOTSTRAP


@pytest.mark.parametrize("state,enabled", [
    ("active", True), ("stopping", True), ("paused", False),
])
def test_legacy_source_routes_reject_managed_flow_changes(
    isolated_migration_database, state, enabled,
):
    _, database = isolated_migration_database
    with database.session_factory() as session:
        managed, _, agent_id, _ = _enrolled(session)
        entry = managed.create_input(agent_id, {
            "kind": "file", "selector": "/tmp/synthetic.log"})
        command = session.scalar(select(ManagedCommand).where(
            ManagedCommand.input_id == entry.id))
        command.state = "applied"
        entry.state = "prepared"
        entry.sample_ready = True
        normalizer = Normalizer(name=f"synthetic-{uuid4()}",
                                rule={"format_version": 1, "variants": []})
        session.add(normalizer)
        session.commit()
        source = managed.activate(entry.id, "synthetic source", normalizer.id)
        entry.state = state
        source.is_enabled = enabled
        session.commit()
        adapter = SourceServiceImpl(
            SqlAlchemySourceRepository(session),
            SqlAlchemyKafkaConnectionRepository(session),
            SqlAlchemyNormalizerRepository(session), SqlAlchemyUnitOfWork(session),
            object(), 1)
        for operation in (
            lambda: adapter.update(source.id, SourcePatch(topic_name="foreign")),
            lambda: adapter.set_normalizer(source.id, SourceNormalizerUpdate(
                normalizer_id=None)),
            lambda: adapter.enable(source.id),
            lambda: adapter.disable(source.id),
            lambda: adapter.delete(source.id),
        ):
            with pytest.raises(DomainError) as blocked:
                operation()
            assert blocked.value.code == "managed_source_lifecycle_required"
            session.rollback()
        assert adapter.update(source.id, SourcePatch(name="renamed")).name == "renamed"
        session.refresh(entry)
        assert entry.state == state
        assert entry.source_id == source.id
        assert source.is_enabled == enabled
        assert source.normalizer_id == normalizer.id


def test_attached_normalizer_cannot_change_rule_or_delete(
    isolated_migration_database,
):
    _, database = isolated_migration_database
    with database.session_factory() as session:
        managed, _, agent_id, _ = _enrolled(session)
        entry = managed.create_input(agent_id, {
            "kind": "file", "selector": "/tmp/synthetic.log"})
        command = session.scalar(select(ManagedCommand).where(
            ManagedCommand.input_id == entry.id))
        command.state = "applied"
        entry.state = "prepared"
        entry.sample_ready = True
        normalizer = Normalizer(name=f"synthetic-{uuid4()}", version=1,
                                rule={"format_version": 1, "variants": []})
        session.add(normalizer)
        session.commit()
        source = managed.activate(entry.id, "synthetic source", normalizer.id)
        adapter = NormalizerAdministration(SqlAlchemyNormalizerRepository(session),
                                           SqlAlchemyUnitOfWork(session))
        with pytest.raises(DomainError) as blocked:
            adapter.update(normalizer.id,
                           NormalizerPatch(version=1, rule=RULE_EXAMPLE), uuid4())
        assert blocked.value.code == "normalizer_source_attached"
        session.rollback()
        with pytest.raises(DomainError) as blocked:
            adapter.delete(normalizer.id, 1)
        assert blocked.value.code == "normalizer_source_attached"
        session.rollback()
        assert session.get(Normalizer, normalizer.id).rule == {
            "format_version": 1, "variants": []}
        assert session.get(ManagedInput, entry.id).source_id == source.id


def test_managed_migration_rejects_nonempty_downgrade_and_allows_empty_cycle(
    isolated_migration_database,
):
    url, database = isolated_migration_database
    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        created = service.create_agent("synthetic edge", "linux")
        agent_id = UUID(created["agent_id"])
        before_revision = _revision(session)
        topic_ids = set(session.scalars(select(ManagedTopic.id).where(
            ManagedTopic.agent_id == agent_id)))
        assert topic_ids
        failure = _migration(url, "downgrade", "0033_agent_delivery", succeeds=False)
        assert "downgrade would discard managed_topics" in failure
        session.expire_all()
        assert _revision(session) == before_revision
        assert session.get(ManagedAgent, agent_id) is not None
        assert set(session.scalars(select(ManagedTopic.id).where(
            ManagedTopic.agent_id == agent_id))) == topic_ids
        session.execute(text("DELETE FROM app.managed_topics"))
        session.execute(text("DELETE FROM app.managed_agents"))
        session.commit()
    _migration(url, "downgrade", "0033_agent_delivery")
    _migration(url, "upgrade", "head")
    with database.session_factory() as session:
        assert _revision(session) == before_revision


@pytest.mark.parametrize("pending_hash,queued_command", [
    (True, False), (False, True),
])
def test_rotation_migration_keeps_pending_secret_or_command(
    isolated_migration_database, pending_hash, queued_command,
):
    url, database = isolated_migration_database
    with database.session_factory() as session:
        _, _, agent_id, _ = _enrolled(session)
        agent = session.get(ManagedAgent, agent_id)
        if pending_hash:
            agent.pending_control_secret_hash = "synthetic-hash"
        command_id = uuid4() if queued_command else None
        if queued_command:
            session.add(ManagedCommand(id=command_id, agent_id=agent_id, revision=1,
                                       kind="replace_credentials",
                                       payload={"kind": "control_secret"},
                                       state="pending"))
        session.commit()
        before_revision = _revision(session)
        failure = _migration(url, "downgrade", "0034_managed_agents", succeeds=False)
        assert "downgrade would discard" in failure
        session.expire_all()
        assert _revision(session) == before_revision
        assert session.get(ManagedAgent, agent_id) is not None
        if pending_hash:
            assert agent.pending_control_secret_hash == "synthetic-hash"
        if command_id is not None:
            assert session.get(ManagedCommand, command_id).state == "pending"
        if queued_command:
            session.execute(text("DELETE FROM app.managed_commands"))
        agent.pending_control_secret_hash = None
        session.commit()
    _migration(url, "downgrade", "0034_managed_agents")
    _migration(url, "upgrade", "head")
    with database.session_factory() as session:
        assert _revision(session) == before_revision


def test_delivery_migration_keeps_receipts_and_duplicate_links(
    isolated_migration_database,
):
    url, database = isolated_migration_database
    with database.session_factory() as session:
        before_revision = _revision(session)
    _migration(url, "downgrade", "0033_agent_delivery")
    with database.session_factory() as session:
        received = datetime.now(UTC)
        first_id = uuid4()
        first = ProcessedKafkaRecord(
            id=first_id, connection_identity=uuid4(), kafka_topic="synthetic",
            kafka_partition=0, kafka_offset=0, result_status="complete",
            backend_received_at=received, backend_processed_at=received)
        session.add(first)
        session.flush()
        receipt = {"agent_id": uuid4(), "source_id": uuid4(),
                   "delivery_id": uuid4(), "processed_record_id": first_id,
                   "result_status": "complete"}
        session.execute(text("""
            INSERT INTO logs.agent_deliveries
                (agent_id, source_id, delivery_id, processed_record_id, result_status)
            VALUES (:agent_id, :source_id, :delivery_id, :processed_record_id,
                    :result_status)
        """), receipt)
        session.commit()
        failure = _migration(url, "downgrade", "0032_event_archive_coordinates",
                             succeeds=False)
        assert "managed delivery receipts" in failure
        session.expire_all()
        assert _revision(session) == "0033_agent_delivery"
        assert session.scalar(text("""
            SELECT count(*) FROM logs.agent_deliveries
            WHERE agent_id = :agent_id AND source_id = :source_id
                AND delivery_id = :delivery_id
                AND processed_record_id = :processed_record_id
        """), receipt) == 1
        session.execute(text("DELETE FROM logs.agent_deliveries"))
        second_id = uuid4()
        second = ProcessedKafkaRecord(
            id=second_id, connection_identity=first.connection_identity,
            kafka_topic="synthetic", kafka_partition=0, kafka_offset=1,
            result_status="complete", duplicate_of_id=first_id,
            backend_received_at=received, backend_processed_at=received)
        session.add(second)
        session.commit()
        failure = _migration(url, "downgrade", "0032_event_archive_coordinates",
                             succeeds=False)
        assert "duplicate Kafka links" in failure
        session.expire_all()
        assert _revision(session) == "0033_agent_delivery"
        assert session.scalar(text("""
            SELECT count(*) FROM logs.processed_kafka_records
            WHERE id = :second_id AND duplicate_of_id = :first_id
        """), {"second_id": second_id, "first_id": first_id}) == 1
        second.duplicate_of_id = None
        session.commit()
    _migration(url, "downgrade", "0032_event_archive_coordinates")
    _migration(url, "upgrade", "head")
    with database.session_factory() as session:
        assert _revision(session) == before_revision


def test_retention_gap_drain_has_visible_terminal_outcome(
    isolated_migration_database, monkeypatch,
):
    _, database = isolated_migration_database
    with database.session_factory() as session:
        _, agent_id, _, entry, source, _ = _bound_source(session)
        connection = session.get(KafkaConnection, source.connection_id)
        topic = session.scalar(select(ManagedTopic).where(ManagedTopic.source_id == source.id))
        connection.cluster_identity = "synthetic-cluster"
        source.kafka_topic_identity = "synthetic-generation"
        source.is_enabled = True
        topic.topic_identity = "synthetic-generation"
        topic.state = "ready"
        entry.state = "draining"
        session.get(ManagedAgent, agent_id).revoked_at = datetime.now(UTC)
        received = datetime.now(UTC)
        for offset in (3, 4):
            session.add(ProcessedKafkaRecord(
                id=uuid4(), connection_identity=connection.id,
                kafka_topic_identity="synthetic-generation", source_id=source.id,
                kafka_topic=source.topic_name, kafka_partition=0,
                kafka_offset=offset, result_status="complete",
                backend_received_at=received, backend_processed_at=received))
        session.commit()

        class FakeConsumer:
            def __init__(self, _options):
                pass

            def list_topics(self, topic, timeout):
                return SimpleNamespace(topics={topic: SimpleNamespace(
                    error=None, partitions={0: object()})})

            def get_watermark_offsets(self, _partition, timeout):
                return (3, 5)

            def close(self):
                pass

        class FakeMetadata:
            def metadata_for_topic(self, *_args):
                return SimpleNamespace(
                    topics=(SimpleNamespace(identity="synthetic-generation"),),
                    cluster_identity="synthetic-cluster")

        class FakeSecurity:
            def client_options(self, _bootstrap):
                return {}

        import confluent_kafka

        monkeypatch.setattr(confluent_kafka, "Consumer", FakeConsumer)
        supervisor = ManagedDrainSupervisor(database, FakeMetadata(), FakeSecurity())
        assert SqlAlchemyManagedDrainUnit(session).covered(
            source.id, "synthetic-generation", 0, 5
        ) == (False, False)
        assert supervisor.reconcile_one()
        session.refresh(entry)
        session.refresh(source)
        assert entry.drain_boundary["partitions"] == {"0": 5}
        assert entry.drain_warning == "revoked_host_unknown"
        assert entry.state == "draining" and not source.is_archived
        assert not supervisor.reconcile_one()
        session.refresh(entry)
        session.refresh(source)
        assert entry.state == "draining"
        assert entry.drain_warning == "offset_history_incomplete"
        assert not source.is_archived
        session.add(
            KafkaOperationalEvent(
                kind="retention_gap",
                reason_code="offset_below_low_watermark",
                source_id=source.id,
                source_identity=source.id,
                source_name=source.name,
                connection_id=connection.id,
                connection_identity=connection.id,
                connection_name=connection.name,
                cluster_identity="synthetic-cluster",
                topic_name=source.topic_name,
                old_topic_identity="synthetic-generation",
                kafka_partition=0,
                offset_start=0,
                offset_end=3,
            )
        )
        session.commit()
        assert SqlAlchemyManagedDrainUnit(session).covered(
            source.id, "synthetic-generation", 0, 5
        ) == (True, True)
        assert supervisor.reconcile_one()
        session.refresh(entry)
        session.refresh(source)
        session.refresh(topic)
        assert entry.state == "removed"
        assert entry.drain_warning == "retention_gap_confirmed"
        assert source.is_archived and not source.is_enabled
        assert topic.state == "removing"


def test_removed_source_clears_sample_and_releases_normalizer(
    isolated_migration_database,
):
    _, database = isolated_migration_database
    with database.session_factory() as session:
        service, agent_id, secret, entry, source, normalizer = _bound_source(session)
        topic = session.scalar(select(ManagedTopic).where(ManagedTopic.source_id == source.id))
        session.add(ManagedSample(id=uuid4(), input_id=entry.id,
                                  draft_id=entry.draft_id, sample_run_id=uuid4(),
                                  delivery_id=uuid4(), timestamp="2026-12-03T00:00:00Z",
                                  log="synthetic raw sample"))
        entry.state = "paused"
        session.commit()
        service.remove_input(entry.id)
        command = session.scalar(select(ManagedCommand).where(
            ManagedCommand.input_id == entry.id,
            ManagedCommand.kind == "remove_source"))
        service.report(service.authenticate(agent_id, secret["control_secret"]), {
            "report_seq": 1, "command_id": str(command.id),
            "status": "applied", "revision": command.revision, "outcome": {},
        })
        assert session.scalar(select(ManagedSample.id).where(
            ManagedSample.input_id == entry.id).limit(1)) is None
        assert entry.state == "removed"
        assert source.is_archived and not source.is_enabled
        assert source.normalizer_id is None
        assert session.get(Normalizer, normalizer.id) is not None
        assert topic.state == "removing"


def test_concurrent_command_and_report_use_agent_before_input_lock(
    isolated_migration_database,
):
    _, database = isolated_migration_database
    with database.session_factory() as session:
        service, _, agent_id, secret = _enrolled(session)
        entry = service.create_input(agent_id, {
            "kind": "file", "selector": "/tmp/synthetic.log"})
        command = session.scalar(select(ManagedCommand).where(
            ManagedCommand.input_id == entry.id,
            ManagedCommand.state == "pending"))
        input_id = entry.id
        revision = command.revision
        command_id = command.id
    barrier = Barrier(2)

    def report():
        with database.session_factory() as session:
            service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
            agent = service.authenticate(agent_id, secret["control_secret"])
            barrier.wait(timeout=5)
            time.sleep(0.1)
            service.report(agent, {"report_seq": 1, "command_id": str(command_id),
                                   "status": "applied", "revision": revision,
                                   "outcome": {}})

    def command_again():
        with database.session_factory() as session:
            barrier.wait(timeout=5)
            return ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).update_input(
                input_id, {"kind": "file", "selector": "/tmp/third.log"}).state

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(report), executor.submit(command_again)]
        assert futures[0].result(timeout=8) is None
        assert futures[1].result(timeout=8) == "draft"
    with database.session_factory() as session:
        assert session.get(ManagedInput, input_id).desired_revision == 2
