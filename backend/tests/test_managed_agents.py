"""Managed HTTPS agent state transitions on a separate PostgreSQL test DB."""

import os
import subprocess
import sys
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from confluent_kafka import KafkaException
from cryptography.fernet import Fernet
from fastapi import HTTPException
from sqlalchemy import select, text

from app.agent_ingest_app import AgentIngestService, IngestBatch, IngestRecord
from app.agent_ingest_producer import ConfluentDeliveryProducer
from app.core.errors import DomainError
from app.ecs import PackagedEcsCatalog
from app.kafka import ConfluentKafkaConsumer, KafkaMessage
from app.models import (
    KafkaConnection,
    ManagedCommand,
    ManagedInput,
    ManagedTopic,
    Normalizer,
    Source,
)
from app.normalization.engine import NormalizationEngine
from app.repositories.sqlalchemy.managed_agents import SqlAlchemyManagedAgentRepository
from app.services.implementations import managed_agents
from app.services.implementations.consumers import _bounded_message
from app.services.implementations.managed_agents import ManagedAgentService


class NoPublish:
    def publish(self, *_args, **_kwargs):
        raise AssertionError("the authentication test must not publish")


def test_kafka_enqueue_exception_keeps_delivery_unconfirmed():
    class FailingClient:
        def produce(self, *_args, **_kwargs):
            raise KafkaException("synthetic broker failure")

    producer = ConfluentDeliveryProducer.__new__(ConfluentDeliveryProducer)
    producer.client = FailingClient()
    producer._inflight_lock = threading.Lock()
    producer._inflight = defaultdict(list)
    assert not producer.publish("synthetic-topic", uuid4(), uuid4(), [{
        "delivery_id": str(uuid4()), "timestamp": datetime.now(UTC).isoformat(),
        "log": "synthetic log",
    }])


def test_kafka_retry_waits_for_previous_unfinished_callback():
    class DeferredClient:
        def __init__(self):
            self.callbacks = []

        def produce(self, *_args, **kwargs):
            self.callbacks.append(kwargs["on_delivery"])

    producer = ConfluentDeliveryProducer.__new__(ConfluentDeliveryProducer)
    producer.client = DeferredClient()
    producer._inflight_lock = threading.Lock()
    producer._inflight = defaultdict(list)
    record = {"delivery_id": str(uuid4()), "timestamp": datetime.now(UTC).isoformat(),
              "log": "synthetic log"}
    agent_id, source_id = uuid4(), uuid4()
    assert not producer.publish("synthetic-topic", agent_id, source_id, [record], timeout=0.01)
    with ThreadPoolExecutor(max_workers=1) as workers:
        retry = workers.submit(producer.publish, "synthetic-topic", agent_id,
                               source_id, [record], 1)
        time.sleep(0.05)
        assert len(producer.client.callbacks) == 1
        producer.client.callbacks[0](Exception("synthetic timeout"), None)
        deadline = time.monotonic() + 1
        while len(producer.client.callbacks) == 1 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert len(producer.client.callbacks) == 2
        producer.client.callbacks[1](None, None)
        assert retry.result(timeout=1)


def test_managed_json_expansion_is_not_a_source_size_failure():
    value = ('{"timestamp":"2026-12-03T00:00:00Z","log":"' +
             "\\\\" * 600_000 + '"}').encode("utf-8")
    headers = (("diploma-agent-id", str(uuid4()).encode("ascii")),)
    message = KafkaMessage("synthetic", 0, 0, value, datetime.now(UTC), headers=headers)
    assert _bounded_message(message).value == value
    assert _bounded_message(message).rejected_size is None
    legacy = KafkaMessage("synthetic", 0, 0, value, datetime.now(UTC))
    assert _bounded_message(legacy).rejected_size == len(value)

    class BrokerMessage:
        def value(self):
            return value

        def headers(self):
            return headers

        def topic(self):
            return "synthetic"

        def partition(self):
            return 0

        def offset(self):
            return 0

    assert ConfluentKafkaConsumer._message(BrokerMessage()).value == value


def test_managed_normalization_accepts_raw_mib_without_changing_legacy_limit():
    engine = NormalizationEngine(PackagedEcsCatalog.load())
    rule = {"format_version": 1, "variants": [{
        "key": "plain", "priority": 1,
        "when": {"kind": "prefix", "value": "ok"},
        "blocks": [
            {"key": "message", "kind": "map_ecs", "target": "message",
             "source": {"ref": "log"}, "required": True},
            {"key": "event_time", "kind": "map_ecs", "target": "@timestamp",
             "source": {"literal": "2026-12-03T00:00:00Z"}, "required": True},
        ],
    }]}
    log = "ok" + "x" * (1024 * 1024 - 2)
    envelope = {"timestamp": "2026-12-03T00:00:00Z", "log": log}
    legacy = engine.normalize(rule, envelope)
    assert legacy.status == "failed"
    assert any(item.code == "log_too_long" for item in legacy.diagnostics)
    managed = engine.normalize(rule, envelope, max_log_bytes=1024 * 1024)
    assert managed.status == "complete"
    assert managed.ecs_data["message"] == log


def _alembic(url: str, *args: str) -> None:
    backend = Path(__file__).resolve().parents[1]
    environment = {**os.environ, "DATABASE_URL": url}
    environment.pop("DATABASE_URL_FILE", None)
    subprocess.run([sys.executable, "-B", "-m", "alembic", *args], cwd=backend,
                   env=environment, capture_output=True, check=True)


def test_shared_normalizer_migration_preserves_rule_and_reversible_links(
    isolated_migration_database,
):
    url, database = isolated_migration_database
    _alembic(url, "downgrade", "0035_managed_secret_rotation")
    with database.session_factory() as session:
        connection = KafkaConnection(name=f"shared-{uuid4()}",
                                     bootstrap_servers=["kafka:9092"])
        normalizer = Normalizer(name=f"shared-rule-{uuid4()}", version=3,
                                rule={"format_version": 1, "variants": []})
        session.add_all([connection, normalizer])
        session.flush()
        first_id, second_id = uuid4(), uuid4()
        for source_id, name in ((first_id, "one"), (second_id, "two")):
            session.execute(text("""INSERT INTO app.sources
                (id, name, connection_id, topic_name, normalizer_id)
                VALUES (:id, :name, :connection_id, :topic_name, :normalizer_id)"""), {
                    "id": source_id, "name": name, "connection_id": connection.id,
                    "topic_name": name, "normalizer_id": normalizer.id,
                })
        session.commit()
        old_id = normalizer.id
        split_source_id = session.scalars(select(Source.id).where(
            Source.normalizer_id == old_id).order_by(Source.created_at, Source.id)).all()[1]
        occupied = Normalizer(name=f"{normalizer.name} [source {split_source_id}]",
                              rule={"format_version": 1, "variants": []})
        session.add(occupied)
        session.commit()
    _alembic(url, "upgrade", "head")
    with database.session_factory() as session:
        first = session.get(Source, first_id)
        second = session.get(Source, second_id)
        assert first.normalizer_id != second.normalizer_id
        assert old_id in {first.normalizer_id, second.normalizer_id}
        clone_id = second.normalizer_id if first.normalizer_id == old_id else first.normalizer_id
        clone = session.get(Normalizer, clone_id)
        assert clone.name == f"{normalizer.name} [source {split_source_id}] ~1"
        assert clone.rule == session.get(Normalizer, old_id).rule
        assert clone.version == 3
        assert session.scalar(text("SELECT count(*) FROM app.normalizer_split_history")) == 1
    _alembic(url, "downgrade", "0035_managed_secret_rotation")
    with database.session_factory() as session:
        for source_id in (first_id, second_id):
            assert session.scalar(text(
                "SELECT normalizer_id FROM app.sources WHERE id=:id"),
                {"id": source_id}) == old_id


@pytest.mark.parametrize("kind", ["ingest_secret", "control_secret"])
def test_secret_rotation_keeps_both_generations_until_report(
    kind,
    isolated_migration_database, tmp_path, monkeypatch,
):
    _, database = isolated_migration_database
    key_file = tmp_path / "agent-key"
    key_file.write_bytes(Fernet.generate_key())
    monkeypatch.setattr(managed_agents.app_settings, "agent_credentials_key_file", key_file)
    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        created = service.create_agent("test edge", "linux")
        agent_id = UUID(created["agent_id"])
        initial = service.enroll(created["registration_code"], verifier=str(uuid4()), os_kind="linux")
        command_id = service.rotate_secret(agent_id, kind)
        command = service.poll(service.authenticate(agent_id, initial["control_secret"]), 0)["command"]
        assert command["command_id"] == str(command_id)
        new_secret = command["credentials"][kind]
        assert new_secret != initial[kind]
        stored = session.scalar(select(ManagedCommand).where(ManagedCommand.id == command_id))
        assert new_secret not in str(stored.payload)
        ingest = AgentIngestService(database, NoPublish())
        ingest.authenticate(agent_id, initial["ingest_secret"])
        if kind == "ingest_secret":
            ingest.authenticate(agent_id, new_secret)
        else:
            service.authenticate(agent_id, new_secret)
        reporting_secret = new_secret if kind == "control_secret" else initial["control_secret"]
        service.report(service.authenticate(agent_id, reporting_secret), {
            "report_seq": 1, "command_id": str(command_id), "status": "applied",
            "revision": 1, "outcome": {},
        })
        if kind == "ingest_secret":
            ingest.authenticate(agent_id, new_secret)
            with pytest.raises(HTTPException) as error:
                ingest.authenticate(agent_id, initial["ingest_secret"])
            assert error.value.status_code == 401
        else:
            service.authenticate(agent_id, new_secret)
            with pytest.raises(DomainError):
                service.authenticate(agent_id, initial["control_secret"])
        with pytest.raises(DomainError):
            service.rotate_secret(agent_id, "both")


def test_failed_first_activation_reuses_reserved_source_and_freezes_after_start(
    isolated_migration_database,
):
    _, database = isolated_migration_database
    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        created = service.create_agent("retry edge", "linux")
        agent_id = UUID(created["agent_id"])
        service.enroll(created["registration_code"], verifier=str(uuid4()), os_kind="linux")
        entry = service.create_input(agent_id, {
            "kind": "file", "selector": "/tmp/synthetic.log",
        })
        input_id = entry.id
        command = session.scalar(select(ManagedCommand).where(
            ManagedCommand.input_id == input_id))
        command.state = "applied"
        entry.state = "prepared"
        entry.sample_ready = True
        session.commit()
        normalizers = [Normalizer(name=f"retry-rule-{uuid4()}", version=1,
                                  rule={"format_version": 1, "variants": []})
                       for _ in range(2)]
        session.add_all(normalizers)
        session.commit()
        original = service.activate(input_id, "first name", normalizers[0].id)
        source_id = original.id
        topic = session.scalar(select(ManagedTopic).where(ManagedTopic.source_id == source_id))
        topic.state = "ready"
        entry.state = "prepared"
        session.commit()
        retried = service.activate(input_id, "revised name", normalizers[1].id)
        assert retried.id == source_id
        assert retried.name == "revised name"
        assert retried.normalizer_id == normalizers[1].id
        assert len(list(session.scalars(select(ManagedTopic).where(
            ManagedTopic.source_id == source_id)))) == 1
        entry.state = "active"
        entry.first_started_at = datetime.now(UTC)
        session.commit()
        desired = entry.desired_revision
        with pytest.raises(DomainError) as error:
            service.update_input(input_id, {"kind": "file", "selector": "/tmp/changed.log"})
        assert error.value.code == "input_immutable"
        assert session.get(ManagedInput, input_id).desired_revision == desired


def test_work_ingest_accepts_bound_source_before_drain(
    isolated_migration_database,
):
    _, database = isolated_migration_database
    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        created = service.create_agent("transition edge", "linux")
        agent_id = UUID(created["agent_id"])
        service.enroll(created["registration_code"], verifier=str(uuid4()), os_kind="linux")
        entry = service.create_input(agent_id, {
            "kind": "file", "selector": "/tmp/synthetic.log",
        })
        entry.state = "prepared"
        entry.sample_ready = True
        normalizer = Normalizer(name=f"transition-rule-{uuid4()}",
                                rule={"format_version": 1, "variants": []})
        session.add(normalizer)
        session.commit()
        source = service.activate(entry.id, "transition source", normalizer.id)
        topic = session.scalar(select(ManagedTopic).where(ManagedTopic.source_id == source.id))
        topic.state = "ready"
        source.is_enabled = True
        session.commit()
        batch = IngestBatch(protocol_version="agent_ingest_v1", batch_id=uuid4(),
                            agent_id=agent_id, input_id=entry.id,
                            source_id=source.id, kind="work", records=[IngestRecord(
                                delivery_id=uuid4(), timestamp="2026-12-03T00:00:00Z",
                                log="ok transition")])
        ingest = AgentIngestService(database, NoPublish())
        for state in ("activating", "active", "stopping", "resuming"):
            entry.state = state
            session.commit()
            assert ingest._target(batch) == topic.name
        for state in ("provisioning", "draining", "paused", "prepared", "removing"):
            entry.state = state
            session.commit()
            with pytest.raises(HTTPException) as error:
                ingest._target(batch)
            assert error.value.status_code == 403
        entry.state = "activating"
        source.is_enabled = False
        session.commit()
        with pytest.raises(HTTPException) as error:
            ingest._target(batch)
        assert error.value.status_code == 403
        ingest.workers.shutdown(wait=True)


def test_endpoint_change_tracks_desired_and_applied_after_report(
    isolated_migration_database,
):
    _, database = isolated_migration_database
    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        created = service.create_agent("endpoint edge", "linux")
        agent_id = UUID(created["agent_id"])
        enrolled = service.enroll(created["registration_code"], verifier=str(uuid4()), os_kind="linux")
        for invalid in ("http://localhost", "https://localhost/path",
                        "https://user@localhost", "https://localhost:bad"):
            with pytest.raises(DomainError) as error:
                service.update_endpoint(agent_id, invalid, None)
            assert error.value.status_code == 422
        agent = service.update_endpoint(agent_id, "https://localhost", None)
        assert agent.desired_settings == {"server": "https://localhost", "ca_sha256": None}
        assert agent.applied_settings == {}
        command = service.poll(service.authenticate(agent_id, enrolled["control_secret"]), 0)["command"]
        assert command["type"] == "update_endpoint"
        with pytest.raises(DomainError):
            service.update_endpoint(agent_id, "https://another.example", None)
        service.report(service.authenticate(agent_id, enrolled["control_secret"]), {
            "report_seq": 1, "command_id": command["command_id"],
            "status": "applied", "revision": 1, "outcome": {},
        })
        assert agent.applied_settings == agent.desired_settings
