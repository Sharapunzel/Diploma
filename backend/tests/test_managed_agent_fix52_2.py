"""Stop fences and source editing for managed HTTPS agents."""

import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from threading import Event
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException
from sqlalchemy import select

from app.agent_ingest_app import AgentIngestService, IngestBatch, IngestRecord
from app.core.errors import DomainError
from app.managed_drain import ManagedDrainSupervisor
from app.models import (
    AgentDelivery,
    KafkaConnection,
    ManagedAgent,
    ManagedCommand,
    ManagedIngestUncertain,
    ManagedInput,
    ManagedTopic,
    Normalizer,
    ProcessedKafkaRecord,
    Source,
)
from app.repositories.sqlalchemy.managed_agents import SqlAlchemyManagedAgentRepository
from app.services.implementations.managed_agents import ManagedAgentService


def _source(database, *, name="synthetic source",
            topic_identity="synthetic-topic-identity"):
    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        created = service.create_agent("synthetic edge", "linux")
        agent_id = UUID(created["agent_id"])
        secret = service.enroll(created["registration_code"], verifier=str(uuid4()))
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
        source = service.activate(entry.id, name, normalizer.id, "")
        topic = session.scalar(select(ManagedTopic).where(ManagedTopic.source_id == source.id))
        topic.state = "ready"
        source.kafka_topic_identity = topic_identity
        source.is_enabled = True
        entry.state = "active"
        entry.first_started_at = datetime.now(UTC)
        connection = session.get(KafkaConnection, source.connection_id)
        connection.cluster_identity = "synthetic-cluster"
        session.commit()
        return agent_id, secret, entry.id, source.id, normalizer.id


def _batch(agent_id, input_id, source_id, *, delivery_id=None, log="synthetic event"):
    return IngestBatch(protocol_version="agent_ingest_v1", batch_id=uuid4(),
                       agent_id=agent_id, input_id=input_id, source_id=source_id,
                       kind="work", records=[IngestRecord(
                           delivery_id=delivery_id or uuid4(),
                           timestamp="2026-12-04T00:00:00Z", log=log)])


def test_unknown_kafka_outcome_blocks_new_drain_work_but_exact_retry_resolves(
    isolated_migration_database,
):
    _, database = isolated_migration_database
    agent_id, _, input_id, source_id, _ = _source(database)
    batch = _batch(agent_id, input_id, source_id)

    class Producer:
        outcomes = iter((False, True))

        def publish(self, *_args):
            return next(self.outcomes)

    ingest = AgentIngestService(database, Producer())
    with pytest.raises(HTTPException) as error:
        ingest.publish(batch)
    assert error.value.status_code == 503
    with database.session_factory() as session:
        assert session.get(ManagedIngestUncertain, (
            input_id, batch.records[0].delivery_id)) is not None
    with pytest.raises(HTTPException) as error:
        ingest.publish(_batch(agent_id, input_id, source_id,
                              delivery_id=batch.records[0].delivery_id, log="changed"))
    assert error.value.status_code == 409
    with database.session_factory() as session:
        session.get(ManagedInput, input_id).state = "draining"
        session.commit()
    with pytest.raises(HTTPException) as error:
        ingest.publish(_batch(agent_id, input_id, source_id))
    assert error.value.status_code == 403
    with pytest.raises(HTTPException) as error:
        ingest.publish(_batch(agent_id, input_id, source_id,
                              delivery_id=batch.records[0].delivery_id, log="changed"))
    assert error.value.status_code == 403
    assert ingest.publish(batch)["confirmed_records"] == 1
    with database.session_factory() as session:
        assert session.get(ManagedIngestUncertain, (
            input_id, batch.records[0].delivery_id)) is None
    ingest.workers.shutdown(wait=True)


def test_stop_all_tracks_active_and_activating_inputs_until_agent_reports(
    isolated_migration_database,
):
    _, database = isolated_migration_database
    agent_id, secret, first_id, first_source_id, _ = _source(database)
    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        second = service.create_input(agent_id, {
            "kind": "file", "selector": "/tmp/second.log"})
        prepare = session.scalar(select(ManagedCommand).where(
            ManagedCommand.input_id == second.id))
        prepare.state = "applied"
        second.state = "prepared"
        second.sample_ready = True
        rule = Normalizer(name=f"synthetic-{uuid4()}",
                          rule={"format_version": 1, "variants": []})
        session.add(rule)
        session.commit()
        source = service.activate(second.id, "second", rule.id)
        topic = session.scalar(select(ManagedTopic).where(ManagedTopic.source_id == source.id))
        topic.state = "ready"
        session.commit()
        service.poll(service.authenticate(agent_id, secret["control_secret"]), 0)
        assert second.state == "activating"
        activating = session.scalar(select(ManagedCommand).where(
            ManagedCommand.input_id == second.id,
            ManagedCommand.kind == "activate_source"))
        result = service.stop_agent(agent_id)
        assert set(result["source_ids"]) == {first_source_id, source.id}
        assert result["status"] == "stopping"
        assert service.stop_agent(agent_id)["status"] == "stopping"
        assert service.revoke_agent(agent_id)["status"] == "stopping"
        stop_all = session.scalar(select(ManagedCommand).where(
            ManagedCommand.agent_id == agent_id,
            ManagedCommand.kind == "stop_all_sources"))
        assert stop_all.revision == activating.revision + 1
        assert stop_all.payload["revoke_after_stop"] is True
        assert session.get(ManagedAgent, agent_id).revoked_at is None
        service.report(service.authenticate(agent_id, secret["control_secret"]), {
            "report_seq": 1, "command_id": str(activating.id),
            "status": "applied", "revision": activating.revision, "outcome": {},
        })
        assert second.state == "stopping"
        service.report(service.authenticate(agent_id, secret["control_secret"]), {
            "report_seq": 2, "command_id": str(stop_all.id),
            "status": "applied", "revision": stop_all.revision, "outcome": {},
        })
        session.refresh(second)
        assert session.get(ManagedInput, first_id).state == "draining"
        assert second.state == "draining"
        assert service.stop_agent(agent_id)["status"] == "draining"
        assert session.get(ManagedAgent, agent_id).revoked_at is None
        assert session.get(ManagedAgent, agent_id).revoke_pending


def test_source_description_and_normalizer_change_only_after_pause(
    isolated_migration_database,
):
    _, database = isolated_migration_database
    _, _, input_id, source_id, original_id = _source(database)
    _, _, _, _, occupied_id = _source(database, name="occupied source",
                                      topic_identity="occupied-topic-identity")
    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        entry, source = service.source_details(input_id)
        assert source.description == ""
        settings = dict(entry.desired_settings)
        topic = source.topic_name
        service.update_source(input_id, {"description": "updated", "name": "renamed"})
        assert source.description == "updated"
        assert source.name == "renamed"
        assert service.source_details(input_id)[1].description == "updated"
        assert entry.desired_settings == settings
        assert source.topic_name == topic
        with pytest.raises(DomainError):
            service.set_source_normalizer(input_id, None)
        entry.state = "paused"
        source.is_enabled = False
        session.commit()
        with pytest.raises(DomainError):
            service.set_source_normalizer(input_id, occupied_id)
        entry.state = "paused_with_gap"
        entry.drain_warning = "retention_gap_confirmed"
        session.commit()
        entry, source = service.set_source_normalizer(input_id, None)
        assert source.normalizer_id is None
        assert entry.drain_warning == "retention_gap_confirmed"
        with pytest.raises(DomainError):
            service.resume_input(input_id)
        replacement = Normalizer(name=f"replacement-{uuid4()}",
                                 rule={"format_version": 1, "variants": []})
        session.add(replacement)
        session.commit()
        service.set_source_normalizer(input_id, replacement.id)
        assert source.id == source_id and source.topic_name == topic
        assert source.normalizer_id == replacement.id
        assert session.get(Normalizer, original_id) is not None


def test_revoke_waits_for_uncertain_delivery_to_drain(
    isolated_migration_database, monkeypatch,
):
    _, database = isolated_migration_database
    agent_id, secret, input_id, source_id, normalizer_id = _source(database)
    batch = _batch(agent_id, input_id, source_id)

    class Producer:
        attempts = 0

        def publish(self, *_args):
            self.attempts += 1
            if self.attempts == 1:
                return False
            with database.session_factory() as session:
                source = session.get(Source, source_id)
                now = datetime.now(UTC)
                processed = ProcessedKafkaRecord(
                    connection_id=source.connection_id,
                    connection_identity=source.connection_id,
                    kafka_topic_identity=source.kafka_topic_identity,
                    source_id=source_id, normalizer_id=normalizer_id,
                    kafka_topic=source.topic_name, kafka_partition=0, kafka_offset=0,
                    result_status="complete", backend_received_at=now,
                    backend_processed_at=now)
                session.add(processed)
                session.flush()
                session.add(AgentDelivery(
                    agent_id=agent_id, source_id=source_id,
                    delivery_id=batch.records[0].delivery_id,
                    processed_record_id=processed.id, result_status="complete"))
                session.commit()
            return True

    class Consumer:
        def __init__(self, _options):
            pass

        def list_topics(self, *, topic, timeout):
            return SimpleNamespace(topics={topic: SimpleNamespace(
                error=None, partitions={0: object()})})

        def get_watermark_offsets(self, _partition, *, timeout):
            return 0, 1

        def close(self):
            pass

    monkeypatch.setattr("confluent_kafka.Consumer", Consumer)

    class Metadata:
        def metadata_for_topic(self, *_args):
            return SimpleNamespace(
                topics=(SimpleNamespace(identity="synthetic-topic-identity"),),
                cluster_identity="synthetic-cluster")

    ingest = AgentIngestService(database, Producer())
    drain = ManagedDrainSupervisor(
        database, Metadata(), SimpleNamespace(client_options=lambda _bootstrap: {}))
    with pytest.raises(HTTPException) as error:
        ingest.publish(batch)
    assert error.value.status_code == 503
    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        assert service.revoke_agent(agent_id)["status"] == "stopping"
        command = session.scalar(select(ManagedCommand).where(
            ManagedCommand.agent_id == agent_id,
            ManagedCommand.kind == "stop_all_sources"))
        service.report(service.authenticate(agent_id, secret["control_secret"]), {
            "report_seq": 1, "command_id": str(command.id),
            "status": "applied", "revision": command.revision, "outcome": {},
        })
        assert session.get(ManagedAgent, agent_id).revoked_at is None
        assert session.get(ManagedInput, input_id).state == "draining"
        assert session.get(ManagedAgent, agent_id).revoke_pending
    assert not drain.reconcile_one()
    with database.session_factory() as session:
        assert session.get(ManagedAgent, agent_id).revoked_at is None
    ingest.authenticate(agent_id, secret["ingest_secret"])
    assert ingest.publish(batch)["confirmed_records"] == 1
    assert drain.reconcile_one()
    with database.session_factory() as session:
        assert session.get(ManagedInput, input_id).state == "paused"
        assert session.get(ManagedAgent, agent_id).revoked_at is not None
        assert not session.get(ManagedAgent, agent_id).revoke_pending
    ingest.workers.shutdown(wait=True)


def test_revoke_waits_for_queued_stop_all_after_individual_drain(
    isolated_migration_database, monkeypatch,
):
    _, database = isolated_migration_database
    agent_id, secret, input_id, _, _ = _source(database)

    class Consumer:
        def __init__(self, _options):
            pass

        def list_topics(self, *, topic, timeout):
            return SimpleNamespace(topics={topic: SimpleNamespace(
                error=None, partitions={0: object()})})

        def get_watermark_offsets(self, _partition, *, timeout):
            return 0, 0

        def close(self):
            pass

    monkeypatch.setattr("confluent_kafka.Consumer", Consumer)

    class Metadata:
        def metadata_for_topic(self, *_args):
            return SimpleNamespace(
                topics=(SimpleNamespace(identity="synthetic-topic-identity"),),
                cluster_identity="synthetic-cluster")

    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        service.stop_input(input_id)
        stop_source = session.scalar(select(ManagedCommand).where(
            ManagedCommand.agent_id == agent_id,
            ManagedCommand.kind == "stop_source"))
        assert service.revoke_agent(agent_id)["status"] == "stopping"
        stop_all = session.scalar(select(ManagedCommand).where(
            ManagedCommand.agent_id == agent_id,
            ManagedCommand.kind == "stop_all_sources"))
        service.report(service.authenticate(agent_id, secret["control_secret"]), {
            "report_seq": 1, "command_id": str(stop_source.id),
            "status": "applied", "revision": stop_source.revision, "outcome": {},
        })
        assert session.get(ManagedInput, input_id).state == "draining"
    drain = ManagedDrainSupervisor(
        database, Metadata(), SimpleNamespace(client_options=lambda _bootstrap: {}))
    assert drain.reconcile_one()
    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        assert session.get(ManagedInput, input_id).state == "paused"
        assert session.get(ManagedAgent, agent_id).revoked_at is None
        service.report(service.authenticate(agent_id, secret["control_secret"]), {
            "report_seq": 2, "command_id": str(stop_all.id),
            "status": "applied", "revision": stop_all.revision, "outcome": {},
        })
        assert session.get(ManagedAgent, agent_id).revoked_at is not None


def test_delayed_publish_report_and_drain_have_one_durable_boundary(
    isolated_migration_database, monkeypatch,
):
    _, database = isolated_migration_database
    agent_id, secret, input_id, source_id, normalizer_id = _source(database)
    batch = _batch(agent_id, input_id, source_id)
    entered, release = Event(), Event()

    class DelayedProducer:
        def publish(self, *_args):
            entered.set()
            assert release.wait(5)
            with database.session_factory() as session:
                source = session.get(Source, source_id)
                now = datetime.now(UTC)
                processed = ProcessedKafkaRecord(
                    connection_id=source.connection_id,
                    connection_identity=source.connection_id,
                    kafka_topic_identity=source.kafka_topic_identity,
                    source_id=source_id, normalizer_id=normalizer_id,
                    kafka_topic=source.topic_name, kafka_partition=0, kafka_offset=0,
                    result_status="complete", backend_received_at=now,
                    backend_processed_at=now)
                session.add(processed)
                session.flush()
                session.add(AgentDelivery(
                    agent_id=agent_id, source_id=source_id,
                    delivery_id=batch.records[0].delivery_id,
                    processed_record_id=processed.id, result_status="complete"))
                session.commit()
            return True

    class Consumer:
        def __init__(self, _options):
            pass

        def list_topics(self, *, topic, timeout):
            return SimpleNamespace(topics={topic: SimpleNamespace(
                error=None, partitions={0: object()})})

        def get_watermark_offsets(self, _partition, *, timeout):
            return 0, 1

        def close(self):
            pass

    monkeypatch.setattr("confluent_kafka.Consumer", Consumer)

    class Metadata:
        def metadata_for_topic(self, *_args):
            return SimpleNamespace(
                topics=(SimpleNamespace(identity="synthetic-topic-identity"),),
                cluster_identity="synthetic-cluster")

    drain = ManagedDrainSupervisor(
        database, Metadata(), SimpleNamespace(client_options=lambda _bootstrap: {}))
    ingest = AgentIngestService(database, DelayedProducer())
    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        assert service.stop_agent(agent_id)["status"] == "stopping"
        command = session.scalar(select(ManagedCommand).where(
            ManagedCommand.agent_id == agent_id,
            ManagedCommand.kind == "stop_all_sources"))
        command_id, revision = command.id, command.revision

    def report():
        with database.session_factory() as session:
            service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
            service.report(service.authenticate(agent_id, secret["control_secret"]), {
                "report_seq": 1, "command_id": str(command_id),
                "status": "applied", "revision": revision, "outcome": {},
            })

    def drain_until_paused():
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if drain.reconcile_one():
                return True
            time.sleep(0.02)
        return False

    with ThreadPoolExecutor(max_workers=3) as workers:
        published = workers.submit(ingest.publish, batch)
        assert entered.wait(3)
        reported = workers.submit(report)
        drained = workers.submit(drain_until_paused)
        time.sleep(0.1)
        assert not reported.done() and not drained.done()
        with database.session_factory() as session:
            assert session.get(ManagedInput, input_id).state == "stopping"
            assert session.get(ManagedIngestUncertain, (
                input_id, batch.records[0].delivery_id)) is not None
        release.set()
        assert published.result(timeout=5)["confirmed_records"] == 1
        reported.result(timeout=5)
        assert drained.result(timeout=5)
    with database.session_factory() as session:
        assert session.get(ManagedInput, input_id).state == "paused"
        assert session.get(AgentDelivery, (
            agent_id, source_id, batch.records[0].delivery_id)) is not None
        assert session.get(ManagedTopic, session.scalar(select(ManagedTopic.id).where(
            ManagedTopic.source_id == source_id))).state == "ready"
    ingest.workers.shutdown(wait=True)
