"""Immediate revocation, historical removal, and paired access rotation."""

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from threading import Event
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from cryptography.fernet import Fernet
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from sqlalchemy import select
from test_managed_agent_fix52 import _migration
from test_managed_agent_fix52_2 import _batch, _source

from app.agent_ingest_app import AgentIngestService
from app.api.v1.endpoints.administration import list_normalizers
from app.api.v1.endpoints.managed_agents import get_agent, get_input, router
from app.core.errors import DomainError
from app.dependencies import get_managed_agent_service, get_principal
from app.models import (
    ManagedAgent,
    ManagedCommand,
    ManagedIngestUncertain,
    ManagedInput,
    ManagedTopic,
    ProcessedKafkaRecord,
    Source,
)
from app.repositories.sqlalchemy.managed_agents import SqlAlchemyManagedAgentRepository
from app.repositories.sqlalchemy.managed_drain import SqlAlchemyManagedDrainStore
from app.repositories.sqlalchemy.telemetry import SqlAlchemyTelemetryRepository
from app.services.implementations import managed_agents
from app.services.implementations.managed_agents import ManagedAgentService
from app.services.implementations.managed_drain import ManagedDrainService


def _service(session):
    return ManagedAgentService(SqlAlchemyManagedAgentRepository(session))


def test_revoke_closes_both_new_paths_without_claiming_host_pause(isolated_migration_database):
    _, database = isolated_migration_database
    agent_id, secrets, input_id, source_id, _ = _source(database)
    batch = _batch(agent_id, input_id, source_id)

    class UnknownProducer:
        def publish(self, *_args):
            return False

    ingest = AgentIngestService(database, UnknownProducer())
    with pytest.raises(HTTPException) as unknown:
        ingest.publish(batch)
    assert unknown.value.status_code == 503
    with database.session_factory() as session:
        service = _service(session)
        before = service.revoke_agent(agent_id)
        assert before == {"source_ids": [source_id], "status": "revoked"}
        assert service.revoke_agent(agent_id) == before
        agent = session.get(ManagedAgent, agent_id)
        assert agent.revoked_at is not None
        assert not agent.revoke_pending
        assert session.get(ManagedInput, input_id).state == "active"
        assert session.get(Source, source_id).is_enabled
        assert (
            session.get(ManagedIngestUncertain, (input_id, batch.records[0].delivery_id))
            is not None
        )
        with pytest.raises(DomainError):
            service.authenticate(agent_id, secrets["control_secret"])
        with pytest.raises(DomainError):
            service.poll(agent, 0)
        with pytest.raises(DomainError):
            service.report(agent, {"report_seq": 1, "status": "observation"})
    with pytest.raises(HTTPException) as denied:
        ingest.authenticate(agent_id, secrets["ingest_secret"])
    assert denied.value.status_code == 401
    with pytest.raises(HTTPException) as denied:
        ingest.publish(batch)
    assert denied.value.status_code == 401
    ingest.workers.shutdown(wait=True)


def test_started_batch_may_finish_but_later_batch_is_denied(isolated_migration_database):
    _, database = isolated_migration_database
    agent_id, _, input_id, source_id, _ = _source(database)
    entered, release = Event(), Event()

    class HeldProducer:
        def publish(self, *_args):
            entered.set()
            assert release.wait(5)
            return True

    ingest = AgentIngestService(database, HeldProducer())
    with ThreadPoolExecutor(max_workers=2) as workers:
        admitted = workers.submit(ingest.publish, _batch(agent_id, input_id, source_id))
        assert entered.wait(5)
        with database.session_factory() as session:
            assert _service(session).revoke_agent(agent_id)["status"] == "revoked"
        release.set()
        assert admitted.result(timeout=5)["confirmed_records"] == 1
    with pytest.raises(HTTPException) as denied:
        ingest.publish(_batch(agent_id, input_id, source_id))
    assert denied.value.status_code == 401
    ingest.workers.shutdown(wait=True)


def test_delete_is_idempotent_and_keeps_source_history(isolated_migration_database):
    _, database = isolated_migration_database
    agent_id, secrets, input_id, source_id, _ = _source(database)
    with database.session_factory() as session:
        service = _service(session)
        links = service.source_links([source_id])
        assert len(links) == 1 and links[0][0].id == input_id
        with pytest.raises(DomainError) as too_many:
            service.source_links([uuid4() for _ in range(21)])
        assert too_many.value.code == "source_link_limit_exceeded"
        with pytest.raises(DomainError) as premature:
            service.delete_agent(agent_id)
        assert premature.value.code == "agent_not_revoked"
        service.revoke_agent(agent_id)
        assert service.delete_agent(agent_id)["status"] == "deleted"
        assert service.delete_agent(agent_id)["status"] == "deleted"
        assert all(agent.id != agent_id for agent in service.list_agents())
        assert service.agent_inputs(agent_id)[0].deleted_at is not None
        assert service.source_links([source_id])[0][1].deleted_at is not None
        assert session.get(ManagedInput, input_id).source_id == source_id
        assert session.get(Source, source_id) is not None
        assert (
            SqlAlchemyTelemetryRepository(session).agent_summary(
                session.get(ManagedAgent, agent_id).deleted_at
            )[0]
            == 0
        )
        with pytest.raises(DomainError):
            service.enroll("old registration", verifier=str(uuid4()))
        with pytest.raises(DomainError):
            service.authenticate(agent_id, secrets["control_secret"])


def test_input_command_status_tracks_latest_without_exposing_agent_outcome(
    isolated_migration_database,
):
    _, database = isolated_migration_database
    agent_id, _, input_id, _, _ = _source(database)
    with database.session_factory() as session:
        service = _service(session)
        latest = max(
            (
                command.revision
                for command in session.scalars(
                    select(ManagedCommand).where(ManagedCommand.agent_id == agent_id)
                )
            ),
            default=0,
        )
        failed = ManagedCommand(
            id=uuid4(), agent_id=agent_id, input_id=input_id,
            revision=latest + 1, kind="stop_source", state="failed",
            payload={"secret": "PRIVATE_PAYLOAD"},
            outcome={"reason": "PRIVATE_OUTCOME"},
            updated_at=datetime.now(UTC),
        )
        session.add(failed)
        session.commit()
        agent_view = get_agent(agent_id, service=service)
        input_view = get_input(input_id, service=service)
        for view in (agent_view["inputs"][0], input_view):
            assert view["command"]["kind"] == "stop_source"
            assert view["command"]["state"] == "failed"
            assert view["command"]["reason"] == "stop_source_failed"
            assert "PRIVATE" not in json.dumps(view, default=str)

        session.add(ManagedCommand(
            id=uuid4(), agent_id=agent_id, input_id=input_id,
            revision=latest + 2, kind="remove_source", state="waiting",
            payload={}, outcome={"reason": "PRIVATE_WAITING"},
            updated_at=datetime.now(UTC),
        ))
        session.commit()
        assert get_agent(agent_id, service=service)["inputs"][0]["command"]["state"] == "waiting"
        assert get_input(input_id, service=service)["command"]["kind"] == "remove_source"


def test_revoked_active_input_can_be_removed_after_agent_deletion(
    isolated_migration_database, monkeypatch,
):
    _, database = isolated_migration_database
    agent_id, _, input_id, source_id, normalizer_id = _source(database)
    high = [1]

    class Metadata:
        def metadata_for_topic(self, *_args):
            return SimpleNamespace(
                cluster_identity="synthetic-cluster",
                topics=[SimpleNamespace(identity="synthetic-topic-identity")],
            )

    class Consumer:
        def __init__(self, _options):
            pass

        def list_topics(self, topic, timeout):
            return SimpleNamespace(topics={topic: SimpleNamespace(
                error=None, partitions={0: object()})})

        def get_watermark_offsets(self, _partition, timeout):
            return 0, high[0]

        def close(self):
            pass

    monkeypatch.setattr("confluent_kafka.Consumer", Consumer)
    monkeypatch.setattr("confluent_kafka.TopicPartition", lambda topic, partition: (topic, partition))
    with database.session_factory() as session:
        service = _service(session)
        service.revoke_agent(agent_id)
        service.delete_agent(agent_id)
        app = FastAPI()
        app.include_router(router)

        @app.exception_handler(DomainError)
        async def domain_error(_request, exc):
            return JSONResponse({"code": exc.code}, status_code=exc.status_code)

        rights = {"sources.read"}
        app.dependency_overrides[get_principal] = lambda: (
            None, None, SimpleNamespace(permissions=rights))
        app.dependency_overrides[get_managed_agent_service] = lambda: service
        with TestClient(app) as client:
            url = f"/managed-agents/inputs/{input_id}/remove"
            assert client.post(url).status_code == 403
            rights.add("sources.write")
            response = client.post(url)
            assert response.status_code == 202
            assert response.json()["state"] == "draining"
            assert response.json()["drain_warning"] == "revoked_host_unknown"
            assert client.post(url).json()["state"] == "draining"
        assert session.get(ManagedInput, input_id).state == "draining"
        assert session.get(Source, source_id).is_enabled
        assert not session.scalar(select(ManagedCommand).where(
            ManagedCommand.input_id == input_id,
            ManagedCommand.kind.in_(("stop_source", "remove_source")),
        ))
    drain = ManagedDrainService(
        SqlAlchemyManagedDrainStore(database), Metadata(),
        SimpleNamespace(client_options=lambda _bootstrap: {}), 5,
    )
    assert drain.reconcile_one()
    assert not drain.reconcile_one()
    high[0] = 2
    assert drain.reconcile_one()
    with database.session_factory() as session:
        assert session.get(ManagedInput, input_id).drain_boundary["partitions"] == {"0": 2}
        assert not session.get(Source, source_id).is_archived
    with database.session_factory() as session:
        now = datetime.now(UTC)
        for offset in range(2):
            session.add(ProcessedKafkaRecord(
                connection_id=session.get(Source, source_id).connection_id,
                connection_identity=session.get(Source, source_id).connection_id,
                kafka_topic_identity="synthetic-topic-identity",
                source_id=source_id,
                normalizer_id=normalizer_id,
                kafka_topic=session.get(Source, source_id).topic_name,
                kafka_partition=0,
                kafka_offset=offset,
                result_status="complete",
                backend_received_at=now,
                backend_processed_at=now,
            ))
        session.commit()
    assert drain.reconcile_one()
    with database.session_factory() as session:
        entry = session.get(ManagedInput, input_id)
        source = session.get(Source, source_id)
        assert entry.state == "removed"
        assert source.is_archived and not source.is_enabled
        assert source.normalizer_id is None
        assert session.scalar(select(ManagedTopic).where(
            ManagedTopic.source_id == source_id)).state == "removing"
        assert _service(session).source_links([source_id])[0][1].deleted_at is not None


def test_lifecycle_downgrade_preserves_deleted_agent_and_links(isolated_migration_database):
    url, database = isolated_migration_database
    agent_id, _, input_id, source_id, _ = _source(database)
    with database.session_factory() as session:
        service = _service(session)
        service.revoke_agent(agent_id)
        service.delete_agent(agent_id)
    failure = _migration(url, "downgrade", "0042_external_ca_pending", succeeds=False)
    assert "managed agent lifecycle state must be preserved" in failure
    with database.session_factory() as session:
        assert session.get(ManagedAgent, agent_id).deleted_at is not None
        assert session.get(ManagedInput, input_id).source_id == source_id


def test_paired_rotation_idempotent_and_recovers_partial_failure(
    isolated_migration_database,
    tmp_path,
    monkeypatch,
):
    _, database = isolated_migration_database
    key_file = tmp_path / "agent-key"
    key_file.write_bytes(Fernet.generate_key())
    monkeypatch.setattr(managed_agents.app_settings, "agent_credentials_key_file", key_file)
    with database.session_factory() as session:
        service = _service(session)
        created = service.create_agent("paired edge", "linux")
        agent_id = UUID(created["agent_id"])
        secrets = service.enroll(created["registration_code"], verifier=str(uuid4()))
        operation_id = uuid4()
        first = service.rotate_access(agent_id, operation_id)
        assert first["state"] == "pending" and first["ingest"] == "pending"
        assert first["control"] == "not_started"
        assert service.rotate_access(agent_id, operation_id) == first
        ingest_command = service.poll(service.authenticate(agent_id, secrets["control_secret"]), 0)[
            "command"
        ]
        assert ingest_command["credentials"]["ingest_secret"] != secrets["ingest_secret"]
        service.report(
            service.authenticate(agent_id, secrets["control_secret"]),
            {
                "report_seq": 1,
                "command_id": ingest_command["command_id"],
                "status": "applied",
                "revision": ingest_command["revision"],
                "outcome": {},
            },
        )
        control_command = service.poll(
            service.authenticate(agent_id, secrets["control_secret"]), 1
        )["command"]
        service.report(
            service.authenticate(agent_id, secrets["control_secret"]),
            {
                "report_seq": 2,
                "command_id": control_command["command_id"],
                "status": "failed",
                "revision": control_command["revision"],
                "outcome": {"reason": "private failure text"},
            },
        )
        partial = service.access_rotation_status(service.agent_inputs(agent_id)[0])
        assert partial["state"] == "partial"
        assert partial["ingest"] == "applied" and partial["control"] == "failed"
        assert "private failure text" not in str(partial)
        safe_response = json.dumps(get_agent(agent_id, service=service))
        assert "private failure text" not in safe_response
        assert secrets["ingest_secret"] not in safe_response
        assert secrets["control_secret"] not in safe_response
        assert service.rotate_access(agent_id, operation_id) == partial
        retry = service.rotate_access(agent_id, operation_id, retry=True)
        assert retry["ingest"] == "applied" and retry["control"] == "pending"
        next_command = service.poll(service.authenticate(agent_id, secrets["control_secret"]), 2)[
            "command"
        ]
        new_control = next_command["credentials"]["control_secret"]
        service.report(
            service.authenticate(agent_id, new_control),
            {
                "report_seq": 3,
                "command_id": next_command["command_id"],
                "status": "applied",
                "revision": next_command["revision"],
                "outcome": {},
            },
        )
        assert (
            service.access_rotation_status(service.agent_inputs(agent_id)[0])["state"] == "applied"
        )
        with pytest.raises(DomainError):
            service.authenticate(agent_id, secrets["control_secret"])
        service.authenticate(agent_id, new_control)
        commands = list(
            session.scalars(
                select(ManagedCommand).where(
                    ManagedCommand.agent_id == agent_id,
                    ManagedCommand.kind == "replace_credentials",
                )
            )
        )
        assert len(commands) == 3


def test_new_agent_operations_enforce_read_and_write_permissions():
    agent_id = uuid4()
    source_id = uuid4()
    operation_id = uuid4()

    class Service:
        def source_links(self, ids):
            assert ids == [source_id]
            return []

        def revoke_agent(self, value):
            assert value == agent_id
            return {"source_ids": [], "status": "revoked"}

        def delete_agent(self, value):
            assert value == agent_id
            return {"agent_id": str(value), "status": "deleted"}

        def rotate_access(self, value, requested, *, retry=False):
            assert (value, requested, retry) == (agent_id, operation_id, False)
            return {
                "operation_id": str(requested),
                "state": "pending",
                "ingest": "pending",
                "control": "not_started",
            }

    app = FastAPI()
    app.include_router(router)

    @app.exception_handler(DomainError)
    async def domain_error(_request, exc):
        return JSONResponse({"code": exc.code}, status_code=exc.status_code)

    rights = set()
    app.dependency_overrides[get_principal] = lambda: (
        None,
        None,
        SimpleNamespace(permissions=rights),
    )
    app.dependency_overrides[get_managed_agent_service] = Service
    with TestClient(app) as client:
        links = f"/managed-agents/source-links?source_id={source_id}"
        delete = f"/managed-agents/{agent_id}"
        revoke = f"{delete}/revoke"
        rotate = f"{delete}/rotate-access"
        assert client.post(f"{delete}/rotate/ingest_secret").status_code == 404
        assert client.get(links).status_code == 403
        rights.add("agents.read")
        assert client.get(links).status_code == 403
        rights.add("sources.read")
        assert client.get(links).json() == []
        assert client.delete(delete).status_code == 403
        assert client.post(revoke).status_code == 403
        assert client.post(rotate, json={"operation_id": str(operation_id)}).status_code == 403
        rights.add("agents.write")
        assert client.post(revoke).json()["status"] == "revoked"
        assert client.delete(delete).json()["status"] == "deleted"
        assert (
            client.post(rotate, json={"operation_id": str(operation_id)}).json()["state"]
            == "pending"
        )
        assert client.post(f"{delete}/rotate/control_secret").status_code == 404


def test_agent_reports_expose_only_typed_observations(isolated_migration_database):
    _, database = isolated_migration_database
    agent_id, secrets, _, source_id, _ = _source(database)
    with database.session_factory() as session:
        service = _service(session)
        service.report(service.authenticate(agent_id, secrets["control_secret"]), {
            "report_seq": 1, "status": "observation",
            "observations": {"service": "running",
                             "observed_at": "2026-12-07T00:00:00+00:00",
                             "uptime_seconds": 42,
                             "log": "SECRET REPORT STRING", "ca_pem": "SECRET PEM",
                             "secret": "SECRET TOKEN",
                             "sources": [{"source_id": str(source_id),
                                          "nested": {"secret": "SECRET NESTED"}}]},
        })
        app = FastAPI()
        app.include_router(router)
        app.dependency_overrides[get_principal] = lambda: (
            None, None, SimpleNamespace(permissions={"agents.read", "sources.read"}))
        app.dependency_overrides[get_managed_agent_service] = lambda: service
        with TestClient(app) as client:
            paths = ["/managed-agents", f"/managed-agents/{agent_id}",
                     f"/managed-agents/source-links?source_id={source_id}"]
            for path in paths:
                response = client.get(path)
                assert response.status_code == 200
                payload = response.json()
                encoded = json.dumps(payload)
                assert "SECRET" not in encoded
                agent = (payload[0]["agent"] if "source-links" in path
                         else payload[0] if isinstance(payload, list) else payload)
                assert agent["observations"] == {
                    "service": "running", "observed_at": "2026-12-07T00:00:00+00:00",
                    "uptime_seconds": 42}


def test_available_normalizer_filter_requires_source_read_permission():
    source_id = uuid4()

    class Service:
        def list(self, query, limit, offset, available_for_source):
            assert (query, limit, offset, available_for_source) == (None, 50, 0, source_id)
            return [], 0

    principal = (None, None, SimpleNamespace(permissions={"normalizers.read"}))
    with pytest.raises(DomainError) as denied:
        list_normalizers(limit=50, offset=0, q=None, available_for_source=source_id,
                         service=Service(), principal=principal)
    assert denied.value.status_code == 403
    principal[2].permissions.add("sources.read")
    result = list_normalizers(limit=50, offset=0, q=None, available_for_source=source_id,
                              service=Service(), principal=principal)
    assert result.total == 0
