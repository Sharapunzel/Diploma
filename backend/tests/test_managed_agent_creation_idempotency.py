"""A lost creation response cannot strand registration or create a second agent."""

from concurrent.futures import ThreadPoolExecutor, TimeoutError
from threading import Event
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from cryptography.fernet import Fernet
from sqlalchemy import func, select

from app.core.errors import DomainError
from app.models import ManagedAgent
from app.repositories.sqlalchemy.managed_agents import SqlAlchemyManagedAgentRepository
from app.services.implementations import managed_agents
from app.services.implementations.managed_agents import ManagedAgentService


def test_creation_retry_waits_for_first_commit_and_recovers_code(
    isolated_migration_database, tmp_path, monkeypatch
):
    _, database = isolated_migration_database
    key_file = tmp_path / "agent_credentials_key"
    key_file.write_bytes(Fernet.generate_key())
    monkeypatch.setattr(managed_agents.app_settings, "agent_credentials_key_file", key_file)
    key, actor = uuid4(), uuid4()
    first_before_commit, retry_at_lock, allow_first_commit = Event(), Event(), Event()

    class DelayedFirstWrite(SqlAlchemyManagedAgentRepository):
        def commit(self):
            first_before_commit.set()
            if not allow_first_commit.wait(20):
                raise TimeoutError("first creation was not released")
            super().commit()

    class ObservedRetry(SqlAlchemyManagedAgentRepository):
        def creation_lock(self, operation_key):
            retry_at_lock.set()
            super().creation_lock(operation_key)

    def create(repository_type):
        with database.session_factory() as session:
            return ManagedAgentService(repository_type(session)).create_agent(
                "  test edge  ", "linux", idempotency_key=key, actor_id=actor
            )

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(create, DelayedFirstWrite)
        assert first_before_commit.wait(20)
        retry = pool.submit(create, ObservedRetry)
        try:
            assert retry_at_lock.wait(20)
            with pytest.raises(TimeoutError):
                retry.result(timeout=0.1)
            # The first row is still invisible. An empty list here cannot authorize
            # a new operation with a fresh key; the retry waits on the original key.
            with database.session_factory() as session:
                assert session.scalar(select(func.count()).select_from(ManagedAgent)) == 0
        finally:
            allow_first_commit.set()
        created = first.result(timeout=20)
        recovered = retry.result(timeout=20)

    assert recovered == created
    with database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(ManagedAgent)) == 1
        agent = session.get(ManagedAgent, UUID(created["agent_id"]))
        assert agent.name == "test edge"
        assert agent.registration_code_hash != created["registration_code"]
        assert created["registration_code"] not in agent.registration_code_ciphertext

    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        with pytest.raises(DomainError) as conflict:
            service.create_agent("other edge", "linux", idempotency_key=key, actor_id=actor)
        assert conflict.value.code == "idempotency_key_conflict"
        with pytest.raises(DomainError) as other_actor:
            service.create_agent("test edge", "linux", idempotency_key=key, actor_id=uuid4())
        assert other_actor.value.code == "idempotency_key_conflict"
        service.enroll(created["registration_code"], verifier=str(uuid4()))
        with pytest.raises(DomainError) as used:
            service.create_agent("test edge", "linux", idempotency_key=key, actor_id=actor)
        assert used.value.code == "registration_code_unavailable"
        assert session.get(ManagedAgent, UUID(created["agent_id"])).registration_code_ciphertext is None


def test_creation_http_requires_uuid_key_and_binds_replay_to_actor(
    isolated_migration_database, tmp_path, monkeypatch
):
    # Keep HTTP imports local so the DB concurrency test still collects on a
    # host with only the smaller backend dependency set installed.
    from fastapi import FastAPI
    from fastapi.responses import JSONResponse
    from fastapi.testclient import TestClient

    from app.api.v1.endpoints.managed_agents import router
    from app.dependencies import get_managed_agent_service, get_principal

    _, database = isolated_migration_database
    key_file = tmp_path / "agent_credentials_key"
    key_file.write_bytes(Fernet.generate_key())
    monkeypatch.setattr(managed_agents.app_settings, "agent_credentials_key_file", key_file)
    actor = {"id": uuid4()}
    key = uuid4()

    def get_service():
        with database.session_factory() as session:
            yield ManagedAgentService(SqlAlchemyManagedAgentRepository(session))

    app = FastAPI()
    app.include_router(router, prefix="/api/v1")
    app.dependency_overrides[get_managed_agent_service] = get_service
    app.dependency_overrides[get_principal] = lambda: (
        None, SimpleNamespace(id=actor["id"]), SimpleNamespace(permissions={"agents.write"})
    )

    @app.exception_handler(DomainError)
    async def domain_error(_, error):
        return JSONResponse({"code": error.code}, status_code=error.status_code)

    path = "/api/v1/managed-agents"
    body = {"name": "fixture edge", "os_kind": "linux"}
    with TestClient(app) as client:
        assert client.post(path, json=body).status_code == 422
        assert client.post(
            path, json=body, headers={"Idempotency-Key": "not-a-uuid"}
        ).status_code == 422
        headers = {"Idempotency-Key": str(key)}
        first = client.post(path, json=body, headers=headers)
        retry = client.post(path, json=body, headers=headers)
        assert first.status_code == retry.status_code == 201
        assert first.json() == retry.json()
        assert first.headers["Cache-Control"] == retry.headers["Cache-Control"] == "no-store"
        actor["id"] = uuid4()
        foreign = client.post(path, json=body, headers=headers)
        assert foreign.status_code == 409
        assert foreign.json()["code"] == "idempotency_key_conflict"

    with database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(ManagedAgent)) == 1
