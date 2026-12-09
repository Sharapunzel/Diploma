"""A current Tail sample is readable without reviving an obsolete draft."""

from types import SimpleNamespace
from uuid import uuid4

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from app.api.v1.endpoints.managed_agents import router
from app.core.errors import DomainError
from app.dependencies import get_managed_agent_service, get_principal
from app.services.implementations.managed_agents import ManagedAgentService


def _entry():
    return SimpleNamespace(
        id=uuid4(),
        agent_id=uuid4(),
        source_id=None,
        draft_id=uuid4(),
        sample_run_id=uuid4(),
        desired_revision=1,
        applied_revision=1,
        desired_settings={"kind": "glob", "selector": "/var/log/*.log"},
        applied_settings={"kind": "glob", "selector": "/var/log/*.log"},
        sample_ready=False,
        first_started_at=None,
        state="prepared",
        warning=None,
        drain_warning=None,
        uncertain_delivery_risk_accepted_at=None,
    )


def test_current_sample_distinguishes_missing_files_from_empty_matches():
    entry = _entry()
    command = SimpleNamespace(
        payload={"draft_id": str(entry.draft_id), "sample_run_id": str(entry.sample_run_id)},
        state="applied",
        outcome={"count": 0, "matches": [], "reason": "no_matching_files"},
    )
    repository = SimpleNamespace(sample_command=lambda *_: command)
    service = ManagedAgentService(repository)
    missing = service.sample_result(entry)
    assert missing["reason"] == "no_matching_files"
    assert missing["matches"] == []
    command.outcome = {"count": 0, "matches": ["/var/log/empty.log"],
                       "reason": "end_of_available_history"}
    empty = service.sample_result(entry)
    assert empty["count"] == 0
    assert empty["matches"] == ["/var/log/empty.log"]
    assert empty["reason"] != missing["reason"]


def test_confirmed_file_denial_is_projected_without_agent_details():
    entry = _entry()
    command = SimpleNamespace(
        kind="sample_source",
        payload={"draft_id": str(entry.draft_id), "sample_run_id": str(entry.sample_run_id)},
        state="failed",
        revision=1,
        created_at=None,
        updated_at=None,
        outcome={"count": 0, "matches": [], "reason": "source_access_denied",
                 "path": "/private/secret.log"},
    )
    repository = SimpleNamespace(sample_command=lambda *_: command)
    service = ManagedAgentService(repository)
    result = service.sample_result(entry)
    assert result["reason"] == "source_access_denied"
    assert result["matches"] == []
    assert service._safe_input_command(command)["reason"] == "source_access_denied"
    assert "/private/secret.log" not in str(result) + str(service._safe_input_command(command))
    entry.desired_settings = {"kind": "journald", "selector": "sshd.service"}
    assert service.sample_result(entry)["reason"] is None


def test_sample_batch_rejection_is_projected_without_server_details():
    entry = _entry()
    command = SimpleNamespace(
        payload={"draft_id": str(entry.draft_id), "sample_run_id": str(entry.sample_run_id)},
        state="failed",
        outcome={"count": 100, "reason": "sample_batch_rejected",
                 "server_response": "private validation detail"},
    )
    service = ManagedAgentService(
        SimpleNamespace(sample_command=lambda *_: command))
    result = service.sample_result(entry)
    assert result["state"] == "failed"
    assert result["count"] == 100
    assert result["reason"] == "sample_batch_rejected"
    assert "private validation detail" not in str(result)


def test_sample_result_is_scoped_to_current_draft_and_bounded():
    entry = _entry()
    command = SimpleNamespace(
        payload={"draft_id": str(entry.draft_id),
                 "sample_run_id": str(entry.sample_run_id)},
        state="applied", outcome={"count": 1,
                                  "matches": [f"/var/log/{index}.log" for index in range(70)]
                                  + ["relative/secret", "\nunsafe"],
                                  "reason": "record_limit"},
    )
    original = (entry.id, entry.draft_id, entry.sample_run_id)
    repository = SimpleNamespace(sample_command=lambda input_id, draft_id, run_id:
                                 command if (input_id, draft_id, run_id) == original else None)
    service = ManagedAgentService(repository)
    result = service.sample_result(entry)
    assert len(result["matches"]) == 64
    assert result["matches_truncated"]
    entry.draft_id = uuid4()
    assert service.sample_result(entry) is None
    entry.sample_run_id = None
    assert service.sample_result(entry) is None


def test_sample_result_keeps_command_state_and_ignores_non_file_matches():
    entry = _entry()
    entry.desired_settings = {"kind": "journald", "selector": "sshd.service"}
    command = SimpleNamespace(
        payload={"draft_id": str(entry.draft_id), "sample_run_id": str(entry.sample_run_id)},
        state="pending", outcome=None,
    )
    service = ManagedAgentService(SimpleNamespace(sample_command=lambda *_: command))
    assert service.sample_result(entry)["state"] == "pending"
    command.state = "failed"
    command.outcome = {"reason": "no_matching_files", "matches": ["/not/a/file"], "count": 0}
    result = service.sample_result(entry)
    assert result["state"] == "failed"
    assert result["reason"] != "no_matching_files"
    assert result["matches"] == []


def test_endpoint_projection_has_no_secret_and_keeps_applied_on_failure():
    agent = SimpleNamespace(
        id=uuid4(), desired_settings={"server": "https://next.example", "ca_sha256": "a" * 64,
                                      "ca_pem": "SECRET"},
        applied_settings={"server": "https://old.example", "ca_sha256": None,
                                  "control_secret": "SECRET"},
    )
    command = SimpleNamespace(state="failed", revision=2, created_at=None, updated_at=None,
                              payload={"ca_pem": "SECRET"}, outcome={"error": "SECRET"})
    service = ManagedAgentService(SimpleNamespace(endpoint_command=lambda *_: command))
    result = service.endpoint_status(agent)
    assert result["desired"]["trust"] == "custom_ca"
    assert result["applied"] == {"server": "https://old.example", "trust": "system", "ca_sha256": None}
    assert result["command"]["state"] == "failed"
    assert result["command"]["reason"] == "endpoint_update_failed"
    assert "SECRET" not in str(result)
    command.outcome = {"reason": "ConnectError"}
    assert service.endpoint_status(agent)["command"]["reason"] == "endpoint_unreachable"
    command.outcome = {"reason": "SECRET: unauthorized private endpoint"}
    assert service.endpoint_status(agent)["command"]["reason"] == "endpoint_update_failed"
    command.state = "waiting"
    assert service.endpoint_status(agent)["command"]["reason"] == "endpoint_waiting"
    command.state = "applied"
    command.outcome = {"reason": "ConnectError"}
    assert service.endpoint_status(agent)["command"]["reason"] is None
    agent.desired_settings = {}
    assert service.endpoint_status(agent)["desired"] is None
    agent.desired_settings = {"server": "https://user:SECRET@next.example", "ca_sha256": None}
    assert service.endpoint_status(agent)["desired"] is None


def test_sample_read_keeps_agents_read_permission():
    entry = _entry()

    class Service:
        def input_samples(self, _input_id):
            return entry, []

        def input_command_status(self, _input_id):
            return None

        def sample_result(self, _entry):
            return {"draft_id": str(entry.draft_id),
                    "sample_run_id": str(entry.sample_run_id),
                    "state": "applied", "reason": "no_matching_files",
                    "count": 0, "matches": [], "matches_truncated": False}

    app = FastAPI()
    app.include_router(router)
    @app.exception_handler(DomainError)
    async def domain_error(_request, exc):
        return JSONResponse({"code": exc.code}, status_code=exc.status_code)
    rights = set()
    app.dependency_overrides[get_principal] = lambda: (
        None, None, SimpleNamespace(permissions=rights))
    app.dependency_overrides[get_managed_agent_service] = Service
    with TestClient(app) as client:
        path = f"/managed-agents/inputs/{entry.id}"
        assert client.get(path).status_code == 403
        rights.add("agents.read")
        response = client.get(path)
        assert response.status_code == 200
        assert response.json()["sample_result"]["reason"] == "no_matching_files"


def test_agent_endpoint_projection_requires_read_permission_and_excludes_secrets():
    agent = SimpleNamespace(
        id=uuid4(), name="test", host_name="host", os_kind="linux",
        control_secret_hash="SECRET", revoked_at=None, revoke_pending=False,
        desired_revision=2, applied_revision=1, terminal_revision=2,
        last_seen_at=None, observations={},
        desired_settings={"server": "https://next.example", "ca_sha256": "a" * 64,
                          "ca_pem": "SECRET"},
        applied_settings={"server": "https://old.example", "ca_sha256": None},
    )
    command = SimpleNamespace(state="failed", revision=2, created_at=None, updated_at=None,
                              payload={"ca_pem": "SECRET"}, outcome={"error": "SECRET"})
    repository = SimpleNamespace(agent=lambda *_args, **_kwargs: agent,
                                 inputs=lambda *_: [], input_commands=lambda *_: {},
                                 endpoint_command=lambda *_: command)
    service = ManagedAgentService(repository)
    app = FastAPI()
    app.include_router(router)
    @app.exception_handler(DomainError)
    async def domain_error(_request, exc):
        return JSONResponse({"code": exc.code}, status_code=exc.status_code)
    rights = set()
    app.dependency_overrides[get_principal] = lambda: (
        None, None, SimpleNamespace(permissions=rights))
    app.dependency_overrides[get_managed_agent_service] = lambda: service
    with TestClient(app) as client:
        path = f"/managed-agents/{agent.id}"
        assert client.get(path).status_code == 403
        rights.add("agents.read")
        response = client.get(path)
        assert response.status_code == 200
        assert response.json()["endpoint"]["applied"]["server"] == "https://old.example"
        assert response.json()["endpoint"]["command"]["reason"] == "endpoint_update_failed"
        assert "SECRET" not in response.text
