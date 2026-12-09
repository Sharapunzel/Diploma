"""User operations for installed agents; no broker credentials leave the server."""

from __future__ import annotations

from datetime import datetime
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, model_validator

from ....dependencies import get_managed_agent_service, require_permission
from ....services.implementations.managed_agents import ManagedAgentService

router = APIRouter(prefix="/managed-agents", tags=["managed agents"])


class AgentCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(min_length=1, max_length=120)
    os_kind: str


class InputSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    kind: str
    selector: str
    read_from_head: bool = True
    refresh_interval: int | None = None
    rotate_wait: int | None = None
    interval_sec: int | None = None


class SourceActivation(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(min_length=1, max_length=120)
    description: str | None = Field(default=None, max_length=2000)
    normalizer_id: UUID


class ManagedSourcePatch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str | None = Field(default=None, min_length=1, max_length=120)
    description: str | None = Field(default=None, max_length=2000)

    @model_validator(mode="after")
    def nonempty(self):
        if not self.model_fields_set or ("name" in self.model_fields_set and self.name is None):
            raise ValueError("a source field is required")
        return self


class ManagedSourceNormalizer(BaseModel):
    model_config = ConfigDict(extra="forbid")
    normalizer_id: UUID | None


class AgentName(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(min_length=1, max_length=120)


class AgentEndpoint(BaseModel):
    model_config = ConfigDict(extra="forbid")
    server: str = Field(min_length=1, max_length=256)
    ca_pem: str | None = Field(default=None, max_length=32768)


class AccessRotation(BaseModel):
    model_config = ConfigDict(extra="forbid")
    operation_id: UUID
    retry: bool = False


def _input(value, *, command: dict | None = None) -> dict:
    return {
        "input_id": str(value.id),
        "agent_id": str(value.agent_id),
        "source_id": str(value.source_id) if value.source_id else None,
        "draft_id": str(value.draft_id),
        "desired_revision": value.desired_revision,
        "applied_revision": value.applied_revision,
        "desired_settings": value.desired_settings,
        "applied_settings": value.applied_settings,
        "sample_run_id": str(value.sample_run_id) if value.sample_run_id else None,
        "sample_ready": value.sample_ready,
        "frozen": value.first_started_at is not None,
        "state": value.state,
        "warning": value.warning,
        "drain_warning": value.drain_warning,
        "command": command,
        "uncertain_delivery_risk_accepted_at": (
            value.uncertain_delivery_risk_accepted_at.isoformat()
            if value.uncertain_delivery_risk_accepted_at
            else None
        ),
    }


def _agent(value) -> dict:
    raw = value.observations if isinstance(value.observations, dict) else {}
    # Reports are agent supplied. Never expose their open-ended JSON object.
    service = raw.get("service")
    observed_at = raw.get("observed_at")
    uptime = raw.get("uptime_seconds")
    try:
        safe_time = (
            datetime.fromisoformat(observed_at).isoformat() if type(observed_at) is str else None
        )
    except ValueError:
        safe_time = None
    observations = {
        "service": service
        if type(service) is str and service in {"running", "stopped", "faulted"}
        else None,
        "observed_at": safe_time,
        "uptime_seconds": uptime if type(uptime) in {int, float} and 0 <= uptime <= 2**53 else None,
    }
    return {
        "agent_id": str(value.id),
        "name": value.name,
        "host_name": value.host_name,
        "os_kind": value.os_kind,
        "registered": value.control_secret_hash is not None,
        "revoked": value.revoked_at is not None,
        "deleted": getattr(value, "deleted_at", None) is not None,
        "revoke_pending": value.revoke_pending,
        "desired_revision": value.desired_revision,
        "applied_revision": value.applied_revision,
        "terminal_revision": value.terminal_revision,
        "last_seen_at": value.last_seen_at.isoformat() if value.last_seen_at else None,
        "observations": observations,
    }


def _source(entry, source) -> dict:
    return {
        "input_id": str(entry.id),
        "source_id": str(source.id),
        "name": source.name,
        "description": source.description,
        "normalizer_id": str(source.normalizer_id) if source.normalizer_id else None,
        "topic_name": source.topic_name,
        "state": entry.state,
        "warning": entry.drain_warning,
    }


@router.post("", status_code=201)
def create_agent(
    body: AgentCreate,
    idempotency_key: UUID = Header(..., alias="Idempotency-Key"),
    service: ManagedAgentService = Depends(get_managed_agent_service),
    principal=Depends(require_permission("agents.write")),
):
    result = service.create_agent(
        body.name, body.os_kind, idempotency_key=idempotency_key, actor_id=principal[1].id
    )
    return JSONResponse(
        result, status_code=201, headers={"Cache-Control": "no-store", "Pragma": "no-cache"}
    )


@router.get("")
def list_agents(
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("agents.read")),
):
    return [_agent(value) for value in service.list_agents()]


@router.get("/source-links")
def source_links(
    source_id: list[UUID] = Query(...),
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("agents.read")),
    __: object = Depends(require_permission("sources.read")),
):
    return [
        {"source_id": str(entry.source_id), "agent": _agent(agent), "input": _input(entry)}
        for entry, agent in service.source_links(source_id)
    ]


@router.get("/{agent_id}")
def get_agent(
    agent_id: UUID,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("agents.read")),
):
    agent, inputs = service.agent_inputs(agent_id)
    commands = service.input_command_statuses(agent_id)
    return {
        **_agent(agent),
        "inputs": [_input(value, command=commands.get(value.id)) for value in inputs],
        "endpoint": service.endpoint_status(agent),
        "access_rotation": service.access_rotation_status(agent),
    }


@router.patch("/{agent_id}")
def rename_agent(
    agent_id: UUID,
    body: AgentName,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("agents.write")),
):
    return _agent(service.rename_agent(agent_id, body.name))


@router.patch("/{agent_id}/endpoint", status_code=202)
def update_endpoint(
    agent_id: UUID,
    body: AgentEndpoint,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("agents.write")),
):
    return _agent(service.update_endpoint(agent_id, body.server, body.ca_pem))


@router.get("/inputs/{input_id}")
def get_input(
    input_id: UUID,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("agents.read")),
):
    entry, samples = service.input_samples(input_id)
    return {
        **_input(entry, command=service.input_command_status(entry.id)),
        "samples": [
            {
                "timestamp": sample.timestamp,
                "log": sample.log,
                "ordinal": sample.ordinal,
                "delivery_id": str(sample.delivery_id),
            }
            for sample in samples
        ],
        "sample_result": service.sample_result(entry),
    }


@router.post("/{agent_id}/inputs", status_code=201)
def create_input(
    agent_id: UUID,
    body: InputSettings,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("agents.write")),
):
    value = service.create_input(agent_id, body.model_dump(exclude_none=True))
    return _input(value)


@router.patch("/inputs/{input_id}")
def update_input(
    input_id: UUID,
    body: InputSettings,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("agents.write")),
):
    value = service.update_input(input_id, body.model_dump(exclude_none=True))
    return _input(value)


@router.post("/inputs/{input_id}/sample", status_code=202)
def sample_input(
    input_id: UUID,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("agents.write")),
):
    run_id = service.sample(input_id)
    return {"sample_run_id": str(run_id), "status": "pending"}


@router.post("/inputs/{input_id}/activate", status_code=202)
def activate_input(
    input_id: UUID,
    body: SourceActivation,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("sources.write")),
):
    source = service.activate(input_id, body.name, body.normalizer_id, body.description)
    return {"source_id": str(source.id), "status": "provisioning"}


@router.get("/inputs/{input_id}/source")
def get_managed_source(
    input_id: UUID,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("sources.read")),
):
    return _source(*service.source_details(input_id))


@router.patch("/inputs/{input_id}/source")
def update_managed_source(
    input_id: UUID,
    body: ManagedSourcePatch,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("sources.write")),
):
    return _source(*service.update_source(input_id, body.model_dump(exclude_unset=True)))


@router.patch("/inputs/{input_id}/source/normalizer")
def set_managed_source_normalizer(
    input_id: UUID,
    body: ManagedSourceNormalizer,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("sources.write")),
):
    return _source(*service.set_source_normalizer(input_id, body.normalizer_id))


@router.post("/inputs/{input_id}/stop", status_code=202)
def stop_input(
    input_id: UUID,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("sources.write")),
):
    return _input(service.stop_input(input_id))


@router.post("/inputs/{input_id}/resume", status_code=202)
def resume_input(
    input_id: UUID,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("sources.write")),
):
    return _input(service.resume_input(input_id))


@router.post("/inputs/{input_id}/remove", status_code=202)
def remove_input(
    input_id: UUID,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("sources.write")),
):
    return _input(service.remove_input(input_id))


@router.post("/inputs/{input_id}/accept-unconfirmed-delivery", status_code=202)
def accept_unconfirmed_delivery(
    input_id: UUID,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("sources.write")),
):
    return _input(service.accept_unconfirmed_delivery_risk(input_id))


@router.post("/inputs/{input_id}/cancel", status_code=202)
def cancel_input(
    input_id: UUID,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("agents.write")),
):
    return _input(service.cancel_input(input_id))


@router.post("/{agent_id}/stop", status_code=202)
def stop_agent(
    agent_id: UUID,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("agents.write")),
):
    result = service.stop_agent(agent_id)
    return {**result, "source_ids": [str(value) for value in result["source_ids"]]}


@router.post("/{agent_id}/revoke")
def revoke_agent(
    agent_id: UUID,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("agents.write")),
):
    result = service.revoke_agent(agent_id)
    return {**result, "source_ids": [str(value) for value in result["source_ids"]]}


@router.delete("/{agent_id}")
def delete_agent(
    agent_id: UUID,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("agents.write")),
):
    return service.delete_agent(agent_id)


@router.post("/{agent_id}/rotate-access", status_code=202)
def rotate_access(
    agent_id: UUID,
    body: AccessRotation,
    service: ManagedAgentService = Depends(get_managed_agent_service),
    _: object = Depends(require_permission("agents.write")),
):
    return service.rotate_access(agent_id, body.operation_id, retry=body.retry)
