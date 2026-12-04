"""Authenticated outgoing agent_control_v1 polling and reporting."""

from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from ....dependencies import get_managed_agent_service
from ....services.implementations.managed_agents import ManagedAgentService

router = APIRouter(prefix="/agent-control", tags=["agent control"])


class Enrollment(BaseModel):
    model_config = ConfigDict(extra="forbid")
    protocol_version: str
    code: str = Field(min_length=1, max_length=256)
    verifier: str | None = Field(default=None, max_length=256)
    host_name: str | None = Field(default=None, max_length=120)
    os_kind: str | None = None


class Poll(BaseModel):
    model_config = ConfigDict(extra="forbid")
    protocol_version: str
    agent_id: UUID
    revision: int = Field(ge=0)
    last_command_id: UUID | None = None


class Report(BaseModel):
    model_config = ConfigDict(extra="forbid")
    protocol_version: str
    agent_id: UUID
    report_seq: int = Field(gt=0)
    command_id: UUID | None = None
    status: str
    revision: int = Field(ge=0)
    observed_at: str
    outcome: dict | None = None
    observations: dict | None = None


def _authenticate(service: ManagedAgentService, agent_id: UUID,
                  authorization: str, header_agent_id: UUID):
    if agent_id != header_agent_id or not authorization.startswith("Bearer ") or len(authorization) > 256:
        raise HTTPException(401, "Agent authentication failed")
    return service.authenticate(agent_id, authorization[7:])


@router.post("/enroll")
def enroll(body: Enrollment, service: ManagedAgentService = Depends(get_managed_agent_service)):
    if body.protocol_version != "agent_control_v1":
        raise HTTPException(400, "Invalid control protocol")
    result = service.enroll(body.code, verifier=body.verifier,
                                                host_name=body.host_name,
                                                os_kind=body.os_kind)
    return JSONResponse(result, headers={"Cache-Control": "no-store", "Pragma": "no-cache"})


@router.post("/poll")
def poll(body: Poll, authorization: str = Header(""),
         header_agent_id: UUID = Header(..., alias="X-Agent-ID"),
         service: ManagedAgentService = Depends(get_managed_agent_service)):
    if body.protocol_version != "agent_control_v1":
        raise HTTPException(400, "Invalid control protocol")
    agent = _authenticate(service, body.agent_id, authorization, header_agent_id)
    return service.poll(agent, body.revision)


@router.post("/report")
def report(body: Report, authorization: str = Header(""),
           header_agent_id: UUID = Header(..., alias="X-Agent-ID"),
           service: ManagedAgentService = Depends(get_managed_agent_service)):
    if body.protocol_version != "agent_control_v1":
        raise HTTPException(400, "Invalid control protocol")
    agent = _authenticate(service, body.agent_id, authorization, header_agent_id)
    return service.report(agent, body.model_dump(mode="json"))
