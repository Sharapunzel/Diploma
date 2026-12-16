"""Authenticated detector HTTP operations; calculation belongs to the worker."""
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Body, Depends, Header, Query, Response

from ....dependencies import get_detector_service, require_permission
from ....schemas.detectors import (
    CreateDetectorRequest,
    DetectorActivityPage,
    DetectorCard,
    DetectorCommandReceipt,
    DetectorHistoryCheck,
    DetectorHistoryRequest,
    DetectorKind,
    DetectorPage,
    EmptyCommand,
    EntityStatusPage,
    ExecutionState,
    UtcDateTime,
)
from ....services.protocols.detectors import DetectorService

router = APIRouter(prefix="/detectors", tags=["Detectors"])
Service = Annotated[DetectorService, Depends(get_detector_service)]
Read = Annotated[tuple, Depends(require_permission("detectors.read"))]
Write = Annotated[tuple, Depends(require_permission("detectors.write"))]
Key = Annotated[str, Header(min_length=1, max_length=200, pattern=r"\S")]


@router.post("", response_model=DetectorCommandReceipt, status_code=201)
def create(body: CreateDetectorRequest, service: Service, principal: Write, idempotency_key: Key):
    return service.command("create", principal[1].id, idempotency_key, payload=body.model_dump(mode="json"))


@router.post("/history-check", response_model=DetectorHistoryCheck)
def check_history(body: DetectorHistoryRequest, service: Service, _: Write):
    return service.public_history_check(body)


@router.get("", response_model=DetectorPage)
def list_detectors(service: Service, _: Read, limit: int = Query(50, ge=1, le=100),
                   offset: int = Query(0, ge=0, le=100000), aggregate_id: UUID | None = None,
                   execution_state: ExecutionState | None = None, name: str | None = Query(None, max_length=200),
                   kind: DetectorKind | None = None):
    return service.public_list(limit, offset, aggregate_id, execution_state, name, kind)


@router.get("/{detector_id}/entities", response_model=EntityStatusPage)
def entities(detector_id: UUID, service: Service, _: Read,
             search: str | None = Query(None, max_length=200),
             sort: Literal["n", "candidates", "selected", "share"] = "share",
             direction: Literal["asc", "desc"] = "desc",
             limit: int = Query(20, ge=1, le=50), offset: int = Query(0, ge=0, le=100000)):
    return service.public_entities(detector_id, search, limit, offset, sort, direction)


@router.get("/{detector_id}/activity", response_model=DetectorActivityPage)
def activity(detector_id: UUID, service: Service, principal: Read, timestamp_from: UtcDateTime,
             timestamp_to: UtcDateTime, feature: str | None = Query(None, max_length=200),
             entity_key: str | None = Query(None, pattern=r"^[a-f0-9]{64}$"),
             before: str | None = Query(None, pattern=r"^[0-9]{1,18}$"),
             limit: int = Query(160, ge=1, le=250), focus_at: UtcDateTime | None = None):
    return service.public_activity(detector_id, timestamp_from, timestamp_to, feature, before, limit,
        entity_key=entity_key, focus_at=focus_at, include_finding_ids="findings.read" in principal[2].permissions)


@router.get("/{detector_id}", response_model=DetectorCard)
def card(detector_id: UUID, service: Service, _: Read):
    return service.public_card(detector_id)


@router.delete("/{detector_id}", status_code=204, response_class=Response)
def delete(detector_id: UUID, service: Service, _: Write):
    service.delete(detector_id)


@router.post("/{detector_id}/start", response_model=DetectorCommandReceipt, status_code=202)
def start(detector_id: UUID, service: Service, principal: Write, idempotency_key: Key,
          body: EmptyCommand = Body(default_factory=EmptyCommand)):
    return service.command("start", principal[1].id, idempotency_key, detector_id, body.model_dump())


@router.post("/{detector_id}/stop", response_model=DetectorCommandReceipt)
def stop(detector_id: UUID, service: Service, principal: Write, idempotency_key: Key,
         body: EmptyCommand = Body(default_factory=EmptyCommand)):
    return service.command("stop", principal[1].id, idempotency_key, detector_id, body.model_dump())
