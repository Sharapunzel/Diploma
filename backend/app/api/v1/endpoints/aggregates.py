"""Aggregate HTTP boundary: typed requests, permissions and service calls."""

from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Query

from ....dependencies import get_aggregate_service, require_permission
from ....schemas.aggregates import (
    AggregateCard,
    AggregateCommandReceipt,
    AggregateFieldPage,
    AggregatePage,
    AggregatePreviewRequest,
    AutoCleanupSetting,
    CleanupOperation,
    CleanupProtection,
    CleanupRequest,
    CreateAggregateRequest,
    EntityPointCard,
    EntityPreviewResult,
    EntitySeriesPage,
    EntityValuePage,
    HistoricalRequest,
    OperatorCard,
    PointCard,
    PointPage,
    PreviewResult,
    PreviewStatus,
    SourceFieldCatalogPage,
    ValidateRequest,
    ValidationResult,
)
from ....services.protocols.aggregates import AggregateServiceProtocol

router = APIRouter(prefix="/aggregates", tags=["Aggregates"])
Service = Annotated[AggregateServiceProtocol, Depends(get_aggregate_service)]
Read = Annotated[tuple, Depends(require_permission("aggregates.read"))]
Write = Annotated[tuple, Depends(require_permission("aggregates.write"))]


@router.get("/operators", response_model=list[OperatorCard])
def operators(service: Service, _: Read, include_extended: bool = False):
    return service.operators(include_extended)


@router.get("/sources/{source_id}/field-catalog", response_model=SourceFieldCatalogPage)
def field_catalog(source_id: UUID, service: Service, _: Read,
                  q: str | None = Query(None, max_length=200),
                  limit: int = Query(50, ge=1, le=100), offset: int = Query(0, ge=0, le=100000)):
    return service.field_catalog(source_id, q, limit, offset)


@router.get("/sources/{source_id}/fields", response_model=AggregateFieldPage)
def fields(source_id: UUID, service: Service, _: Read,
           q: str | None = Query(None, max_length=200),
           limit: int = Query(50, ge=1, le=100), offset: int = Query(0, ge=0, le=100000)):
    return service.fields(source_id, q, limit, offset)


@router.post("/validate", response_model=ValidationResult)
def validate(body: ValidateRequest, service: Service, _: Write):
    return service.validate(body)


@router.post("/preview", response_model=EntityPreviewResult | PreviewResult)
def preview(body: AggregatePreviewRequest, service: Service, principal: Write,
            entity_limit: int = Query(50, ge=1, le=100),
            entity_offset: int = Query(0, ge=0, le=100000)):
    return service.preview(body, entity_limit, entity_offset, actor=principal[1].id)


@router.post("/previews", response_model=PreviewStatus, status_code=202)
def start_preview(body: AggregatePreviewRequest, service: Service, principal: Write):
    return service.start_preview(body, principal[1].id)


@router.get("/previews/{identity}", response_model=PreviewStatus)
def preview_status(identity: UUID, service: Service, principal: Write,
                   limit: int = Query(50, ge=1, le=100), offset: int = Query(0, ge=0),
                   entity_key: str | None = Query(None, pattern=r"^[0-9a-f]{64}$")):
    return service.preview_status(identity, principal[1].id, limit=limit, offset=offset, key=entity_key)


@router.post("/previews/{identity}/{action}", response_model=PreviewStatus)
def preview_command(identity: UUID, action: Literal["pause", "resume", "cancel"],
                    service: Service, principal: Write):
    return service.preview_status(identity, principal[1].id, action)


@router.post("", response_model=AggregateCard, status_code=201)
def create(body: CreateAggregateRequest, service: Service, principal: Write,
           idempotency_key: str = Header(..., min_length=1, max_length=200)):
    return service.create(body, principal[1].id, idempotency_key)


@router.get("", response_model=AggregatePage)
def list_aggregates(service: Service, _: Read, limit: int = Query(50, ge=1, le=100),
                    offset: int = Query(0, ge=0, le=100000),
                    q: str | None = Query(None, max_length=200),
                    state: Literal["active", "archived", "paused", "not_started", "running"] | None = None,
                    kind: Literal["general", "entity"] | None = None):
    return service.list(limit, offset, q, state, kind)


@router.patch("/{aggregate_id}/auto-cleanup", response_model=AggregateCard)
def set_auto_cleanup(aggregate_id: UUID, body: AutoCleanupSetting, service: Service, _: Write):
    return service.set_auto_cleanup(aggregate_id, body.enabled)


@router.get("/{aggregate_id}/points", response_model=EntitySeriesPage | PointPage)
def points(aggregate_id: UUID, service: Service, _: Read, hide_absent: bool = False, limit: int = Query(50, ge=1, le=100),
           offset: int = Query(0, ge=0, le=100000),
           entity_key: str | None = Query(None, pattern=r"^[0-9a-f]{64}$")):
    return service.points(aggregate_id, limit, offset, entity_key, hide_absent)


@router.get("/{aggregate_id}/entities", response_model=EntityValuePage)
def entities(aggregate_id: UUID, service: Service, _: Read,
             q: str | None = Query(None, max_length=200),
             limit: int = Query(50, ge=1, le=100), offset: int = Query(0, ge=0, le=100000)):
    return service.entities(aggregate_id, q, limit, offset)


@router.get("/{aggregate_id}", response_model=AggregateCard)
def card(aggregate_id: UUID, service: Service, _: Read):
    return service.card(aggregate_id)


@router.get("/{aggregate_id}/copy", response_model=ValidateRequest)
def copy(aggregate_id: UUID, service: Service, _: Write):
    return service.copy(aggregate_id)


@router.post("/{aggregate_id}/historical-points", response_model=EntityPointCard | PointCard)
def historical(aggregate_id: UUID, body: HistoricalRequest, service: Service, _: Write,
               entity_key: str | None = Query(None, pattern=r"^[0-9a-f]{64}$")):
    return service.historical(aggregate_id, body, entity_key)


@router.post("/{aggregate_id}/archive", response_model=AggregateCard)
def archive(aggregate_id: UUID, service: Service, principal: Write):
    return service.lifecycle(aggregate_id, "archive", principal[1].id)


@router.post("/{aggregate_id}/resume", response_model=AggregateCard)
def resume(aggregate_id: UUID, service: Service, principal: Write):
    return service.lifecycle(aggregate_id, "resume", principal[1].id)


@router.delete("/{aggregate_id}", response_model=AggregateCard)
def delete(aggregate_id: UUID, service: Service, principal: Write):
    return service.lifecycle(aggregate_id, "delete", principal[1].id)


@router.post("/{aggregate_id}/start", response_model=AggregateCommandReceipt)
def start(aggregate_id: UUID, service: Service, principal: Write,
          idempotency_key: str = Header(..., min_length=1, max_length=200)):
    return service.aggregate_command(aggregate_id, principal[1].id, idempotency_key, "start")


@router.post("/{aggregate_id}/pause", response_model=AggregateCommandReceipt)
def pause(aggregate_id: UUID, service: Service, principal: Write,
          idempotency_key: str = Header(..., min_length=1, max_length=200)):
    return service.aggregate_command(aggregate_id, principal[1].id, idempotency_key, "pause")


@router.post("/{aggregate_id}/unpause", response_model=AggregateCommandReceipt)
def unpause(aggregate_id: UUID, service: Service, principal: Write,
            idempotency_key: str = Header(..., min_length=1, max_length=200)):
    return service.aggregate_command(aggregate_id, principal[1].id, idempotency_key, "unpause")


@router.get("/{aggregate_id}/points/cleanup-preview", response_model=CleanupProtection)
def cleanup_preview(aggregate_id: UUID, service: Service, _: Read,
                    keep_last: str = Query(..., pattern=r"^[0-9]+$")):
    from ....core.errors import DomainError
    normalized = keep_last.lstrip("0") or "0"
    if len(normalized) > 19 or int(normalized) > 9223372036854775807:
        raise DomainError("invalid_keep_last", "Число сохраняемых точек вне диапазона int64", 422)
    return service.cleanup_preview(aggregate_id, int(normalized))


@router.post("/{aggregate_id}/points/cleanup", response_model=AggregateCommandReceipt, status_code=202)
def cleanup(aggregate_id: UUID, body: CleanupRequest, service: Service, principal: Write,
            idempotency_key: str = Header(..., min_length=1, max_length=200)):
    return service.aggregate_command(aggregate_id, principal[1].id, idempotency_key, "cleanup", body.keep_last)


@router.get("/{aggregate_id}/cleanup-operations/{operation_id}", response_model=CleanupOperation)
def cleanup_operation(aggregate_id: UUID, operation_id: UUID, service: Service, _: Read):
    return service.cleanup_operation(aggregate_id, operation_id)


@router.post("/{aggregate_id}/cleanup-operations/{operation_id}/retry", response_model=AggregateCommandReceipt, status_code=202)
def retry_cleanup(aggregate_id: UUID, operation_id: UUID, service: Service, principal: Write,
                  idempotency_key: str = Header(..., min_length=1, max_length=200)):
    return service.aggregate_command(aggregate_id, principal[1].id, idempotency_key, "cleanup_retry", operation_id=operation_id)


@router.get("/{aggregate_id}/points/by-index/{index}", response_model=EntityPointCard | PointCard)
def point_at(aggregate_id: UUID, index: int, service: Service, _: Read,
             entity_key: str | None = Query(None, pattern=r"^[0-9a-f]{64}$")):
    return service.point_at(aggregate_id, index, entity_key)


@router.get("/{aggregate_id}/points/{point_id}", response_model=EntityPointCard | PointCard)
def point_by_id(aggregate_id: UUID, point_id: UUID, service: Service, _: Read):
    return service.point_by_id(aggregate_id, point_id)
