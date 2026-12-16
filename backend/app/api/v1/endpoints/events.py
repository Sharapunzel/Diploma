from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Query, Response
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse

from ....dependencies import (
    get_event_archive_deletion_service,
    get_event_query_service,
    get_local_event_deletion_service,
    require_permission,
)
from ....schemas.errors import ErrorResponse
from ....schemas.event_archive_deletion import (
    ArchiveConfirmRequest,
    ArchiveOperationResponse,
    ArchivePreviewResponse,
    ArchiveRangeRequest,
)
from ....schemas.events import EventCard, EventFieldPage, EventSearchRequest, EventSearchResponse
from ....services.protocols.event_archive_deletion import (
    ArchiveDeletionPreview,
    EventArchiveDeletionService,
)
from ....services.protocols.event_deletion import EventDeletionService
from ....services.protocols.events import EventQueryService

router = APIRouter(prefix="/events/sources/{source_id}", tags=["Events"])
Service = Annotated[EventQueryService, Depends(get_event_query_service)]
DeletionService = Annotated[EventDeletionService, Depends(get_local_event_deletion_service)]
ArchiveDeletionService = Annotated[EventArchiveDeletionService,
                                   Depends(get_event_archive_deletion_service)]
ReadPermission = Annotated[tuple, Depends(require_permission("events.read"))]
DeletePermission = Annotated[tuple, Depends(require_permission("events.delete"))]
AUTH_ERRORS = {
    401: {"model": ErrorResponse, "description": "Authentication required"},
    403: {"model": ErrorResponse, "description": "Permission denied"},
    404: {"model": ErrorResponse, "description": "Source or event not found"},
}
READ_ERRORS = AUTH_ERRORS | {
    409: {"model": ErrorResponse, "description": "Source disabled or archive cursor stale"},
    410: {"model": ErrorResponse, "description": "Event was intentionally deleted"},
    422: {"model": ErrorResponse, "description": "Invalid field, filter, or cursor"},
    501: {"model": ErrorResponse, "description": "Reading this source type is not implemented"},
    503: {"model": ErrorResponse, "description": "Archive unavailable or query budget exceeded"},
}


@router.get("/fields", response_model=EventFieldPage, responses=READ_ERRORS)
def get_event_fields(
    source_id: UUID,
    _: ReadPermission,
    service: Service,
    q: str | None = Query(default=None, max_length=200),
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0, le=100_000),
):
    return service.fields(source_id, q, limit, offset)


@router.post("/search", response_model=EventSearchResponse, responses=READ_ERRORS)
def search_events(source_id: UUID, body: EventSearchRequest, principal: ReadPermission,
                  service: Service, response: Response):
    if body.finding_id is not None:
        require_permission("findings.read")(principal)
    result = service.search(source_id, body)
    if service.has_deleted_history(source_id, body):
        result.history_deleted = True
        response.headers["X-Event-History-Deleted"] = "true"
    return result


@router.get("/events/{event_id}", response_model=EventCard, responses=READ_ERRORS)
def get_event(source_id: UUID, event_id: str, _: ReadPermission, service: Service):
    return service.get(source_id, event_id)


@router.delete("/events/{event_id}", status_code=204, responses=AUTH_ERRORS | {
    202: {"model": ArchiveOperationResponse, "description": "Archive deletion queued"},
    409: {"model": ErrorResponse, "description": "Aggregate calculation blocks deletion"},
    503: {"model": ErrorResponse, "description": "Archive is busy"},
})
def delete_local_event(
    source_id: UUID,
    event_id: str,
    principal: DeletePermission,
    service: DeletionService,
):
    result = service.delete(source_id, event_id, principal[1].id)
    if result is not None and result.status != "completed":
        return JSONResponse(status_code=202, content=jsonable_encoder(result), headers={
            "Location": f"/api/v1/events/sources/{source_id}/deletions/{result.operation_id}",
        })
    return Response(status_code=204)


@router.post("/deletions/preview", response_model=ArchivePreviewResponse,
             responses=READ_ERRORS)
def preview_archive_deletion(source_id: UUID, body: ArchiveRangeRequest,
                             _: DeletePermission, service: ArchiveDeletionService):
    return service.preview(source_id, body.event_from, body.event_to)


@router.post("/deletions", response_model=ArchiveOperationResponse, status_code=202,
             responses=READ_ERRORS)
def confirm_archive_deletion(source_id: UUID, body: ArchiveConfirmRequest,
                             principal: DeletePermission, service: ArchiveDeletionService,
                             response: Response,
                             idempotency_key: str = Header(..., min_length=1, max_length=128)):
    preview = ArchiveDeletionPreview(
        source_id, body.event_from, body.event_to, body.selection_sha256,
        0, 0, 0, 0, 0, 0, 0, None, None, 0,
    )
    result = service.confirm(principal[1].id, idempotency_key, preview, defer=True)
    response.headers["Location"] = f"/api/v1/events/sources/{source_id}/deletions/{result.operation_id}"
    return result


@router.get("/deletions/{operation_id}", response_model=ArchiveOperationResponse,
            responses=READ_ERRORS)
def archive_deletion_status(source_id: UUID, operation_id: UUID,
                            _: DeletePermission, service: ArchiveDeletionService):
    return service.status_by_id(source_id, operation_id)
