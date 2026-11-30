from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Response
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse

from ....dependencies import get_parsed_log_service, require_permission
from ....schemas.errors import ErrorResponse
from ....schemas.event_archive_deletion import ArchiveOperationResponse
from ....schemas.parsed_logs import (
    ParsedLogBulkDeleteRequest,
    ParsedLogBulkDeleteResponse,
    ParsedLogDetail,
    ParsedLogSearchRequest,
    ParsedLogSearchResponse,
)
from ....services.protocols.parsed_logs import ParsedLogService

router = APIRouter(prefix="/parsed-logs", tags=["Parsed logs"])
ReadPermission = Annotated[tuple, Depends(require_permission("events.read"))]
DeletePermission = Annotated[tuple, Depends(require_permission("events.delete"))]
Service = Annotated[ParsedLogService, Depends(get_parsed_log_service)]
READ_ERRORS = {
    401: {"model": ErrorResponse, "description": "Authentication required"},
    403: {"model": ErrorResponse, "description": "Permission denied"},
}
DELETE_ERRORS = READ_ERRORS | {
    202: {"model": ArchiveOperationResponse, "description": "Archive deletion queued"},
    404: {"model": ErrorResponse, "description": "Parsed log not found"},
    409: {"model": ErrorResponse, "description": "Aggregate calculation blocks deletion"},
    503: {"model": ErrorResponse, "description": "Archive is busy"},
}


@router.post("/search", response_model=ParsedLogSearchResponse, responses=READ_ERRORS | {
    422: {"model": ErrorResponse, "description": "Invalid search or ECS filter"},
    503: {"model": ErrorResponse, "description": "Archive unavailable or query budget exceeded"},
})
def search_parsed_logs(_: ReadPermission, body: ParsedLogSearchRequest, service: Service):
    return service.search(body)


@router.get("/{log_id}", response_model=ParsedLogDetail, responses=READ_ERRORS | {
    404: {"model": ErrorResponse, "description": "Parsed log not found"},
    410: {"model": ErrorResponse, "description": "Event was intentionally deleted"},
    503: {"model": ErrorResponse, "description": "Archive unavailable"},
})
def get_parsed_log(_: ReadPermission, log_id: UUID, service: Service):
    return service.get(log_id)


@router.delete("/{log_id}", status_code=204, responses=DELETE_ERRORS)
def delete_parsed_log(principal: DeletePermission, log_id: UUID, service: Service):
    result = service.delete(log_id, principal[1].id)
    if result is not None and result.status != "completed":
        return JSONResponse(status_code=202, content=jsonable_encoder(result), headers={
            "Location": f"/api/v1/events/sources/{result.source_identity}/deletions/{result.operation_id}",
        })
    return Response(status_code=204)


@router.post("/actions/delete", response_model=ParsedLogBulkDeleteResponse, responses=READ_ERRORS | {
    409: {"model": ErrorResponse, "description": "Deletion includes archived events"},
    422: {"model": ErrorResponse, "description": "Invalid or missing deletion scope"},
    503: {"model": ErrorResponse, "description": "Archive is busy"},
})
def delete_parsed_logs(
    _: DeletePermission, body: ParsedLogBulkDeleteRequest, service: Service
):
    return service.delete_many(body)
