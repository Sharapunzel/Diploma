from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query

from ....dependencies import get_event_query_service, get_finding_service, require_permission
from ....schemas.findings import (
    FindingCard,
    FindingDetector,
    FindingListQuery,
    FindingPage,
    FindingStatistics,
)
from ....services.protocols.events import EventQueryService
from ....services.protocols.findings import FindingService

router = APIRouter(
    prefix="/findings",
    tags=["Findings"],
    dependencies=[Depends(require_permission("findings.read"))],
)
Read = Annotated[tuple, Depends(require_permission("findings.read"))]
Service = Annotated[FindingService, Depends(get_finding_service)]


@router.get("", response_model=FindingPage)
def list_findings(query: Annotated[FindingListQuery, Query()], service: Service):
    return service.page(query)


@router.get("/timeline", response_model=FindingPage)
def finding_timeline(principal: Read, query: Annotated[FindingListQuery, Query()], service: Service,
                     events: Annotated[EventQueryService, Depends(get_event_query_service)]):
    return service.page(query, include_contributions=False,
                        events=events if "events.read" in principal[2].permissions else None,
                        include_live="detectors.read" in principal[2].permissions)


@router.get("/detectors", response_model=list[FindingDetector])
def finding_detectors(service: Service):
    return service.detectors()


@router.get("/{finding_id}/statistics", response_model=FindingStatistics,
            dependencies=[Depends(require_permission("events.read"))])
def finding_statistics(finding_id: UUID, service: Service,
                       events: Annotated[EventQueryService, Depends(get_event_query_service)]):
    return service.statistics(finding_id, events)


@router.get("/{finding_id}", response_model=FindingCard)
def finding_card(finding_id: UUID, service: Service):
    return service.card(finding_id)
