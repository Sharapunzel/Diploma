"""Read-only evidence for managed source, agent, and normalizer cards."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session

from ....db import get_session
from ....dependencies import require_permission
from ....repositories.sqlalchemy.telemetry import SqlAlchemyTelemetryRepository
from ....schemas.telemetry import (
    AgentSummaryTelemetry,
    AgentTelemetry,
    NormalizerTelemetry,
    SourceTelemetry,
    TelemetrySeries,
)
from ....services.implementations.ingest_telemetry import IngestTelemetryReadService

router = APIRouter(prefix="/ingest-telemetry", tags=["ingest telemetry"])


def _service(session: Session = Depends(get_session)) -> IngestTelemetryReadService:
    return IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session))


def _range(granularity: str, start: datetime, end: datetime,
           after: datetime | None) -> None:
    if any(value.tzinfo is None or value.utcoffset() is None
           for value in (start, end, *([after] if after else []))):
        raise HTTPException(422, "Time range must include a time zone")
    maximum = timedelta(days=1 if granularity == "minute" else 90)
    if (start >= end or end - start > maximum or end > datetime.now(UTC) + timedelta(minutes=1)
            or after is not None and not start <= after < end):
        raise HTTPException(422, "Time range exceeds telemetry limits")


@router.get("/sources/{source_id}", response_model=SourceTelemetry)
def source_current(source_id: UUID,
                   service: IngestTelemetryReadService = Depends(_service),
                   _: object = Depends(require_permission("sources.read"))):
    result = service.source(source_id)
    if result is None:
        raise HTTPException(404, "Source telemetry unavailable")
    return result


@router.get("/sources/{source_id}/series", response_model=TelemetrySeries)
def source_series(source_id: UUID, start: datetime, end: datetime,
                  granularity: Literal["minute", "hour"] = "minute",
                  after: datetime | None = None,
                  limit: int = Query(500, ge=1, le=500),
                  service: IngestTelemetryReadService = Depends(_service),
                  _: object = Depends(require_permission("sources.read"))):
    _range(granularity, start, end, after)
    result = service.series(source_id, granularity, start, end, after, limit)
    if result is None:
        raise HTTPException(404, "Source telemetry unavailable")
    return result


@router.get("/agents/summary", response_model=AgentSummaryTelemetry)
def agent_summary(service: IngestTelemetryReadService = Depends(_service),
                  _: object = Depends(require_permission("agents.read"))):
    return service.agent_summary()


@router.get("/agents/{agent_id}", response_model=AgentTelemetry)
def agent_current(agent_id: UUID, limit: int = Query(25, ge=1, le=50),
                  offset: int = Query(0, ge=0),
                  service: IngestTelemetryReadService = Depends(_service),
                  _: object = Depends(require_permission("agents.read")),
                  __: object = Depends(require_permission("sources.read"))):
    result = service.agent(agent_id, limit, offset)
    if result is None:
        raise HTTPException(404, "Agent telemetry unavailable")
    return result


@router.get("/agents/{agent_id}/series", response_model=TelemetrySeries)
def agent_source_series(agent_id: UUID, source_id: UUID, start: datetime, end: datetime,
                        granularity: Literal["minute", "hour"] = "minute",
                        after: datetime | None = None,
                        limit: int = Query(500, ge=1, le=500),
                        service: IngestTelemetryReadService = Depends(_service),
                        _: object = Depends(require_permission("agents.read")),
                        __: object = Depends(require_permission("sources.read"))):
    _range(granularity, start, end, after)
    source = service.source(source_id)
    if source is None or source["agent_id"] != str(agent_id):
        raise HTTPException(404, "Agent source telemetry unavailable")
    return service.series(source_id, granularity, start, end, after, limit)


@router.get("/normalizers/{normalizer_id}", response_model=NormalizerTelemetry)
def normalizer_current(normalizer_id: UUID, source_id: UUID,
                       service: IngestTelemetryReadService = Depends(_service),
                       _: object = Depends(require_permission("normalizers.read")),
                       __: object = Depends(require_permission("sources.read"))):
    result = service.normalizer(normalizer_id, source_id)
    if result is None:
        raise HTTPException(404, "Normalizer telemetry unavailable")
    return result
