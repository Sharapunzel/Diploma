"""Read-only evidence for managed source, agent, and normalizer cards."""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import UTC, datetime, timedelta
from threading import BoundedSemaphore
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
from sqlalchemy.orm import Session

from ....core.errors import DomainError
from ....db import get_session
from ....dependencies import (
    authorize_live_source_telemetry,
    read_live_source_telemetry,
    require_permission,
    session_token,
)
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
_stream_slots = BoundedSemaphore(32)
_log = logging.getLogger("app.ingest_telemetry.stream")
STREAM_INTERVAL_SECONDS = 1.0
STREAM_HEARTBEAT_SECONDS = 15.0
STREAM_AUTH_INTERVAL_SECONDS = 5.0


class _SlotLease:
    def __init__(self, slots: BoundedSemaphore):
        self.slots = slots
        self.released = False

    def release(self) -> None:
        if not self.released:
            self.released = True
            self.slots.release()


class _SourceStreamResponse(StreamingResponse):
    def __init__(self, *args, lease: _SlotLease, **kwargs):
        super().__init__(*args, **kwargs)
        self.lease = lease

    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        finally:
            # Also releases when the client disconnects before the body iterator starts.
            self.lease.release()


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


def _live_snapshot(database, source_id: UUID) -> dict | None:
    return read_live_source_telemetry(database.session_factory, source_id)


def _sse(event: str, payload: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(payload, ensure_ascii=False, separators=(',', ':'))}\n\n"


@router.get("/sources/{source_id}/stream")
def source_stream(source_id: UUID, request: Request):
    """One bounded, source-scoped stream of current evidence and graph deltas."""
    database = request.app.state.database
    app_settings = request.app.state.settings
    token = session_token(request)
    authorize_live_source_telemetry(database.session_factory, app_settings, token)
    if not _stream_slots.acquire(blocking=False):
        raise HTTPException(429, "Too many source telemetry streams")
    lease = _SlotLease(_stream_slots)
    try:
        initial = _live_snapshot(database, source_id)
        if initial is None:
            raise HTTPException(404, "Source telemetry unavailable")
    except BaseException:
        lease.release()
        raise

    async def updates():
        try:
            previous = _sse("update", initial)
            yield previous
            last_sent = asyncio.get_running_loop().time()
            last_auth = last_sent
            while True:
                await asyncio.sleep(STREAM_INTERVAL_SECONDS)
                if asyncio.get_running_loop().time() - last_auth >= STREAM_AUTH_INTERVAL_SECONDS:
                    try:
                        await asyncio.to_thread(
                            authorize_live_source_telemetry, database.session_factory,
                            app_settings, token,
                        )
                    except DomainError:
                        yield _sse("access_lost", {})
                        break
                    except Exception as error:  # noqa: BLE001 -- no details on the wire.
                        _log.warning("source_stream_auth_unavailable category=%s", type(error).__name__)
                        yield _sse("unavailable", {})
                        break
                    last_auth = asyncio.get_running_loop().time()
                try:
                    current = await asyncio.to_thread(_live_snapshot, database, source_id)
                except Exception as error:  # noqa: BLE001 -- stream reports a safe retry signal.
                    _log.warning("source_stream_unavailable category=%s", type(error).__name__)
                    yield _sse("unavailable", {})
                    break
                if current is None:
                    yield _sse("gone", {})
                    break
                encoded = _sse("update", current)
                if encoded != previous:
                    previous = encoded
                    yield encoded
                    last_sent = asyncio.get_running_loop().time()
                elif asyncio.get_running_loop().time() - last_sent >= STREAM_HEARTBEAT_SECONDS:
                    yield ": keepalive\n\n"
                    last_sent = asyncio.get_running_loop().time()
        finally:
            lease.release()

    return _SourceStreamResponse(updates(), lease=lease, media_type="text/event-stream", headers={
        "Cache-Control": "no-store",
        "X-Accel-Buffering": "no",
    })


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
