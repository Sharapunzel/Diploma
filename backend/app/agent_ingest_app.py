"""Isolated HTTPS entry point for broker-confirmed agent_ingest_v1 batches."""

from __future__ import annotations

import asyncio
import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path
from threading import BoundedSemaphore, Lock
from time import monotonic
from uuid import UUID

from fastapi import FastAPI, HTTPException, Request
from pydantic import ValidationError

from .agent_ingest_producer import ConfluentDeliveryProducer, DeliveryProducer
from .db import Database
from .repositories.sqlalchemy.managed_ingest import SqlAlchemyManagedIngestStore
from .schemas.agent_ingest import MAX_BODY, IngestBatch, IngestRecord
from .services.implementations.agent_ingest import ManagedIngestService

__all__ = ["AgentIngestService", "IngestBatch", "IngestRecord", "app", "create_app"]


class AgentIngestService(ManagedIngestService):
    """Compose persistence and bounded HTTP workers for this entry point."""

    def __init__(self, database: Database, producer: DeliveryProducer):
        super().__init__(SqlAlchemyManagedIngestStore(database), producer)
        self.slots: dict[UUID, BoundedSemaphore] = {}
        self.slots_lock = Lock()
        self.global_slots = BoundedSemaphore(24)
        self.workers = ThreadPoolExecutor(max_workers=24, thread_name_prefix="agent-ingest")

    def _slot(self, agent_id: UUID) -> BoundedSemaphore:
        with self.slots_lock:
            return self.slots.setdefault(agent_id, BoundedSemaphore(8))

    @staticmethod
    def _secret(request: Request) -> str:
        authorization = request.headers.get("authorization", "")
        if not authorization.startswith("Bearer ") or len(authorization) > 256:
            raise HTTPException(401, "Agent authentication failed")
        return authorization[7:]


def create_app(database: Database | None = None,
               producer: DeliveryProducer | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        own_producer = producer is None
        db_url_file = os.environ.get("DATABASE_URL_FILE")
        db_url = (Path(db_url_file).read_text(encoding="utf-8").strip()
                  if db_url_file else os.environ.get("DATABASE_URL", ""))
        db = database or Database(db_url)
        password = (Path(os.environ["KAFKA_INGEST_PASSWORD_FILE"]).read_text().strip()
                    if own_producer else "")
        app.state.ingest = AgentIngestService(
            db, producer or ConfluentDeliveryProducer(
                os.environ.get("KAFKA_INTERNAL_BOOTSTRAP", "kafka:9092"),
                "diploma-ingest", password,
                os.environ.get("KAFKA_INTERNAL_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
                os.environ.get("KAFKA_CA_FILE")))
        try:
            yield
        finally:
            if own_producer:
                app.state.ingest.producer.close()
            app.state.ingest.workers.shutdown(wait=False, cancel_futures=False)
            if database is None:
                db.dispose()

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

    @app.post("/api/v1/agent-ingest/batches")
    async def batches(request: Request):
        try:
            agent_id = UUID(request.headers.get("x-agent-id", ""))
        except ValueError as error:
            raise HTTPException(401, "Agent authentication failed") from error
        service: AgentIngestService = request.app.state.ingest
        service.authenticate(agent_id, service._secret(request))
        slot = service._slot(agent_id)
        if not slot.acquire(blocking=False):
            raise HTTPException(429, "Agent ingest is busy")
        if not service.global_slots.acquire(blocking=False):
            slot.release()
            raise HTTPException(429, "Agent ingest is busy")
        submitted = False
        started = monotonic()
        try:
            async with asyncio.timeout(35):
                body = bytearray()
                async for chunk in request.stream():
                    if len(body) + len(chunk) > MAX_BODY:
                        raise HTTPException(413, "Batch exceeds limit")
                    body.extend(chunk)
            try:
                batch = IngestBatch.model_validate_json(body)
            except ValidationError as error:
                raise HTTPException(400, "Invalid ingest batch") from error
            if batch.agent_id != agent_id:
                raise HTTPException(401, "Agent authentication failed")
            future = service.workers.submit(service.publish, batch)
            submitted = True
            future.add_done_callback(lambda _future: (slot.release(),
                                                     service.global_slots.release()))
            return await asyncio.wait_for(asyncio.shield(asyncio.wrap_future(future)),
                                          timeout=max(0.001, 35 - (monotonic() - started)))
        except TimeoutError as error:
            raise HTTPException(503, "Ingest outcome unknown") from error
        finally:
            if not submitted:
                slot.release()
                service.global_slots.release()

    return app


app = create_app()
