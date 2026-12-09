"""SQLAlchemy persistence for managed HTTPS ingest fences and samples."""

from __future__ import annotations

from contextlib import contextmanager
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from ...db import Database
from ...models import (
    ManagedAgent,
    ManagedIngestUncertain,
    ManagedInput,
    ManagedSample,
    ManagedTopic,
    Source,
)


class SqlAlchemyManagedIngestUnit:
    def __init__(self, session: Session):
        self.session = session

    def agent(self, agent_id: UUID) -> ManagedAgent | None:
        # A batch may have authenticated before a concurrent revocation. Read
        # the current committed identity again after taking the input lock.
        return self.session.scalar(select(ManagedAgent).where(
            ManagedAgent.id == agent_id).execution_options(populate_existing=True))

    def lock_input(self, input_id: UUID) -> ManagedInput | None:
        return self.session.scalar(select(ManagedInput).where(
            ManagedInput.id == input_id).with_for_update().execution_options(
                populate_existing=True))

    def source(self, source_id: UUID) -> Source | None:
        return self.session.get(Source, source_id)

    def ready_topic(self, agent_id: UUID, source_id: UUID | None) -> ManagedTopic | None:
        return self.session.scalar(select(ManagedTopic).where(
            ManagedTopic.agent_id == agent_id,
            ManagedTopic.source_id == source_id if source_id is not None
            else ManagedTopic.source_id.is_(None),
            ManagedTopic.state == "ready"))

    def samples(self, input_id: UUID, run_id: UUID) -> list[ManagedSample]:
        return list(self.session.scalars(select(ManagedSample).where(
            ManagedSample.input_id == input_id,
            ManagedSample.sample_run_id == run_id)))

    def uncertain(self, input_id: UUID, delivery_id: UUID) -> ManagedIngestUncertain | None:
        return self.session.get(ManagedIngestUncertain, (input_id, delivery_id))

    def add_uncertain(self, input_id: UUID, delivery_id: UUID, payload_hash: str) -> None:
        self.session.add(ManagedIngestUncertain(
            input_id=input_id, delivery_id=delivery_id, payload_hash=payload_hash))

    def clear_uncertain(self, marker: ManagedIngestUncertain) -> None:
        self.session.delete(marker)

    def insert_sample(self, input_id: UUID, draft_id: UUID, run_id: UUID,
                      delivery_id: UUID, ordinal: int, timestamp: str, log: str) -> None:
        self.session.execute(insert(ManagedSample).values(
            id=uuid4(), input_id=input_id, draft_id=draft_id,
            sample_run_id=run_id, delivery_id=delivery_id,
            ordinal=ordinal, timestamp=timestamp, log=log,
        ).on_conflict_do_nothing(constraint="uq_managed_sample_delivery"))

    def commit(self) -> None:
        self.session.commit()


class SqlAlchemyManagedIngestStore:
    def __init__(self, database: Database):
        self.database = database

    @contextmanager
    def open(self):
        with self.database.session_factory() as session:
            yield SqlAlchemyManagedIngestUnit(session)
