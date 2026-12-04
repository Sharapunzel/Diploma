"""SQLAlchemy access for managed topic lifecycle reconciliation."""

from __future__ import annotations

from contextlib import contextmanager
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from ...db import Database
from ...models import KafkaConnection, ManagedAgent, ManagedTopic, Source


class SqlAlchemyManagedTopicUnit:
    def __init__(self, session: Session):
        self.session = session

    def next_topic(self, after: UUID | None) -> ManagedTopic | None:
        eligible = ManagedTopic.state.in_(("pending", "creating", "removing"))
        query = select(ManagedTopic).where(eligible).order_by(
            ManagedTopic.id).with_for_update(skip_locked=True).limit(1)
        if after is not None:
            topic = self.session.scalar(query.where(ManagedTopic.id > after))
            if topic is not None:
                return topic
        return self.session.scalar(query)

    def topic(self, topic_id: UUID, *, lock: bool = False) -> ManagedTopic | None:
        if lock:
            return self.session.scalar(select(ManagedTopic).where(
                ManagedTopic.id == topic_id).with_for_update().execution_options(
                    populate_existing=True))
        return self.session.get(ManagedTopic, topic_id, with_for_update=lock)

    def agent(self, agent_id: UUID, *, lock: bool = False) -> ManagedAgent | None:
        if lock:
            return self.session.scalar(select(ManagedAgent).where(
                ManagedAgent.id == agent_id).with_for_update().execution_options(
                    populate_existing=True))
        return self.session.get(ManagedAgent, agent_id, with_for_update=lock)

    def connection(self, connection_id: UUID,
                   *, lock: bool = False) -> KafkaConnection | None:
        if lock:
            return self.session.scalar(select(KafkaConnection).where(
                KafkaConnection.id == connection_id).with_for_update().execution_options(
                    populate_existing=True))
        return self.session.get(KafkaConnection, connection_id, with_for_update=lock)

    def source(self, source_id: UUID, *, lock: bool = False) -> Source | None:
        if lock:
            return self.session.scalar(select(Source).where(
                Source.id == source_id).with_for_update().execution_options(
                    populate_existing=True))
        return self.session.get(Source, source_id, with_for_update=lock)

    def commit(self) -> None:
        self.session.commit()


class SqlAlchemyManagedTopicStore:
    def __init__(self, database: Database):
        self.database = database

    @contextmanager
    def open(self):
        with self.database.session_factory() as session:
            yield SqlAlchemyManagedTopicUnit(session)
