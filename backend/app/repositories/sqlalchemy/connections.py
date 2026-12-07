from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from uuid import UUID

from sqlalchemy import func, or_, select
from sqlalchemy.orm import Session

from ...models import (
    FluentBitAgent,
    FluentBitAgentTopic,
    KafkaConnection,
    KafkaProvisioningOperation,
    ManagedInput,
    ProcessedKafkaRecord,
    Source,
)


def _like(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


class SqlAlchemyKafkaConnectionRepository:
    def __init__(self, session: Session) -> None:
        self.session = session

    def list(self, query: str | None, limit: int, offset: int) -> tuple[list[KafkaConnection], int]:
        statement = select(KafkaConnection)
        if query:
            pattern = _like(query)
            statement = statement.where(
                or_(
                    KafkaConnection.name.ilike(pattern, escape="\\"),
                    func.array_to_string(KafkaConnection.bootstrap_servers, ",").ilike(
                        pattern, escape="\\"
                    ),
                )
            )
        total = self.session.scalar(select(func.count()).select_from(statement.subquery())) or 0
        statement = (
            statement.order_by(KafkaConnection.name, KafkaConnection.id).limit(limit).offset(offset)
        )
        return list(self.session.scalars(statement)), total

    def find_by_id(self, connection_id: UUID) -> KafkaConnection | None:
        return self.session.get(KafkaConnection, connection_id)

    def find_by_id_for_update(self, connection_id: UUID) -> KafkaConnection | None:
        statement = (
            select(KafkaConnection)
            .where(KafkaConnection.id == connection_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return self.session.scalar(statement)

    def has_enabled_sources(self, connection_id: UUID) -> bool:
        return bool(
            self.session.scalar(
                select(Source.id)
                .where(Source.connection_id == connection_id, Source.is_enabled.is_(True))
                .limit(1)
            )
        )

    def has_sources(self, connection_id: UUID) -> bool:
        return bool(
            self.session.scalar(
                select(Source.id)
                .where(Source.connection_id == connection_id, Source.is_archived.is_(False))
                .limit(1)
            )
        )

    def has_agent_assignments(self, connection_id: UUID) -> bool:
        if self.session.scalar(
            select(FluentBitAgent.id)
            .where(
                FluentBitAgent.connection_id == connection_id,
                FluentBitAgent.state != "revoked",
            )
            .limit(1)
        ):
            return True
        return bool(
            self.session.scalar(
                select(FluentBitAgentTopic.id)
                .where(FluentBitAgentTopic.connection_id == connection_id)
                .limit(1)
            )
        )

    def add(self, connection: KafkaConnection) -> KafkaConnection:
        self.session.add(connection)
        self.session.flush()
        return connection

    def bind_cluster(self, connection: KafkaConnection, cluster_id: str) -> None:
        if connection.cluster_identity is not None and connection.cluster_identity != cluster_id:
            raise ValueError("cluster_identity_changed")
        connection.cluster_identity = cluster_id
        self.session.flush()

    def current_topic_ids(self, connection_id: UUID) -> dict[str, str | None]:
        rows = self.session.execute(
            select(Source.topic_name, Source.kafka_topic_identity).where(
                Source.connection_id == connection_id, Source.is_archived.is_(False)
            )
        )
        return {topic_name: topic_id for topic_name, topic_id in rows}

    def update(
        self, connection: KafkaConnection, values: Mapping[str, object], at: datetime
    ) -> None:
        for key, value in values.items():
            setattr(connection, key, value)
        connection.updated_at = at

    def delete(self, connection: KafkaConnection) -> None:
        self.session.delete(connection)


class SqlAlchemySourceRepository:
    def __init__(self, session: Session) -> None:
        self.session = session

    def list(
        self,
        query: str | None,
        connection_id: UUID | None,
        normalizer_id: UUID | None,
        is_enabled: bool | None,
        limit: int,
        offset: int,
    ) -> tuple[list[Source], int]:
        statement = select(Source).where(
            Source.source_type == "kafka", Source.is_archived.is_(False)
        )
        conditions = []
        if query:
            pattern = _like(query)
            conditions.append(
                or_(
                    Source.name.ilike(pattern, escape="\\"),
                    Source.topic_name.ilike(pattern, escape="\\"),
                )
            )
        if connection_id is not None:
            conditions.append(Source.connection_id == connection_id)
        if normalizer_id is not None:
            conditions.append(Source.normalizer_id == normalizer_id)
        if is_enabled is not None:
            conditions.append(Source.is_enabled == is_enabled)
        if conditions:
            statement = statement.where(*conditions)
        total = self.session.scalar(select(func.count()).select_from(statement.subquery())) or 0
        statement = statement.order_by(Source.name, Source.id).limit(limit).offset(offset)
        return list(self.session.scalars(statement)), total

    def find_by_id(self, source_id: UUID) -> Source | None:
        return self.session.get(Source, source_id)

    def find_by_id_for_update(self, source_id: UUID) -> Source | None:
        statement = (
            select(Source)
            .where(Source.id == source_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return self.session.scalar(statement)

    def find_current_by_topic_for_update(
        self, connection_id: UUID, topic_name: str
    ) -> Source | None:
        return self.session.scalar(
            select(Source)
            .where(
                Source.connection_id == connection_id,
                Source.topic_name == topic_name,
                Source.is_archived.is_(False),
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )

    def archive_recreated(self, source_id: UUID, old_id: str, new_id: str) -> bool:
        from .consumers import SqlAlchemyConsumerStateRepository

        return SqlAlchemyConsumerStateRepository(self.session).archive_recreated(
            source_id, old_id, new_id
        )

    def add(self, source: Source) -> Source:
        self.session.add(source)
        self.session.flush()
        return source

    def update(self, source: Source, values: Mapping[str, object], at: datetime) -> None:
        for key, value in values.items():
            setattr(source, key, value)
        source.updated_at = at

    def delete(self, source: Source) -> None:
        self.session.delete(source)

    def has_durable_history(self, connection_id: UUID, topic_name: str) -> bool:
        from sqlalchemy import exists

        return bool(
            self.session.scalar(
                select(
                    exists().where(
                        ProcessedKafkaRecord.connection_identity == connection_id,
                        ProcessedKafkaRecord.kafka_topic == topic_name,
                    )
                )
            )
        )

    def has_agent_assignment(self, source_id: UUID) -> bool:
        return self.agent_assignment(source_id) is not None

    def agent_assignment(self, source_id: UUID) -> FluentBitAgentTopic | None:
        return self.session.scalar(
            select(FluentBitAgentTopic).where(FluentBitAgentTopic.source_id == source_id).limit(1)
        )

    def assigned_source_ids(self, source_ids: list[UUID]) -> set[UUID]:
        if not source_ids:
            return set()
        return set(
            self.session.scalars(
                select(FluentBitAgentTopic.source_id).where(
                    FluentBitAgentTopic.source_id.in_(source_ids)
                )
            )
        )

    def latest_removal_operation(self, topic_id: UUID) -> KafkaProvisioningOperation | None:
        return self.session.scalar(
            select(KafkaProvisioningOperation)
            .where(
                KafkaProvisioningOperation.kind == "remove_topic",
                KafkaProvisioningOperation.payload["topic_id"].astext == str(topic_id),
            )
            .order_by(KafkaProvisioningOperation.created_at.desc())
            .limit(1)
        )

    def removal_operation(self, operation_id: UUID) -> KafkaProvisioningOperation | None:
        return self.session.get(KafkaProvisioningOperation, operation_id)

    def managed_input_id(self, source_id: UUID) -> UUID | None:
        return self.session.scalar(
            select(ManagedInput.id).where(ManagedInput.source_id == source_id).limit(1)
        )

    def normalizer_in_use(self, normalizer_id: UUID, except_source_id: UUID) -> bool:
        return (
            self.session.scalar(
                select(Source.id)
                .where(
                    Source.normalizer_id == normalizer_id,
                    Source.id != except_source_id,
                    Source.is_archived.is_(False),
                )
                .limit(1)
            )
            is not None
        )
