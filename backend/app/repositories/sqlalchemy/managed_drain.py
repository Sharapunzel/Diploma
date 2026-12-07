"""SQLAlchemy persistence for managed source drain decisions."""

from __future__ import annotations

from contextlib import contextmanager
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from ...db import Database
from ...models import (
    AgentDelivery,
    FluentBitAgentTopic,
    KafkaConnection,
    KafkaOperationalEvent,
    KafkaProvisioningOperation,
    ManagedAgent,
    ManagedCommand,
    ManagedIngestUncertain,
    ManagedInput,
    ManagedTopic,
    Normalizer,
    ProcessedKafkaRecord,
    Source,
)


class SqlAlchemyManagedDrainUnit:
    def __init__(self, session: Session):
        self.session = session

    def candidates(self, after: UUID | None, limit: int) -> list[tuple[UUID, UUID]]:
        statement = select(ManagedInput.id, ManagedInput.agent_id).where(
            ManagedInput.state == "draining"
        )
        if after is not None:
            statement = statement.where(ManagedInput.id > after)
        return list(self.session.execute(statement.order_by(ManagedInput.id).limit(limit)))

    def legacy_candidates(self, after: UUID | None, limit: int) -> list[UUID]:
        statement = select(Source.id).where(Source.removal_state.in_(("revoking", "draining")))
        if after is not None:
            statement = statement.where(Source.id > after)
        return list(self.session.scalars(statement.order_by(Source.id).limit(limit)))

    def legacy_assignment(self, source_id: UUID) -> FluentBitAgentTopic | None:
        return self.session.scalar(
            select(FluentBitAgentTopic).where(FluentBitAgentTopic.source_id == source_id).limit(1)
        )

    def legacy_operation(self, topic_id: UUID) -> KafkaProvisioningOperation | None:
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

    def lock_agent(self, agent_id: UUID) -> ManagedAgent | None:
        return self.session.scalar(
            select(ManagedAgent)
            .where(ManagedAgent.id == agent_id)
            .with_for_update(skip_locked=True)
        )

    def lock_input(self, input_id: UUID) -> ManagedInput | None:
        return self.session.scalar(
            select(ManagedInput)
            .where(ManagedInput.id == input_id)
            .with_for_update(skip_locked=True)
        )

    def source(self, source_id: UUID | None) -> Source | None:
        return self.session.get(Source, source_id) if source_id is not None else None

    def connection(self, connection_id: UUID) -> KafkaConnection | None:
        return self.session.get(KafkaConnection, connection_id)

    def normalizer(self, normalizer_id: UUID) -> Normalizer | None:
        return self.session.get(Normalizer, normalizer_id)

    def topic(self, source_id: UUID) -> ManagedTopic | None:
        return self.session.scalar(select(ManagedTopic).where(ManagedTopic.source_id == source_id))

    def lock_source(self, source_id: UUID) -> Source | None:
        return self.session.scalar(
            select(Source)
            .where(Source.id == source_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )

    def _durable_interval(
        self, source_id: UUID, topic_identity: str, partition: int, start: int, end: int
    ) -> bool:
        if start >= end:
            return True
        count = self.session.scalar(
            select(func.count())
            .select_from(ProcessedKafkaRecord)
            .where(
                ProcessedKafkaRecord.source_id == source_id,
                ProcessedKafkaRecord.kafka_topic_identity == topic_identity,
                ProcessedKafkaRecord.kafka_partition == partition,
                ProcessedKafkaRecord.kafka_offset >= start,
                ProcessedKafkaRecord.kafka_offset < end,
            )
        )
        return count == end - start

    def covered(
        self, source_id: UUID, topic_identity: str, partition: int, high: int
    ) -> tuple[bool, bool]:
        gaps = self.session.execute(
            select(KafkaOperationalEvent.offset_start, KafkaOperationalEvent.offset_end)
            .where(
                KafkaOperationalEvent.kind == "retention_gap",
                KafkaOperationalEvent.source_identity == source_id,
                KafkaOperationalEvent.old_topic_identity == topic_identity,
                KafkaOperationalEvent.kafka_partition == partition,
                KafkaOperationalEvent.offset_start < high,
            )
            .order_by(KafkaOperationalEvent.offset_start)
        ).all()
        cursor = 0
        for start, end in gaps:
            if (
                start < cursor
                or end > high
                or not self._durable_interval(source_id, topic_identity, partition, cursor, start)
            ):
                return False, bool(gaps)
            cursor = end
        return self._durable_interval(source_id, topic_identity, partition, cursor, high), bool(
            gaps
        )

    def has_uncertain(self, input_id: UUID) -> bool:
        return (
            self.session.scalar(
                select(ManagedIngestUncertain.delivery_id)
                .where(ManagedIngestUncertain.input_id == input_id)
                .limit(1)
            )
            is not None
        )

    def reconcile_uncertain(self, input_id: UUID, agent_id: UUID, source_id: UUID) -> bool:
        """Clear only markers backed by a durable result for this source and agent."""
        markers = list(
            self.session.scalars(
                select(ManagedIngestUncertain)
                .where(ManagedIngestUncertain.input_id == input_id)
                .with_for_update()
            )
        )
        for marker in markers:
            proof = self.session.scalar(
                select(AgentDelivery.delivery_id)
                .join(
                    ProcessedKafkaRecord,
                    AgentDelivery.processed_record_id == ProcessedKafkaRecord.id,
                )
                .where(
                    AgentDelivery.agent_id == agent_id,
                    AgentDelivery.source_id == source_id,
                    AgentDelivery.delivery_id == marker.delivery_id,
                    ProcessedKafkaRecord.source_id == source_id,
                    # A result from an earlier reuse of this ID cannot prove
                    # that the batch fenced by this particular marker arrived.
                    ProcessedKafkaRecord.backend_received_at >= marker.created_at,
                )
                .limit(1)
            )
            if proof is not None:
                self.session.delete(marker)
        self.session.flush()
        return self.has_uncertain(input_id)

    def has_work_evidence(self, input_id: UUID, source_id: UUID) -> bool:
        return (
            self.has_uncertain(input_id)
            or self.session.scalar(
                select(AgentDelivery.delivery_id)
                .where(AgentDelivery.source_id == source_id)
                .limit(1)
            )
            is not None
            or self.session.scalar(
                select(ProcessedKafkaRecord.id)
                .where(ProcessedKafkaRecord.source_id == source_id)
                .limit(1)
            )
            is not None
        )

    def has_legacy_history(self, connection_id: UUID, topic_name: str) -> bool:
        return (
            self.session.scalar(
                select(ProcessedKafkaRecord.id)
                .where(
                    ProcessedKafkaRecord.connection_identity == connection_id,
                    ProcessedKafkaRecord.kafka_topic == topic_name,
                )
                .limit(1)
            )
            is not None
        )

    def has_unfinished(self, agent_id: UUID) -> bool:
        return (
            self.session.scalar(
                select(ManagedInput.id)
                .where(
                    ManagedInput.agent_id == agent_id,
                    ManagedInput.state.in_(
                        ("active", "activating", "provisioning", "resuming", "stopping", "draining")
                    ),
                )
                .limit(1)
            )
            is not None
        )

    def has_pending_stop(self, agent_id: UUID) -> bool:
        return (
            self.session.scalar(
                select(ManagedCommand.id)
                .where(
                    ManagedCommand.agent_id == agent_id,
                    ManagedCommand.kind == "stop_all_sources",
                    ManagedCommand.state.in_(("pending", "accepted", "waiting")),
                )
                .limit(1)
            )
            is not None
        )

    def lock_agent_topics(self, agent_id: UUID) -> list[ManagedTopic]:
        return list(
            self.session.scalars(
                select(ManagedTopic)
                .where(ManagedTopic.agent_id == agent_id)
                .order_by(ManagedTopic.id)
                .with_for_update()
            )
        )

    def lock_source_topic(self, source_id: UUID) -> ManagedTopic | None:
        return self.session.scalar(
            select(ManagedTopic).where(ManagedTopic.source_id == source_id).with_for_update()
        )

    def commit(self) -> None:
        self.session.commit()


class SqlAlchemyManagedDrainStore:
    def __init__(self, database: Database):
        self.database = database

    @contextmanager
    def open(self):
        with self.database.session_factory() as session:
            yield SqlAlchemyManagedDrainUnit(session)
