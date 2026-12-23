from __future__ import annotations

from uuid import UUID

from sqlalchemy import exists, func, literal_column, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from ...models import (
    InputProbe,
    KafkaCheckpoint,
    KafkaConnection,
    KafkaOperationalEvent,
    ProcessedKafkaRecord,
    Source,
    SourceInterruption,
)
from ..protocols.consumers import ConsumerSourceConfig, DurableTopicHistory


class RetentionGapConflict(RuntimeError):
    """Observed watermark contradicts a previously recorded gap."""


class SqlAlchemyConsumerStateRepository:
    def __init__(self, session: Session) -> None:
        self.session = session

    def has_active_input_probe(self, source_id: UUID) -> bool:
        return self.session.scalar(select(InputProbe.id).where(
            InputProbe.source_identity == source_id,
            InputProbe.is_active.is_(True)).limit(1)) is not None

    def needs_coverage_checkpoint(self, source_id: UUID) -> bool:
        from ...models import ManagedInput

        return (self.has_active_input_probe(source_id) or self.session.scalar(
            select(ManagedInput.id).where(ManagedInput.source_id == source_id).limit(1)
        ) is not None)

    def save_checkpoint(self, source_id: UUID, topic_id: str, partitions: dict, worker_instance: UUID) -> bool:
        source = self.session.scalar(select(Source).where(Source.id == source_id).with_for_update(read=True))
        if (source is None or not source.is_enabled or source.is_archived
                or source.kafka_topic_identity != topic_id):
            return False
        self.session.add(KafkaCheckpoint(source_identity=source_id,
                                         topic_identity=topic_id, partitions=partitions,
                                         worker_instance=worker_instance))
        return True

    def mark_processing_stopped(self, source_id: UUID) -> None:
        source = self.session.scalar(select(Source).where(Source.id == source_id).with_for_update(read=True))
        if source is None:
            return
        existing = self.session.scalar(select(SourceInterruption.id).where(
            SourceInterruption.source_identity == source.id,
            SourceInterruption.kind == "processing_stopped",
            SourceInterruption.ended_at.is_(None)).limit(1))
        if existing is None:
            self.session.add(SourceInterruption(source_identity=source.id, kind="processing_stopped"))

    def mark_processing_resumed(self, source_id: UUID) -> None:
        source = self.session.scalar(select(Source).where(Source.id == source_id).with_for_update(read=True))
        if source is not None:
            self.session.execute(update(SourceInterruption).where(
                SourceInterruption.source_identity == source.id,
                SourceInterruption.kind == "processing_stopped",
                SourceInterruption.ended_at.is_(None),
            ).values(ended_at=func.clock_timestamp()))

    @staticmethod
    def _config(source: Source, connection: KafkaConnection) -> ConsumerSourceConfig:
        return ConsumerSourceConfig(
            source_id=source.id,
            connection_id=connection.id,
            bootstrap_servers=tuple(connection.bootstrap_servers),
            security_protocol=connection.security_protocol,
            topic_name=source.topic_name,
            kafka_topic_identity=source.kafka_topic_identity,
        )

    def list_enabled_sources(self) -> list[ConsumerSourceConfig]:
        rows = self.session.execute(
            select(Source, KafkaConnection)
            .join(KafkaConnection, KafkaConnection.id == Source.connection_id)
            .where(Source.is_enabled.is_(True), Source.is_archived.is_(False))
            .order_by(Source.id)
        )
        return [self._config(source, connection) for source, connection in rows]

    def get_enabled_source(self, source_id: UUID) -> ConsumerSourceConfig | None:
        row = self.session.execute(
            select(Source, KafkaConnection)
            .join(KafkaConnection, KafkaConnection.id == Source.connection_id)
            .where(Source.id == source_id, Source.is_enabled.is_(True), Source.is_archived.is_(False))
        ).one_or_none()
        return None if row is None else self._config(*row)

    def has_durable_history(
        self, connection_id: UUID, topic_name: str, partition: int | None = None,
        topic_id: str | None = None,
    ) -> bool:
        conditions = [
            ProcessedKafkaRecord.connection_identity == connection_id,
            ProcessedKafkaRecord.kafka_topic == topic_name,
        ]
        if partition is not None:
            conditions.append(ProcessedKafkaRecord.kafka_partition == partition)
        if topic_id is not None:
            conditions.append(ProcessedKafkaRecord.kafka_topic_identity == topic_id)
        if self.session.scalar(select(exists().where(*conditions))):
            return True
        gap_conditions = [
            KafkaOperationalEvent.kind == "retention_gap",
            KafkaOperationalEvent.connection_identity == connection_id,
            KafkaOperationalEvent.topic_name == topic_name,
        ]
        if partition is not None:
            gap_conditions.append(KafkaOperationalEvent.kafka_partition == partition)
        if topic_id is not None:
            gap_conditions.append(KafkaOperationalEvent.old_topic_identity == topic_id)
        return bool(self.session.scalar(select(exists().where(*gap_conditions))))

    def known_gap_end(self, connection_id: UUID, topic_id: str, partition: int) -> int | None:
        return self.session.scalar(select(func.max(KafkaOperationalEvent.offset_end)).where(
            KafkaOperationalEvent.kind == "retention_gap",
            KafkaOperationalEvent.connection_identity == connection_id,
            KafkaOperationalEvent.old_topic_identity == topic_id,
            KafkaOperationalEvent.kafka_partition == partition,
        ))

    def has_legacy_history(self, connection_id: UUID, topic_name: str) -> bool:
        return bool(self.session.scalar(select(exists().where(
            ProcessedKafkaRecord.connection_identity == connection_id,
            ProcessedKafkaRecord.kafka_topic == topic_name,
            ProcessedKafkaRecord.kafka_topic_identity.is_(None),
        ))))

    def bind_cluster(self, connection_id: UUID, cluster_id: str) -> bool:
        # History validation must keep the binding stable, but can share the
        # lock held by processing batches on this same connection.
        bound = self.session.scalar(
            select(KafkaConnection.cluster_identity)
            .where(KafkaConnection.id == connection_id, KafkaConnection.cluster_identity.is_not(None))
            .with_for_update(read=True)
        )
        if bound is not None:
            return bound == cluster_id
        # Never upgrade a shared lock on the unbound row. A concurrent first
        # binding may have won while this transaction waited for FOR UPDATE.
        connection = self.session.scalar(
            select(KafkaConnection).where(KafkaConnection.id == connection_id)
            .with_for_update().execution_options(populate_existing=True)
        )
        if connection is None or (connection.cluster_identity is not None and connection.cluster_identity != cluster_id):
            return False
        if connection.cluster_identity is None:
            connection.cluster_identity = cluster_id
            try:
                self.session.commit()
            except IntegrityError:
                self.session.rollback()
                return False
        return True

    def record_retention_gap(
        self, source_id: UUID, topic_id: str, partition: int, start: int, end: int
    ) -> bool:
        source = self.session.scalar(select(Source).where(Source.id == source_id).with_for_update())
        if source is None or source.is_archived or not source.is_enabled or source.kafka_topic_identity != topic_id:
            return False
        connection = self.session.get(KafkaConnection, source.connection_id)
        if connection is None or not connection.cluster_identity:
            return False
        known_end = self.known_gap_end(connection.id, topic_id, partition)
        if known_end is not None and end < known_end:
            raise RetentionGapConflict
        covered = start
        intervals = self.session.execute(
            select(KafkaOperationalEvent.offset_start, KafkaOperationalEvent.offset_end)
            .where(
                KafkaOperationalEvent.kind == "retention_gap",
                KafkaOperationalEvent.source_identity == source_id,
                KafkaOperationalEvent.old_topic_identity == topic_id,
                KafkaOperationalEvent.kafka_partition == partition,
                KafkaOperationalEvent.offset_end > start,
                KafkaOperationalEvent.offset_start < end,
            ).order_by(KafkaOperationalEvent.offset_start)
        )
        for interval_start, interval_end in intervals:
            if interval_start > covered:
                self._add_gap(source, connection, topic_id, partition, covered, interval_start)
            covered = max(covered, interval_end)
        if covered < end:
            self._add_gap(source, connection, topic_id, partition, covered, end)
        self.session.commit()
        return True

    def _add_gap(self, source, connection, topic_id, partition, start, end) -> None:
        self.session.add(KafkaOperationalEvent(
            kind="retention_gap", reason_code="offset_below_low_watermark",
            source_id=source.id, source_identity=source.id, source_name=source.name,
            connection_id=connection.id, connection_identity=connection.id,
            connection_name=connection.name, cluster_identity=connection.cluster_identity,
            topic_name=source.topic_name, old_topic_identity=topic_id,
            kafka_partition=partition, offset_start=start, offset_end=end,
        ))

    def archive_recreated(self, source_id: UUID, old_id: str, new_id: str) -> bool:
        source = self.session.scalar(select(Source).where(Source.id == source_id).with_for_update())
        if (source is None or source.is_archived or source.removal_state is not None
                or source.kafka_topic_identity != old_id):
            return False
        connection = self.session.get(KafkaConnection, source.connection_id)
        if connection is None or not connection.cluster_identity:
            return False
        self.session.add(KafkaOperationalEvent(
            kind="topic_recreated", reason_code="topic_identity_changed",
            source_id=source.id, source_identity=source.id, source_name=source.name,
            connection_id=connection.id, connection_identity=connection.id,
            connection_name=connection.name, cluster_identity=connection.cluster_identity,
            topic_name=source.topic_name, old_topic_identity=old_id,
            new_topic_identity=new_id,
        ))
        source.is_enabled = False
        source.is_archived = True
        self.session.flush()
        return True

    def durable_topic_history(
        self, source_id: UUID, expected_identity: str
    ) -> DurableTopicHistory:
        """Probe all identity classes in one PostgreSQL statement and MVCC snapshot.

        Ordered endpoints keep the index useful even in a generic prepared
        plan, where PostgreSQL cannot estimate selectivity from the actual ID.
        Keep LIMIT 1 constant so that the generic plan knows the row budget.
        """
        record = ProcessedKafkaRecord
        source = record.source_id == source_id
        identity = record.kafka_topic_identity
        first = select(identity).where(source).order_by(identity).limit(literal_column("1"))
        # Compare *outside* the ordered lookup. Equality inside it would let
        # the planner discard the ordering and scan for a rare source.
        own = first.where(identity >= expected_identity).scalar_subquery() == expected_identity
        lower = first.where(identity < expected_identity).scalar_subquery().is_not(None)
        higher = first.where(identity > expected_identity).scalar_subquery().is_not(None)
        # DESC places NULL first. A scalar subquery over no rows returns
        # SQL NULL, while an actual null key returns true.
        missing = (select(identity.is_(None)).where(source).order_by(identity.desc())
                   .limit(literal_column("1")).scalar_subquery())
        own_identity, null_identity, below, above = self.session.execute(
            select(own, missing, lower, higher)
        ).one()
        return DurableTopicHistory(
            bool(own_identity or null_identity or below or above),
            bool(null_identity or below or above),
        )

    def set_topic_identity_if_current(
        self, source_id: UUID, expected: str | None, identity: str
    ) -> bool:
        statement = update(Source).where(
            Source.id == source_id,
            Source.is_enabled.is_(True),
            Source.is_archived.is_(False),
        )
        if expected is None:
            statement = statement.where(Source.kafka_topic_identity.is_(None))
        else:
            statement = statement.where(Source.kafka_topic_identity == expected)
        result = self.session.execute(
            statement.values(kafka_topic_identity=identity)
        )
        return result.rowcount == 1
