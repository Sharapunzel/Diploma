import hashlib
from collections.abc import Sequence
from uuid import UUID, uuid4

from sqlalchemy import bindparam, func, select, text, true, update
from sqlalchemy.dialects.postgresql import ARRAY, insert
from sqlalchemy.orm import Session, aliased

from ...models import (
    AgentDelivery,
    AvailabilityMarker,
    KafkaConnection,
    Normalizer,
    ParsedLog,
    ProcessedKafkaRecord,
    ProcessingError,
    Source,
)
from ..protocols.processing import (
    AgentDeliveryIdentity,
    BatchHistory,
    DeliveryKey,
    KafkaCoordinates,
    PendingProcessingResult,
    ProcessingContext,
)

# Fixed, parameterized statements keep SQLAlchemy from compiling the same
# PostgreSQL ON CONFLICT clauses for every record in a partition.
_CLAIM_POSITION = text("""
    INSERT INTO logs.processed_kafka_records (
        id, connection_id, connection_identity, kafka_topic_identity,
        source_id, normalizer_id, kafka_topic, kafka_partition, kafka_offset,
        result_status, duplicate_of_id, backend_received_at, backend_processed_at
    ) VALUES (
        :id, :connection_id, :connection_identity, :kafka_topic_identity,
        :source_id, :normalizer_id, :kafka_topic, :kafka_partition, :kafka_offset,
        :result_status, :duplicate_of_id, :backend_received_at, :backend_processed_at
    )
    ON CONFLICT (connection_identity, kafka_topic_identity, kafka_partition, kafka_offset)
        WHERE kafka_topic_identity IS NOT NULL DO NOTHING
    RETURNING id
""")
_CLAIM_DELIVERY = text("""
    INSERT INTO logs.agent_deliveries (
        agent_id, source_id, delivery_id, processed_record_id, result_status,
        origin_path, origin_path_hash, origin_offset
    ) VALUES (
        :agent_id, :source_id, :delivery_id, :processed_record_id, :result_status,
        :origin_path, :origin_path_hash, :origin_offset
    )
    ON CONFLICT DO NOTHING
    RETURNING delivery_id
""")

# Core executemany with RETURNING lets SQLAlchemy use insertmanyvalues. The
# returned UUIDs, not the result order, tell us which claims actually won.
_CLAIM_POSITIONS = insert(ProcessedKafkaRecord.__table__).on_conflict_do_nothing(
    index_elements=["connection_identity", "kafka_topic_identity", "kafka_partition", "kafka_offset"],
    index_where=ProcessedKafkaRecord.__table__.c.kafka_topic_identity.is_not(None),
).returning(ProcessedKafkaRecord.__table__.c.id)
_CLAIM_DELIVERIES = insert(AgentDelivery.__table__).on_conflict_do_nothing().returning(
    AgentDelivery.__table__.c.processed_record_id
)


def _delivery_history_query():
    # Pair each complete key with at most one receipt. A tuple IN can scan all
    # deliveries of a new source when PostgreSQL only knows the older sources.
    keys = func.unnest(
        bindparam("agents", type_=ARRAY(AgentDelivery.agent_id.type)),
        bindparam("sources", type_=ARRAY(AgentDelivery.source_id.type)),
        bindparam("deliveries", type_=ARRAY(AgentDelivery.delivery_id.type)),
    ).table_valued("agent", "source", "delivery").render_derived()
    receipt = aliased(AgentDelivery, select(
        AgentDelivery.agent_id, AgentDelivery.source_id, AgentDelivery.delivery_id,
        AgentDelivery.processed_record_id, AgentDelivery.result_status,
    ).where(
        AgentDelivery.agent_id == keys.c.agent,
        AgentDelivery.source_id == keys.c.source,
        AgentDelivery.delivery_id == keys.c.delivery,
    ).correlate(keys).limit(1).lateral())
    return select(
        receipt.agent_id, receipt.source_id, receipt.delivery_id,
        receipt.processed_record_id, receipt.result_status,
    ).select_from(keys).join(receipt, true())


_DELIVERY_HISTORY = _delivery_history_query()

# These keys are already known before the position claim takes the source
# version lock. Only warm the three indexes used later in this transaction.
# The result is deliberately ignored: the INSERTs still decide every claim.
_PREFETCH_KEYS = text("""
    SELECT
        (SELECT count(*) FROM logs.agent_deliveries
         WHERE processed_record_id = ANY(CAST(:deliveries AS uuid[]))),
        (SELECT count(*) FROM logs.parsed_logs
         WHERE processed_record_id = ANY(CAST(:events AS uuid[]))),
        (SELECT count(*) FROM logs.parsed_logs
         WHERE deduplication_key = ANY(CAST(:keys AS text[])))
""")


class SqlAlchemyProcessingRepository:
    def __init__(self, session: Session) -> None:
        self.session = session

    def find_batch_history(
        self, first: KafkaCoordinates, last_offset: int, deliveries: set[DeliveryKey],
    ) -> BatchHistory:
        offsets = self.session.scalars(
            select(ProcessedKafkaRecord.kafka_offset).where(
                ProcessedKafkaRecord.connection_identity == first.connection_id,
                ProcessedKafkaRecord.kafka_topic_identity == first.kafka_topic_identity,
                ProcessedKafkaRecord.kafka_partition == first.partition,
                ProcessedKafkaRecord.kafka_offset.between(first.offset, last_offset),
            )
        )
        history = BatchHistory(set(offsets), dict.fromkeys(deliveries))
        if deliveries:
            agents, sources, ids = zip(*deliveries, strict=True)
            rows = self.session.execute(_DELIVERY_HISTORY, {
                "agents": list(agents), "sources": list(sources), "deliveries": list(ids),
            })
            for agent, source, delivery, record, status in rows:
                history.deliveries[agent, source, delivery] = (record, status)
        return history

    def find_result(self, coordinates: KafkaCoordinates) -> str | None:
        return self.session.scalar(
            select(ProcessedKafkaRecord.result_status).where(
                ProcessedKafkaRecord.connection_identity == coordinates.connection_id,
                ProcessedKafkaRecord.kafka_topic_identity == coordinates.kafka_topic_identity,
                ProcessedKafkaRecord.kafka_partition == coordinates.partition,
                ProcessedKafkaRecord.kafka_offset == coordinates.offset,
            )
        )

    def find_delivery(self, identity: AgentDeliveryIdentity) -> tuple[UUID, str] | None:
        return self.session.execute(
            select(AgentDelivery.processed_record_id, AgentDelivery.result_status).where(
                AgentDelivery.agent_id == identity.agent_id,
                AgentDelivery.source_id == identity.source_id,
                AgentDelivery.delivery_id == identity.delivery_id,
            )
        ).one_or_none()

    def resolve_context(self, source_id: UUID) -> ProcessingContext | None:
        connection_id = self.session.scalar(
            select(Source.connection_id).where(Source.id == source_id)
        )
        if connection_id is None:
            return None
        # Match source-management lock order: connection -> source -> normalizer.
        connection = self.session.scalar(
            select(KafkaConnection)
            .where(KafkaConnection.id == connection_id)
            .with_for_update(read=True)
        )
        if connection is None:
            return None
        source = self.session.scalar(
            select(Source).where(Source.id == source_id).with_for_update(read=True)
        )
        if (
            source is None
            or source.connection_id != connection_id
            or not source.is_enabled
            or source.is_archived
            or source.normalizer_id is None
        ):
            return None
        normalizer = self.session.scalar(
            select(Normalizer)
            .where(Normalizer.id == source.normalizer_id)
            .with_for_update(read=True)
        )
        if normalizer is None:
            return None
        return ProcessingContext(
            connection_id=connection.id,
            connection_name=connection.name,
            source_id=source.id,
            source_name=source.name,
            topic=source.topic_name,
            kafka_topic_identity=source.kafka_topic_identity,
            normalizer_id=normalizer.id,
            normalizer_name=normalizer.name,
            normalizer_version=normalizer.version,
            rule=normalizer.rule,
        )

    @staticmethod
    def _position_values(record: ProcessedKafkaRecord) -> dict:
        return {
            "id": record.id, "connection_id": record.connection_id,
            "connection_identity": record.connection_identity,
            "kafka_topic_identity": record.kafka_topic_identity,
            "source_id": record.source_id, "normalizer_id": record.normalizer_id,
            "kafka_topic": record.kafka_topic, "kafka_partition": record.kafka_partition,
            "kafka_offset": record.kafka_offset, "result_status": record.result_status,
            "duplicate_of_id": record.duplicate_of_id,
            "backend_received_at": record.backend_received_at,
            "backend_processed_at": record.backend_processed_at,
        }

    def _claim(self, record: ProcessedKafkaRecord) -> bool:
        # Textual statements do not trigger the ORM's normal autoflush.
        if self.session.autoflush:
            self.session.flush()
        result = self.session.execute(_CLAIM_POSITION, self._position_values(record))
        return result.scalar_one_or_none() is not None

    def store_duplicate(self, record: ProcessedKafkaRecord) -> bool:
        return self._claim(record)

    @staticmethod
    def _delivery_values(record: ProcessedKafkaRecord, identity: AgentDeliveryIdentity) -> dict:
        return {
            "agent_id": identity.agent_id, "source_id": identity.source_id,
            "delivery_id": identity.delivery_id, "processed_record_id": record.id,
            "result_status": record.result_status, "origin_path": identity.origin_path,
            "origin_path_hash": hashlib.sha256(identity.origin_path.encode("utf-8")).hexdigest()
            if identity.origin_path else None,
            "origin_offset": identity.origin_offset,
        }

    def _claim_delivery(self, record: ProcessedKafkaRecord,
                        identity: AgentDeliveryIdentity) -> bool:
        inserted = self.session.execute(
            _CLAIM_DELIVERY, self._delivery_values(record, identity),
        ).scalar_one_or_none()
        if inserted is not None:
            return True
        self._mark_duplicate(record, identity)
        return False

    def _mark_duplicate(self, record: ProcessedKafkaRecord, identity: AgentDeliveryIdentity) -> None:
        prior = self.find_delivery(identity)
        if prior is None:
            raise RuntimeError("delivery identity conflict without durable result")
        self.session.execute(
            update(ProcessedKafkaRecord).where(ProcessedKafkaRecord.id == record.id).values(
                duplicate_of_id=prior[0], result_status=prior[1],
            )
        )

    def store_new_results(self, items: Sequence[PendingProcessingResult]) -> set[UUID]:
        """Claim each position first, then its optional delivery, in the caller's transaction."""
        if self.session.autoflush:
            self.session.flush()
        if len(items) > 1:
            self.session.execute(_PREFETCH_KEYS, {
                "deliveries": [item.record.id for item in items if item.delivery is not None],
                "events": [item.record.id for item in items if isinstance(item.result, ParsedLog)],
                "keys": [item.result.deduplication_key for item in items if isinstance(item.result, ParsedLog)],
            }).one()
        stored = set(self.session.scalars(
            _CLAIM_POSITIONS, [self._position_values(item.record) for item in items],
        ))
        # Losing a position must not consume a new delivery ID.
        deliveries = [
            self._delivery_values(item.record, item.delivery) for item in items
            if item.record.id in stored and item.delivery is not None
        ]
        claimed = set(self.session.scalars(_CLAIM_DELIVERIES, deliveries)) if deliveries else set()
        events = []
        errors = []
        for item in items:
            record, result = item.record, item.result
            if record.id not in stored:
                continue
            if item.delivery is not None and record.id not in claimed:
                # Another transaction won this ID after our history lookup.
                self._mark_duplicate(record, item.delivery)
                stored.remove(record.id)
                continue
            values = {
                "processed_record_id": record.id,
                "connection_id": result.connection_id, "connection_name": result.connection_name,
                "source_id": result.source_id, "source_identity": result.source_identity,
                "source_name": result.source_name, "normalizer_id": result.normalizer_id,
                "normalizer_name": result.normalizer_name,
                "normalizer_version": result.normalizer_version,
                "kafka_topic": result.kafka_topic, "kafka_partition": result.kafka_partition,
                "kafka_offset": result.kafka_offset,
                "fluent_bit_collected_at": result.fluent_bit_collected_at,
                "backend_received_at": result.backend_received_at,
                "backend_processed_at": result.backend_processed_at,
            }
            if isinstance(result, ParsedLog):
                events.append({
                    **values, "deduplication_key": result.deduplication_key,
                    "raw": result.raw, "ecs_data": result.ecs_data,
                    "normalization_status": result.normalization_status,
                    "normalization_diagnostics": result.normalization_diagnostics,
                })
            else:
                errors.append({
                    **values, "raw_payload": result.raw_payload,
                    "stage": result.stage, "diagnostics": result.diagnostics,
                })
        # Core RETURNING avoids per-row ORM flushes. PostgreSQL generates the
        # event IDs and timestamps. Match each marker to its actual event row.
        if errors:
            table = ProcessingError.__table__
            saved = set(self.session.scalars(
                table.insert().returning(table.c.processed_record_id), errors,
            ))
            if saved != {row["processed_record_id"] for row in errors}:
                raise RuntimeError("processing error batch incomplete")
        if events:
            table = ParsedLog.__table__
            saved_events = self.session.execute(
                table.insert().returning(table.c.id, table.c.source_id, table.c.processed_record_id),
                events,
            ).all()
            if {row.processed_record_id for row in saved_events} != {
                row["processed_record_id"] for row in events
            }:
                raise RuntimeError("event batch incomplete")
            markers = [
                {"source_identity": row.source_id, "kind": "event", "event_id": row.id}
                for row in saved_events
            ]
            table = AvailabilityMarker.__table__
            saved_markers = set(self.session.scalars(
                table.insert().returning(table.c.event_id), markers,
            ))
            if saved_markers != {row.id for row in saved_events}:
                raise RuntimeError("event marker batch incomplete")
        return stored

    def store_event(self, record: ProcessedKafkaRecord, event: ParsedLog,
                    delivery: AgentDeliveryIdentity | None = None) -> bool:
        if not self._claim(record):
            return False
        if delivery is not None and not self._claim_delivery(record, delivery):
            return False
        event.processed_record_id = record.id
        self.session.add(event)
        self.session.flush()
        self.session.add(AvailabilityMarker(
            id=uuid4(), source_identity=event.source_id, kind="event", event_id=event.id,
        ))
        self.session.flush()
        return True

    def store_error(
        self, record: ProcessedKafkaRecord, error: ProcessingError,
        delivery: AgentDeliveryIdentity | None = None,
    ) -> bool:
        if not self._claim(record):
            return False
        if delivery is not None and not self._claim_delivery(record, delivery):
            return False
        error.processed_record_id = record.id
        self.session.add(error)
        self.session.flush()
        return True
