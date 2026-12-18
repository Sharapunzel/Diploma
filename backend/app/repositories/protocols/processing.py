from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, Protocol
from uuid import UUID

from ...models import ParsedLog, ProcessedKafkaRecord, ProcessingError

StoredResultStatus = Literal["complete", "partial", "failed"]
DeliveryKey = tuple[UUID, UUID, UUID]


@dataclass(frozen=True)
class KafkaCoordinates:
    connection_id: UUID
    topic: str
    partition: int
    offset: int
    kafka_topic_identity: str | None = None


@dataclass(frozen=True)
class AgentDeliveryIdentity:
    agent_id: UUID
    source_id: UUID
    delivery_id: UUID
    origin_path: str | None = None
    origin_offset: int | None = None

    @property
    def key(self) -> DeliveryKey:
        return self.agent_id, self.source_id, self.delivery_id


@dataclass
class BatchHistory:
    offsets: set[int]
    deliveries: dict[DeliveryKey, tuple[UUID, StoredResultStatus] | None]


@dataclass(frozen=True)
class PendingProcessingResult:
    record: ProcessedKafkaRecord
    result: ParsedLog | ProcessingError
    delivery: AgentDeliveryIdentity | None


@dataclass(frozen=True)
class ProcessingContext:
    connection_id: UUID
    connection_name: str
    source_id: UUID
    source_name: str
    topic: str
    kafka_topic_identity: str | None
    normalizer_id: UUID
    normalizer_name: str
    normalizer_version: int
    rule: dict[str, Any]


class ProcessingRepository(Protocol):
    def find_batch_history(
        self, first: KafkaCoordinates, last_offset: int, deliveries: set[DeliveryKey],
    ) -> BatchHistory: ...
    def find_result(self, coordinates: KafkaCoordinates) -> StoredResultStatus | None: ...
    def find_delivery(self, identity: AgentDeliveryIdentity) -> tuple[UUID, StoredResultStatus] | None: ...
    def store_duplicate(self, record: ProcessedKafkaRecord) -> bool: ...
    def store_new_results(self, items: Sequence[PendingProcessingResult]) -> set[UUID]: ...
    def resolve_context(self, source_id: UUID) -> ProcessingContext | None: ...
    def store_event(self, record: ProcessedKafkaRecord, event: ParsedLog,
                    delivery: AgentDeliveryIdentity | None = None) -> bool: ...
    def store_error(
        self, record: ProcessedKafkaRecord, error: ProcessingError,
        delivery: AgentDeliveryIdentity | None = None,
    ) -> bool: ...


class ProcessingClock(Protocol):
    def __call__(self) -> datetime: ...
