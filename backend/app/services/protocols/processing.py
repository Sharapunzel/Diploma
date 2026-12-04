from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, Protocol
from uuid import UUID

from ...repositories.protocols.processing import AgentDeliveryIdentity, KafkaCoordinates

ProcessingOutcome = Literal[
    "stored_complete", "stored_partial", "stored_failed", "already_processed"
]


@dataclass(frozen=True)
class ProcessMessageResult:
    outcome: ProcessingOutcome
    processed_record_id: UUID | None = None


@dataclass(frozen=True)
class ProcessingInput:
    coordinates: KafkaCoordinates
    payload: bytes | None
    received_at: datetime
    rejected_size: int | None = None
    delivery: AgentDeliveryIdentity | None = None


class DurableProcessingService(Protocol):
    def process(
        self,
        source_id: UUID,
        coordinates: KafkaCoordinates,
        payload: bytes | None,
        received_at: datetime,
        rejected_size: int | None = None,
        delivery: AgentDeliveryIdentity | None = None,
    ) -> ProcessMessageResult: ...

    def process_batch(
        self, source_id: UUID, records: Sequence[ProcessingInput]
    ) -> tuple[ProcessMessageResult, ...]: ...
