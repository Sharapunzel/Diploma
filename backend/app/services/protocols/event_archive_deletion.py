"""Internal preview/confirmation contract for exact ECS-history deletion."""

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol
from uuid import UUID


@dataclass(frozen=True)
class ArchiveDeletionPreview:
    source_identity: UUID
    event_from: datetime
    event_to: datetime
    selection_sha256: str
    event_count: int
    hot_count: int
    archive_only_count: int
    duplicate_count: int
    hot_bytes: int
    archive_uncompressed_bytes: int
    affected_parts: int
    actual_first: datetime | None
    actual_last: datetime | None
    estimated_freed_file_bytes: int


@dataclass(frozen=True)
class ArchiveDeletionResult:
    operation_id: UUID
    status: str
    selected_count: int
    deleted_hot_count: int
    freed_file_bytes: int
    failure_code: str | None


class EventArchiveDeletionService(Protocol):
    def preview(self, source_identity: UUID, start: datetime,
                end: datetime) -> ArchiveDeletionPreview: ...
    def confirm(self, actor_id: UUID, idempotency_key: str,
                preview: ArchiveDeletionPreview) -> ArchiveDeletionResult: ...
    def status(self, actor_id: UUID, idempotency_key: str) -> ArchiveDeletionResult | None: ...
