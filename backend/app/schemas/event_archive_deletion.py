"""HTTP contract for explicit deletion of own ECS history."""

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator


class ArchiveRangeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_from: datetime
    event_to: datetime

    @model_validator(mode="after")
    def valid_range(self):
        if (self.event_from.tzinfo is None or self.event_from.utcoffset() is None
                or self.event_to.tzinfo is None or self.event_to.utcoffset() is None
                or self.event_to <= self.event_from):
            raise ValueError("event range requires ordered timezone-aware boundaries")
        return self


class ArchiveConfirmRequest(ArchiveRangeRequest):
    selection_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class ArchivePreviewResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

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


class ArchiveOperationResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    operation_id: UUID
    source_identity: UUID
    status: str
    selected_count: int
    deleted_hot_count: int
    freed_file_bytes: int
    failure_code: str | None
