"""Shared immutable values at the archive file and SQL catalog boundary."""

from dataclasses import dataclass
from datetime import date, datetime
from uuid import UUID

MAX_FRAME_BYTES = 1024 * 1024
MAX_PART_BYTES = 64 * 1024 * 1024


class ArchiveFileError(Exception):
    """The archive root, file, frame, or format cannot be trusted."""


@dataclass(frozen=True)
class FrameInfo:
    ordinal: int
    file_offset: int
    compressed_bytes: int
    uncompressed_bytes: int
    event_count: int
    raw_sha256: str
    min_event_time: datetime | None
    max_event_time: datetime | None


@dataclass(frozen=True)
class PreparedPart:
    id: UUID
    source_identity: UUID
    event_day: date | None
    relative_path: str
    frames: tuple[FrameInfo, ...]
    locators: tuple[tuple[UUID, int, datetime | None, datetime, int], ...]
    event_count: int
    min_event_time: datetime | None
    max_event_time: datetime | None
    uncompressed_bytes: int
    file_bytes: int
    file_sha256: str
