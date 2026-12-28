from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest

from app.adapters.event_archive_files import (
    MAGIC,
    MAX_FRAME_BYTES,
    ArchiveFileError,
    ArchiveFileStore,
)


def _record(source: UUID, event: UUID, stamp: datetime | None, raw: str = "log") -> dict:
    return {
        "id": str(event), "source_identity": str(source),
        "event_time": stamp.isoformat() if stamp else None,
        "created_at": datetime(2026, 1, 3, tzinfo=UTC).isoformat(),
        "ecs_data": {"@timestamp": stamp.isoformat() if stamp else None},
        "raw": raw,
    }


def test_frames_roundtrip_bounds_and_corruption(tmp_path):
    source = uuid4()
    part_id = uuid4()
    stamp = datetime(2026, 1, 2, tzinfo=UTC)
    store = ArchiveFileStore(tmp_path)
    rows = [_record(source, uuid4(), stamp, "a" * 600000),
            _record(source, uuid4(), stamp, "b" * 600000)]
    part = store.prepare(part_id, source, stamp.date(), rows)
    assert part.event_count == 2
    assert len(part.frames) == 2
    assert all(frame.uncompressed_bytes <= MAX_FRAME_BYTES for frame in part.frames)
    assert [store.read_frame(part.relative_path, part.id, frame, part.file_bytes,
                             44 + 20 * part.event_count)[0]["id"]
            for frame in part.frames] == [row["id"] for row in rows]
    assert part.file_bytes < part.uncompressed_bytes
    path = store.resolve_relative(part.relative_path)
    contents = bytearray(path.read_bytes())
    contents[part.frames[0].file_offset + 42] ^= 1
    path.write_bytes(contents)
    with pytest.raises(ArchiveFileError):
        store.read_frame(part.relative_path, part.id, part.frames[0], part.file_bytes,
                         44 + 20 * part.event_count)
    contents[part.frames[0].file_offset + 42] ^= 1
    contents[-1] ^= 1
    path.write_bytes(contents)
    with pytest.raises(ArchiveFileError, match="archive_index_invalid"):
        store.read_frame(part.relative_path, part.id, part.frames[0], part.file_bytes,
                         44 + 20 * part.event_count)


def test_invalid_time_group_and_path_rejection(tmp_path):
    source = uuid4()
    event = uuid4()
    store = ArchiveFileStore(tmp_path)
    part = store.prepare(uuid4(), source, None, [_record(source, event, None)])
    assert part.event_day is None
    assert store.read_frame(part.relative_path, part.id, part.frames[0], part.file_bytes,
                            44 + 20 * part.event_count)[0]["id"] == str(event)
    with pytest.raises(ArchiveFileError):
        store.resolve_relative("../escape/00000000-0000-0000-0000-000000000000.eca")


def test_cleanup_keeps_catalogued_and_unowned_files_across_days(tmp_path):
    source, part_id = uuid4(), uuid4()
    store = ArchiveFileStore(tmp_path)
    day = datetime(2026, 1, 2, tzinfo=UTC).date()
    known = store.path(source, day, part_id, create=True)
    orphan = store.path(source, None, part_id, create=True)
    temporary = known.with_suffix(".tmp")
    for path in (known, orphan, temporary):
        path.write_bytes(MAGIC + part_id.bytes)
    foreign = store.path(source, day, uuid4(), create=True)
    foreign.write_bytes(MAGIC + part_id.bytes)
    other = store.path(uuid4(), day, part_id, create=True)
    other.write_bytes(MAGIC + part_id.bytes)
    store.cleanup_orphans(source, {known.relative_to(tmp_path.resolve()).as_posix()})
    assert not orphan.exists() and not temporary.exists()
    for path in (known, foreign, other):
        assert path.read_bytes() == MAGIC + part_id.bytes


def test_oversized_event_stays_out_of_archive(tmp_path):
    source = uuid4()
    store = ArchiveFileStore(tmp_path)
    row = _record(source, uuid4(), datetime(2026, 1, 2, tzinfo=UTC),
                  "x" * MAX_FRAME_BYTES)
    with pytest.raises(ArchiveFileError, match="event_too_large"):
        store.prepare(uuid4(), source, datetime(2026, 1, 2, tzinfo=UTC).date(), [row])
    assert not list(tmp_path.rglob("*.eca"))
