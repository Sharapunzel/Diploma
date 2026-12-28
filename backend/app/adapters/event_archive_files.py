"""Immutable Zstandard frames for normalized ECS events (storage format v1)."""

from __future__ import annotations

import hashlib
import json
import os
import struct
from collections.abc import Callable
from datetime import date, datetime
from pathlib import Path
from uuid import UUID

import zstandard

from ..event_archive_types import (
    MAX_FRAME_BYTES,
    MAX_PART_BYTES,
    ArchiveFileError,
    FrameInfo,
    PreparedPart,
)

MAGIC = b"ECARCH01"
INDEX_MAGIC = b"ECIDX001"
HEADER_SIZE = 24
FRAME_HEADER = struct.Struct(">II32s")
FORMAT_VERSION = 1
COMPRESSION_LEVEL = 1


class ArchiveFileStore:
    def __init__(self, root: Path, fault: Callable[[str], None] | None = None):
        if not root.is_absolute() or not root.exists() or not root.is_dir() or root.is_symlink():
            raise ArchiveFileError("archive_root_unavailable")
        self.root = root.resolve(strict=True)
        self.fault = fault or (lambda _: None)

    def _directory(self, source_identity: UUID, event_day: date | None, create: bool) -> Path:
        # UUID/date values are parsed types, never user-controlled path segments.
        source_path = self.root / str(source_identity)
        path = source_path / (event_day.isoformat() if event_day else "invalid")
        try:
            if source_path.is_symlink() or path.is_symlink():
                raise ArchiveFileError("archive_path_invalid")
            if create:
                source_path.mkdir(exist_ok=True)
            source_path.resolve(strict=True).relative_to(self.root)
            if create:
                path.mkdir(exist_ok=True)
            resolved = path.resolve(strict=True)
            resolved.relative_to(self.root)
        except (OSError, ValueError) as error:
            raise ArchiveFileError("archive_path_invalid") from error
        if path.is_symlink() or source_path.is_symlink():
            raise ArchiveFileError("archive_path_invalid")
        return path

    def path(self, source_identity: UUID, event_day: date | None, part_id: UUID, *, create=False) -> Path:
        directory = self._directory(source_identity, event_day, create)
        return directory / f"{part_id}.eca"

    def resolve_relative(self, relative_path: str, *, allow_missing: bool = False) -> Path:
        segments = Path(relative_path).parts
        if len(segments) != 3 or segments[1] != "invalid" and not _valid_day(segments[1]):
            raise ArchiveFileError("archive_path_invalid")
        try:
            source_identity = UUID(segments[0])
            part_id = UUID(Path(segments[2]).stem)
        except ValueError as error:
            raise ArchiveFileError("archive_path_invalid") from error
        if segments[2] != f"{part_id}.eca":
            raise ArchiveFileError("archive_path_invalid")
        day = None if segments[1] == "invalid" else date.fromisoformat(segments[1])
        path = self.path(source_identity, day, part_id)
        if allow_missing and not path.exists() and not path.is_symlink():
            return path
        try:
            path.resolve(strict=True).relative_to(self.root)
        except (OSError, ValueError) as error:
            raise ArchiveFileError("archive_path_invalid") from error
        if path.is_symlink():
            raise ArchiveFileError("archive_path_invalid")
        return path

    @staticmethod
    def _line(record: dict) -> bytes:
        return json.dumps(record, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")

    def line_bytes(self, record: dict) -> bytes:
        return self._line(record)

    def remove_part(self, relative_path: str, *, missing_ok: bool = False) -> None:
        self.resolve_relative(relative_path, allow_missing=missing_ok).unlink(missing_ok=missing_ok)

    def verify_part(self, relative_path: str, part_id: UUID, frames: tuple[FrameInfo, ...],
                    expected_sha256: str, expected_bytes: int) -> None:
        path = self.resolve_relative(relative_path)
        if path.stat().st_size != expected_bytes:
            raise ArchiveFileError("archive_size_invalid")
        self.verify_file(path, part_id, frames, expected_sha256)

    def cleanup_orphans(self, source_identity: UUID, known_paths: set[str]) -> None:
        source_directory = self.root / str(source_identity)
        if not source_directory.exists():
            return
        if source_directory.is_symlink() or source_directory.resolve(strict=True).parent != self.root:
            raise ArchiveFileError("archive_path_invalid")
        for day_directory in source_directory.iterdir():
            if day_directory.is_symlink() or not day_directory.is_dir():
                raise ArchiveFileError("archive_path_invalid")
            prefix = f"{source_identity}/{day_directory.name}/"
            for candidate in day_directory.iterdir():
                # A catalogued final file is never a cleanup target. Avoid
                # stat and UUID parsing for it, without trusting the name of
                # any file we might open or remove.
                if candidate.name.endswith(".eca") and prefix + candidate.name in known_paths:
                    continue
                if candidate.is_symlink() or candidate.suffix not in {".tmp", ".eca"}:
                    continue
                try:
                    UUID(candidate.stem)
                    relative = str(candidate.relative_to(self.root)).replace("\\", "/")
                    if candidate.suffix == ".tmp" or relative not in known_paths:
                        with candidate.open("rb") as handle:
                            owned = handle.read(24) == MAGIC + UUID(candidate.stem).bytes
                        if owned:
                            candidate.unlink()
                except ValueError:
                    continue

    def prepare(self, part_id: UUID, source_identity: UUID, event_day: date | None,
                records: list[dict]) -> PreparedPart:
        if not records:
            raise ArchiveFileError("empty_part")
        final_path = self.path(source_identity, event_day, part_id, create=True)
        temp_path = final_path.with_suffix(".tmp")
        frames: list[FrameInfo] = []
        locators: list[tuple[UUID, int, datetime | None, datetime, int]] = []
        total_raw = 0
        file_hash = hashlib.sha256()
        compressor = zstandard.ZstdCompressor(level=COMPRESSION_LEVEL)
        try:
            with temp_path.open("xb") as handle:
                header = MAGIC + part_id.bytes
                handle.write(header)
                file_hash.update(header)
                frame_lines: list[bytes] = []
                frame_rows: list[tuple[UUID, datetime | None, datetime, int]] = []
                frame_bytes = 0

                def flush_frame() -> None:
                    nonlocal frame_bytes, total_raw
                    if not frame_lines:
                        return
                    payload = b"\n".join(frame_lines)
                    compressed = compressor.compress(payload)
                    digest = hashlib.sha256(payload).digest()
                    offset = handle.tell()
                    frame_header = FRAME_HEADER.pack(len(compressed), len(payload), digest)
                    handle.write(frame_header)
                    handle.write(compressed)
                    file_hash.update(frame_header)
                    file_hash.update(compressed)
                    times = [row[1] for row in frame_rows if row[1] is not None]
                    ordinal = len(frames)
                    frames.append(FrameInfo(ordinal, offset, len(compressed), len(payload),
                                            len(frame_rows), digest.hex(),
                                            min(times) if times else None,
                                            max(times) if times else None))
                    locators.extend((event_id, ordinal, event_time, created_at, size)
                                    for event_id, event_time, created_at, size in frame_rows)
                    total_raw += len(payload)
                    frame_lines.clear()
                    frame_rows.clear()
                    frame_bytes = 0

                for record in records:
                    if UUID(record["source_identity"]) != source_identity:
                        raise ArchiveFileError("source_mismatch")
                    event_id = UUID(record["id"])
                    event_time = datetime.fromisoformat(record["event_time"]) if record["event_time"] else None
                    if (event_time.date() if event_time else None) != event_day:
                        raise ArchiveFileError("day_mismatch")
                    created_at = datetime.fromisoformat(record["created_at"])
                    line = self._line(record)
                    if len(line) > MAX_FRAME_BYTES:
                        raise ArchiveFileError("event_too_large")
                    if frame_bytes and frame_bytes + 1 + len(line) > MAX_FRAME_BYTES:
                        flush_frame()
                    if total_raw + frame_bytes + len(line) + (1 if frame_lines else 0) > MAX_PART_BYTES:
                        raise ArchiveFileError("part_too_large")
                    frame_lines.append(line)
                    frame_rows.append((event_id, event_time, created_at, len(line)))
                    frame_bytes += len(line) + (1 if frame_bytes else 0)
                flush_frame()
                index_body = INDEX_MAGIC + struct.pack(">I", len(locators)) + b"".join(
                    event_id.bytes + struct.pack(">I", ordinal)
                    for event_id, ordinal, _, _, _ in locators
                )
                index = index_body + hashlib.sha256(index_body).digest()
                handle.write(index)
                file_hash.update(index)
                handle.flush()
                self.fault("before_file_fsync")
                os.fsync(handle.fileno())
                self.fault("after_file_fsync")
            # A second pass verifies the complete file before its name becomes visible.
            self.verify_file(temp_path, part_id, tuple(frames), file_hash.hexdigest(),
                             tuple(locators))
            self.fault("before_file_rename")
            os.replace(temp_path, final_path)
            _sync_directory(final_path.parent)
            self.fault("after_file_rename")
            times = [row[2] for row in locators if row[2] is not None]
            return PreparedPart(part_id, source_identity, event_day,
                                str(final_path.relative_to(self.root)).replace("\\", "/"),
                                tuple(frames), tuple(locators), len(records),
                                min(times) if times else None, max(times) if times else None,
                                total_raw, final_path.stat().st_size, file_hash.hexdigest())
        except Exception:
            if temp_path.exists():
                temp_path.unlink()
            raise

    def verify_file(self, path: Path, part_id: UUID, frames: tuple[FrameInfo, ...],
                    expected_sha256: str,
                    locators: tuple[tuple[UUID, int, datetime | None, datetime, int], ...] | None = None) -> None:
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            if handle.read(HEADER_SIZE) != MAGIC + part_id.bytes:
                raise ArchiveFileError("archive_header_invalid")
            handle.seek(0)
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
        if digest.hexdigest() != expected_sha256:
            raise ArchiveFileError("archive_checksum_invalid")
        for frame in frames:
            self.read_frame_at(path, part_id, frame)
        if locators is not None:
            end = frames[-1].file_offset + FRAME_HEADER.size + frames[-1].compressed_bytes
            with path.open("rb") as handle:
                handle.seek(end)
                index = handle.read()
            body = INDEX_MAGIC + struct.pack(">I", len(locators)) + b"".join(
                event_id.bytes + struct.pack(">I", ordinal)
                for event_id, ordinal, _, _, _ in locators
            )
            expected = body + hashlib.sha256(body).digest()
            if index != expected:
                raise ArchiveFileError("archive_index_invalid")

    def read_frame(self, relative_path: str, part_id: UUID, frame: FrameInfo,
                   expected_file_bytes: int, expected_index_bytes: int) -> list[dict]:
        path = self.resolve_relative(relative_path)
        try:
            if path.stat().st_size != expected_file_bytes:
                raise ArchiveFileError("archive_size_invalid")
            index = self._read_index(path, expected_file_bytes, expected_index_bytes)
            records = self.read_frame_at(path, part_id, frame)
            if any(index.get(UUID(row["id"])) != frame.ordinal for row in records):
                raise ArchiveFileError("archive_index_mismatch")
            return records
        except OSError as error:
            raise ArchiveFileError("archive_file_unavailable") from error

    @staticmethod
    def _read_index(path: Path, file_bytes: int, index_bytes: int) -> dict[UUID, int]:
        if not 44 <= index_bytes <= file_bytes - HEADER_SIZE:
            raise ArchiveFileError("archive_index_bounds_invalid")
        with path.open("rb") as handle:
            handle.seek(file_bytes - index_bytes)
            index = handle.read(index_bytes)
        body, digest = index[:-32], index[-32:]
        if (len(body) < 12 or body[:8] != INDEX_MAGIC
                or len(body) != 12 + 20 * struct.unpack(">I", body[8:12])[0]
                or hashlib.sha256(body).digest() != digest):
            raise ArchiveFileError("archive_index_invalid")
        entries = [(UUID(bytes=body[offset:offset + 16]),
                    struct.unpack(">I", body[offset + 16:offset + 20])[0])
                   for offset in range(12, len(body), 20)]
        if len({item[0] for item in entries}) != len(entries):
            raise ArchiveFileError("archive_index_duplicate")
        return dict(entries)

    @staticmethod
    def read_frame_at(path: Path, part_id: UUID, frame: FrameInfo) -> list[dict]:
        if not 0 < frame.uncompressed_bytes <= MAX_FRAME_BYTES or frame.file_offset < HEADER_SIZE:
            raise ArchiveFileError("archive_frame_bounds_invalid")
        with path.open("rb") as handle:
            if handle.read(HEADER_SIZE) != MAGIC + part_id.bytes:
                raise ArchiveFileError("archive_header_invalid")
            handle.seek(frame.file_offset)
            metadata = handle.read(FRAME_HEADER.size)
            if len(metadata) != FRAME_HEADER.size:
                raise ArchiveFileError("archive_frame_truncated")
            compressed_length, raw_length, digest = FRAME_HEADER.unpack(metadata)
            if (compressed_length != frame.compressed_bytes or raw_length != frame.uncompressed_bytes
                    or digest.hex() != frame.raw_sha256 or compressed_length <= 0):
                raise ArchiveFileError("archive_frame_catalog_mismatch")
            compressed = handle.read(compressed_length)
            if len(compressed) != compressed_length:
                raise ArchiveFileError("archive_frame_truncated")
        try:
            raw = zstandard.ZstdDecompressor().decompress(
                compressed, max_output_size=frame.uncompressed_bytes
            )
        except zstandard.ZstdError as error:
            raise ArchiveFileError("archive_frame_corrupt") from error
        if len(raw) != frame.uncompressed_bytes or hashlib.sha256(raw).digest() != digest:
            raise ArchiveFileError("archive_frame_checksum_invalid")
        try:
            records = [json.loads(line) for line in raw.split(b"\n")]
        except (ValueError, UnicodeError) as error:
            raise ArchiveFileError("archive_frame_json_invalid") from error
        if len(records) != frame.event_count or any(not isinstance(item, dict) for item in records):
            raise ArchiveFileError("archive_frame_count_invalid")
        return records


def _valid_day(value: str) -> bool:
    try:
        return date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def _sync_directory(path: Path) -> None:
    if os.name == "nt":
        # The production archive runs on Linux; Windows development still fsyncs files.
        return
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
