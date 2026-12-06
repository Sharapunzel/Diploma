"""Bounded, durable observation of files present before the first work Tail start."""

from __future__ import annotations

import glob
import hashlib
import itertools
import os
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .fluent_config import SourceSpec

MAX_INITIAL_FILES = 32
MAX_ENUMERATION_SECONDS = 2.0
MAX_TAIL_LINE_BYTES = 2 * 1024 * 1024
MAX_INITIAL_SCAN_BYTES = 16 * 1024 * 1024


def _last_record_start(handle, size: int) -> int | None:
    """Tail Offset_Key is the start byte of a line, not its end byte."""
    if size == 0:
        return 0
    length = min(size, MAX_TAIL_LINE_BYTES + 2)
    handle.seek(size - length)
    suffix = handle.read(length)
    if not suffix.endswith(b"\n"):
        return None
    before_last_newline = suffix[:-1]
    prior = before_last_newline.rfind(b"\n")
    if prior < 0 and length < size:
        return None
    last_line = before_last_newline[prior + 1:].rstrip(b"\r")
    if not last_line:
        return None
    return size - length + prior + 1


def _record_coordinates(handle, size: int, started: float) -> tuple[int, str, str]:
    handle.seek(0)
    remaining = size
    count = 0
    position = 0
    line_start = 0
    digest = bytes(32)
    contents = hashlib.sha256()
    while remaining:
        if time.monotonic() - started > MAX_ENUMERATION_SECONDS:
            raise TimeoutError("initial scan timed out")
        chunk = handle.read(min(65536, remaining))
        if not chunk:
            raise OSError("initial file changed during scan")
        contents.update(chunk)
        cursor = 0
        while (newline := chunk.find(b"\n", cursor)) >= 0:
            digest = hashlib.sha256(digest + line_start.to_bytes(8, "big")).digest()
            count += 1
            line_start = position + newline + 1
            cursor = newline + 1
        position += len(chunk)
        remaining -= len(chunk)
    return count, digest.hex(), contents.hexdigest()


def initial_files(spec: SourceSpec) -> dict[str, Any]:
    if spec.kind not in {"file", "glob"} or not spec.read_from_head:
        return {"applicability": "not_applicable", "state": "not_applicable"}
    started = time.monotonic()
    try:
        paths = ([spec.selector] if spec.kind == "file" else list(
            itertools.islice(glob.iglob(spec.selector), MAX_INITIAL_FILES + 1)))
        if time.monotonic() - started > MAX_ENUMERATION_SECONDS:
            return {"applicability": "applicable", "state": "unknown",
                    "reason": "enumeration_timeout"}
        if len(paths) > MAX_INITIAL_FILES:
            return {"applicability": "applicable", "state": "unknown",
                    "reason": "file_limit_exceeded"}
        if not paths:
            return {"applicability": "applicable", "state": "unknown",
                    "reason": "no_matching_files"}
        files: list[dict[str, Any]] = []
        scanned_bytes = 0
        for name in paths:
            if time.monotonic() - started > MAX_ENUMERATION_SECONDS:
                return {"applicability": "applicable", "state": "unknown",
                        "reason": "enumeration_timeout"}
            path = Path(name)
            with path.open("rb") as handle:
                metadata = os.fstat(handle.fileno())
                if scanned_bytes + metadata.st_size > MAX_INITIAL_SCAN_BYTES:
                    return {"applicability": "applicable", "state": "unknown",
                            "reason": "initial_bytes_limit"}
                record_count, offsets_digest, content_digest = _record_coordinates(
                    handle, metadata.st_size, started)
                last_record_start = _last_record_start(handle, metadata.st_size)
                after = os.fstat(handle.fileno())
                if (metadata.st_dev != after.st_dev or metadata.st_ino != after.st_ino
                        or after.st_size < metadata.st_size):
                    return {"applicability": "applicable", "state": "unknown",
                            "reason": "file_changed_during_snapshot"}
            scanned_bytes += metadata.st_size
            if time.monotonic() - started > MAX_ENUMERATION_SECONDS:
                return {"applicability": "applicable", "state": "unknown",
                        "reason": "enumeration_timeout"}
            if not path.is_file() or metadata.st_ino <= 0 or metadata.st_size < 0:
                return {"applicability": "applicable", "state": "unknown",
                        "reason": "file_identity_unavailable"}
            files.append({"path": str(path), "inode": metadata.st_ino,
                          "device": metadata.st_dev, "size": metadata.st_size,
                          "last_record_start": last_record_start,
                          "record_count": record_count,
                          "offsets_digest": offsets_digest,
                          "content_digest": content_digest})
        if len({item["path"] for item in files}) != len(files):
            return {"applicability": "applicable", "state": "unknown",
                    "reason": "duplicate_match"}
        return {"applicability": "applicable", "state": "prepared",
                "observed_at": datetime.now(UTC).isoformat(),
                "files": files}
    except TimeoutError:
        return {"applicability": "applicable", "state": "unknown",
                "reason": "enumeration_timeout"}
    except (OSError, ValueError):
        return {"applicability": "applicable", "state": "unknown",
                "reason": "file_unavailable"}


def verify_initial_files(snapshot: dict[str, Any] | None) -> dict[str, Any]:
    """Check only the bounded initial set; never enumerate a live glob again."""
    if not snapshot or snapshot.get("state") != "captured":
        return {"state": "unknown", "reason": "initial_snapshot_unconfirmed"}
    files = snapshot.get("files")
    if not isinstance(files, list) or len(files) > MAX_INITIAL_FILES:
        return {"state": "unknown", "reason": "initial_snapshot_unconfirmed"}
    started = time.monotonic()
    try:
        for item in files:
            if time.monotonic() - started > MAX_ENUMERATION_SECONDS:
                return {"state": "unknown", "reason": "identity_check_timeout"}
            expected = item.get("content_digest")
            if not isinstance(expected, str) or len(expected) != 64:
                return {"state": "unknown", "reason": "initial_digest_unavailable"}
            with Path(item["path"]).open("rb") as handle:
                current = os.fstat(handle.fileno())
                if current.st_ino != item["inode"] or current.st_dev != item["device"]:
                    return {"state": "unknown", "reason": "file_rotated"}
                if current.st_size < item["size"]:
                    return {"state": "unknown", "reason": "file_truncated"}
                remaining = item["size"]
                digest = hashlib.sha256()
                while remaining:
                    if time.monotonic() - started > MAX_ENUMERATION_SECONDS:
                        return {"state": "unknown", "reason": "identity_check_timeout"}
                    chunk = handle.read(min(65536, remaining))
                    if not chunk:
                        return {"state": "unknown", "reason": "file_truncated"}
                    digest.update(chunk)
                    remaining -= len(chunk)
                if digest.hexdigest() != expected:
                    return {"state": "unknown", "reason": "initial_content_changed"}
                after = os.fstat(handle.fileno())
                if after.st_size < item["size"]:
                    return {"state": "unknown", "reason": "file_truncated"}
                if after.st_ino != item["inode"] or after.st_dev != item["device"]:
                    return {"state": "unknown", "reason": "file_rotated"}
    except (OSError, KeyError, TypeError, ValueError):
        return {"state": "unknown", "reason": "initial_file_unavailable"}
    return {"state": "known", "observed_at": datetime.now(UTC).isoformat()}
