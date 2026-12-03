"""Bounded one-shot readers with no effect on a working Fluent Bit cursor."""

from __future__ import annotations

import glob
import subprocess
import threading
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid5

from .fluent_config import SourceSpec
from .ingest import IngestClient, IngestUnavailable
from .subprocess_env import system_command_env

MAX_RECORDS = 100
MAX_CONTENT_BYTES = 1024 * 1024
MAX_READ_SECONDS = 30


def _file_records(spec: SourceSpec) -> Iterator[str]:
    paths = sorted(glob.glob(spec.selector)) if spec.kind == "glob" else [spec.selector]
    if not paths:
        raise FileNotFoundError("source history unavailable")
    for path in paths:
        with Path(path).open("rb") as handle:
            while line := handle.readline(MAX_CONTENT_BYTES + 1):
                yield line.decode("utf-8", errors="replace").rstrip("\r\n")


def _command_records(spec: SourceSpec) -> Iterator[str]:
    if spec.kind == "journald":
        command = ["journalctl", "--no-pager", "-o", "json", "-u", spec.selector]
        delimiter = b"\n"
    elif spec.kind == "winevtlog":
        command = ["wevtutil", "qe", spec.selector, "/f:xml", "/c:100", "/rd:false"]
        delimiter = b"</Event>"
    else:
        raise ValueError("unsupported sample reader")
    process = subprocess.Popen(command, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, env=system_command_env())
    diagnostic = bytearray()

    def drain_diagnostic() -> None:
        assert process.stderr is not None
        while chunk := process.stderr.read(4096):
            diagnostic.extend(chunk)
            if len(diagnostic) > 8192:
                del diagnostic[:-8192]

    diagnostic_reader = threading.Thread(target=drain_diagnostic, daemon=True)
    diagnostic_reader.start()
    timer = threading.Timer(MAX_READ_SECONDS, process.kill)
    timer.start()
    buffer = bytearray()
    started = time.monotonic()
    try:
        assert process.stdout is not None
        while time.monotonic() - started < MAX_READ_SECONDS and len(buffer) <= MAX_CONTENT_BYTES:
            chunk = process.stdout.read1(65536)
            if not chunk:
                break
            buffer.extend(chunk)
            while delimiter in buffer:
                item, _, rest = buffer.partition(delimiter)
                buffer = bytearray(rest)
                if spec.kind == "winevtlog":
                    item += delimiter
                yield item.decode("utf-8", errors="replace").strip()
        exit_code = process.wait(timeout=2)
        diagnostic_reader.join(timeout=2)
        warning = diagnostic.decode("utf-8", errors="replace").lower()
        denied = any(marker in warning for marker in (
            "insufficient permissions", "permission denied", "access denied",
            "operation not permitted"))
        if exit_code != 0 or denied:
            raise OSError("system journal unavailable")
    finally:
        timer.cancel()
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=2)
        if process.stdout is not None:
            process.stdout.close()
        if process.stderr is not None:
            process.stderr.close()
        diagnostic_reader.join(timeout=2)


def collect(spec: SourceSpec) -> tuple[list[str], int, str]:
    started = time.monotonic()
    records: list[str] = []
    total = 0
    reason = "end_of_available_history"
    source = _file_records(spec) if spec.kind in {"file", "glob"} else _command_records(spec)
    try:
        for value in source:
            if time.monotonic() - started >= MAX_READ_SECONDS:
                reason = "time_limit"
                break
            size = len(value.encode("utf-8"))
            if total + size > MAX_CONTENT_BYTES:
                reason = "content_limit"
                break
            records.append(value)
            total += size
            if len(records) >= MAX_RECORDS:
                reason = "record_limit"
                break
    finally:
        close = getattr(source, "close", None)
        if close is not None:
            close()
    return records, total, reason


def run_sample(spec: SourceSpec, *, draft_id: str, sample_run_id: str,
               ingest: IngestClient) -> dict:
    UUID(draft_id)
    UUID(sample_run_id)
    records, content_bytes, reason = collect(spec)
    return publish_records(spec, records, content_bytes, reason,
                           draft_id=draft_id, sample_run_id=sample_run_id,
                           ingest=ingest)


def publish_records(spec: SourceSpec, records: list[str], content_bytes: int,
                    reason: str, *, draft_id: str, sample_run_id: str,
                    ingest: IngestClient) -> dict:
    UUID(draft_id)
    UUID(sample_run_id)
    if len(records) > MAX_RECORDS or content_bytes > MAX_CONTENT_BYTES:
        raise ValueError("sample reader exceeded limits")
    if not records:
        return {"status": "applied", "count": 0, "content_bytes": 0,
                "reason": reason, "empty": True}
    namespace = UUID(sample_run_id)
    batch = [{"timestamp": datetime.now(UTC).isoformat(), "log": line,
              "delivery_id": str(uuid5(namespace,
                                       f"{draft_id}:{spec.source_id}:{index}:{line}"))}
             for index, line in enumerate(records)]
    try:
        confirmed = ingest.send(spec.source_id, "sample", batch,
                                draft_id=draft_id, sample_run_id=sample_run_id)
    except IngestUnavailable:
        return {"status": "failed", "reason": "sample delivery unconfirmed",
                "count": len(records), "content_bytes": content_bytes}
    if confirmed != len(records):
        return {"status": "failed", "reason": "sample delivery incomplete",
                "count": len(records), "content_bytes": content_bytes}
    return {"status": "applied", "count": len(records),
            "content_bytes": content_bytes, "reason": reason, "empty": False}
