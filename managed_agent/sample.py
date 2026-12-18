"""Bounded one-shot readers with no effect on a working Fluent Bit cursor."""

from __future__ import annotations

import errno
import glob
import json
import os
import queue
import sqlite3
import subprocess
import threading
import time
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from itertools import islice
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid5

from .fluent_config import SourceSpec, render
from .ingest import IngestClient, IngestInvalidBatch, IngestUnavailable
from .subprocess_env import system_command_env

MAX_RECORDS = 100
MAX_CONTENT_BYTES = 1024 * 1024
MAX_READ_SECONDS = 30


def _sample_envelope(spec: SourceSpec, body: dict) -> dict[str, str] | None:
    """Apply the unchanged work receiver's formatter to a stdout event."""
    from .forward import ForwardProtocolError, decode_packet

    event_time = body.pop("date", None)
    try:
        _, decoded, _ = decode_packet(
            [spec.tag, [[event_time, body]], {"chunk": "sample"}])
    except ForwardProtocolError:
        return None
    return {"timestamp": decoded[0]["timestamp"], "log": decoded[0]["log"]}


def _confirmed_file_access_denied(spec: SourceSpec) -> bool:
    """Only report an OS-confirmed read denial on an identified regular file."""
    paths = ([spec.selector] if spec.kind == "file"
             else islice(glob.iglob(spec.selector), 64))
    for raw_path in paths:
        path = Path(raw_path)
        try:
            if not path.is_file():
                continue
        except OSError:
            continue
        try:
            with path.open("rb"):
                pass
        except PermissionError as exc:
            if (getattr(exc, "winerror", None) == 5 if os.name == "nt"
                    else exc.errno in {errno.EACCES, errno.EPERM}):
                return True
        except OSError:
            continue
    return False


@contextmanager
def _sample_directory(parent: Path) -> Iterator[Path]:
    temporary = TemporaryDirectory(prefix="tail-sample-", dir=parent)
    try:
        yield Path(temporary.name)
    finally:
        # Windows can keep Tail's cursor handle briefly after the child exits.
        # Keep the one-shot probe isolated and wait for its own handle to close.
        for attempt in range(20):
            try:
                temporary.cleanup()
                break
            except PermissionError:
                if attempt == 19:
                    raise
                time.sleep(0.5)


def collect_tail(spec: SourceSpec, fluent_bin: Path, probe_parent: Path,
                 ca_file: Path) -> tuple[list[dict[str, str]], int, str, list[str]]:
    """Read an isolated Fluent Bit input and format it as the work receiver does."""
    started = time.monotonic()
    with _sample_directory(probe_parent) as root:
        (root / "storage").mkdir()
        # A sample must read existing lines even when the working cursor is
        # configured to start at EOF. The probe has its own disposable DB.
        config = render(replace(spec, read_from_head=True), state_dir=root, ca_file=ca_file,
                        shared_key="0" * 64, receiver_port=24224,
                        windows=__import__("os").name == "nt", probe=True)
        config = config.split("[OUTPUT]\n", 1)[0] + (
            "[OUTPUT]\n    Name stdout\n    Match *\n    Format json_lines\n")
        config_path = root / "sample.conf"
        config_path.write_text(config, encoding="utf-8")
        process = subprocess.Popen([str(fluent_bin), "-c", str(config_path)],
                                   stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                   env=system_command_env())
        lines: queue.Queue[dict[str, str]] = queue.Queue(maxsize=128)

        def drain() -> None:
            assert process.stdout is not None
            for raw in process.stdout:
                try:
                    body = json.loads(raw)
                except (UnicodeDecodeError, ValueError):
                    continue
                if not isinstance(body, dict):
                    continue
                # The stdout plugin adds `date` around the Fluent Bit record.
                # Forward transports that value as the event timestamp instead.
                record = _sample_envelope(spec, body)
                if record is None:
                    continue
                try:
                    lines.put(record, timeout=0.1)
                except queue.Full:
                    return

        reader = threading.Thread(target=drain, daemon=True)
        reader.start()
        records: list[dict[str, str]] = []
        total = 0
        reason = "end_of_available_history"
        last_record_at: float | None = None
        try:
            while time.monotonic() - started < MAX_READ_SECONDS:
                try:
                    record = lines.get(timeout=0.1)
                except queue.Empty:
                    if process.poll() is not None:
                        raise OSError("Fluent Bit sample reader stopped")
                    # Tail discovers current files within two refresh cycles.
                    # System journals can take longer to open and scan; an
                    # empty queue after two seconds does not prove they are empty.
                    idle = max(2, 2 * (spec.refresh_interval if spec.kind in {"file", "glob"}
                                       else spec.interval_sec))
                    if spec.kind in {"file", "glob"}:
                        if time.monotonic() - started >= min(MAX_READ_SECONDS, idle):
                            break
                    elif last_record_at is not None and time.monotonic() - last_record_at >= idle:
                        break
                    continue
                size = len(record["log"].encode("utf-8"))
                if total + size > MAX_CONTENT_BYTES:
                    reason = "content_limit"
                    break
                records.append(record)
                total += size
                last_record_at = time.monotonic()
                if len(records) >= MAX_RECORDS:
                    reason = "record_limit"
                    break
            else:
                reason = "time_limit"
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
            if process.stdout is not None:
                process.stdout.close()
            reader.join(timeout=2)
        cursor = root / "cursor.db"
        matches: list[str] = []
        if cursor.is_file():
            with closing(sqlite3.connect(f"file:{cursor.as_posix()}?mode=ro", uri=True)) as db:
                # Tail creates the cursor database before its first file is
                # discovered. An empty glob can therefore leave no table.
                if db.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' "
                              "AND name = 'in_tail_files'").fetchone():
                    matches = sorted({row[0] for row in db.execute(
                        "SELECT name FROM in_tail_files")})
        if spec.kind in {"file", "glob"} and not records and _confirmed_file_access_denied(spec):
            return [], 0, "source_access_denied", matches
        if spec.kind in {"file", "glob"} and not matches:
            return [], 0, "no_matching_files", []
        return records, total, reason, matches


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


def publish_records(spec: SourceSpec, records: list[str | dict[str, str]], content_bytes: int,
                    reason: str, *, draft_id: str, sample_run_id: str,
                    ingest: IngestClient) -> dict:
    UUID(draft_id)
    UUID(sample_run_id)
    if len(records) > MAX_RECORDS or content_bytes > MAX_CONTENT_BYTES:
        raise ValueError("sample reader exceeded limits")
    if reason == "source_access_denied":
        return {"status": "failed", "count": 0, "content_bytes": 0,
                "reason": reason}
    if not records:
        return {"status": "applied", "count": 0, "content_bytes": 0,
                "reason": reason, "empty": True}
    namespace = UUID(sample_run_id)
    batch = [{"timestamp": (line["timestamp"] if isinstance(line, dict)
                            else datetime.now(UTC).isoformat()),
              "log": (line["log"] if isinstance(line, dict) else line),
              "ordinal": index,
              "delivery_id": str(uuid5(namespace,
                                       f"{draft_id}:{spec.source_id}:{index}:"
                                       f"{line['log'] if isinstance(line, dict) else line}"))}
             for index, line in enumerate(records)]
    try:
        confirmed = ingest.send(None, "sample", batch, input_id=spec.source_id,
                                draft_id=draft_id, sample_run_id=sample_run_id)
    except IngestInvalidBatch:
        return {"status": "failed", "reason": "sample_batch_rejected",
                "count": len(records), "content_bytes": content_bytes}
    except IngestUnavailable:
        return {"status": "failed", "reason": "sample delivery unconfirmed",
                "count": len(records), "content_bytes": content_bytes}
    if confirmed != len(records):
        return {"status": "failed", "reason": "sample delivery incomplete",
                "count": len(records), "content_bytes": content_bytes}
    return {"status": "applied", "count": len(records),
            "content_bytes": content_bytes, "reason": reason, "empty": False}
