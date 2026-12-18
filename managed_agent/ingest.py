"""Bounded agent_ingest_v1 HTTPS delivery without a local record spool."""

from __future__ import annotations

import hashlib
import json
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID, uuid5

import httpx

from .control import _client
from .state import State

PROTOCOL = "agent_ingest_v1"
PATH = "/api/v1/agent-ingest/batches"
MAX_RECORDS = 128
MAX_BODY = 4 * 1024 * 1024
MAX_RECORD = 1024 * 1024


class IngestUnavailable(RuntimeError):
    """The broker-confirmed HTTPS boundary was not observed."""


class IngestRejected(IngestUnavailable):
    def __init__(self, status: int):
        super().__init__(f"ingest HTTP {status}")
        self.status = status


class IngestInvalidBatch(IngestUnavailable):
    """The server confirmed that the submitted batch is invalid."""


def _bounded_record(record: dict[str, Any]) -> dict[str, Any]:
    delivery_id = str(UUID(record["delivery_id"]))
    timestamp = record["timestamp"]
    log = record["log"]
    if not isinstance(timestamp, str) or not isinstance(log, str):
        raise TypeError("invalid ingest record")
    result: dict[str, Any] = {"delivery_id": delivery_id, "timestamp": timestamp}
    if "ordinal" in record:
        ordinal = record["ordinal"]
        if type(ordinal) is not int or not 0 <= ordinal < 100:
            raise TypeError("invalid sample ordinal")
        result["ordinal"] = ordinal
    if "origin_path" in record or "origin_offset" in record:
        path, offset = record.get("origin_path"), record.get("origin_offset")
        if (not isinstance(path, str) or not path or len(path) > 1024
                or type(offset) is not int or offset < 0):
            raise TypeError("invalid Tail coordinates")
        result.update(origin_path=path, origin_offset=offset)
    if len(log.encode("utf-8")) > MAX_RECORD:
        result["payload_too_large"] = True
    else:
        result["log"] = log
    return result


def _body(agent_id: str, source_id: str | None, input_id: str, kind: str,
          records: list[dict[str, Any]], draft_id: str | None,
          sample_run_id: str | None) -> tuple[str, bytes]:
    key = ":".join((input_id, source_id or "", kind, draft_id or "", sample_run_id or "",
                    *(record["delivery_id"] for record in records)))
    batch_id = str(uuid5(UUID(agent_id), key))
    body: dict[str, Any] = {"protocol_version": PROTOCOL,
                            "batch_id": batch_id, "agent_id": agent_id,
                            "input_id": input_id, "kind": kind,
                            "records": records}
    if source_id is not None:
        body["source_id"] = source_id
    if kind == "sample":
        body["draft_id"] = str(UUID(draft_id or ""))
        body["sample_run_id"] = str(UUID(sample_run_id or ""))
    return batch_id, json.dumps(body, ensure_ascii=False,
                                separators=(",", ":")).encode("utf-8")


def split_batches(agent_id: str, source_id: str | None, kind: str,
                  records: list[dict[str, str]], draft_id: str | None = None,
                  sample_run_id: str | None = None,
                  input_id: str | None = None) -> list[tuple[str, bytes, int]]:
    UUID(agent_id)
    if source_id is not None:
        UUID(source_id)
    input_id = input_id or source_id
    UUID(input_id or "")
    if kind not in {"work", "sample"} or not records:
        raise ValueError("invalid ingest batch")
    if kind == "work" and source_id is None:
        raise ValueError("work source is required")
    if kind == "sample":
        UUID(draft_id or "")
        UUID(sample_run_id or "")
    batches: list[tuple[str, bytes, int]] = []
    pending: list[dict[str, Any]] = []
    for raw in records:
        bounded = _bounded_record(raw)
        candidate = [*pending, bounded]
        _, payload = _body(agent_id, source_id, input_id, kind, candidate,
                           draft_id, sample_run_id)
        if pending and (len(candidate) > MAX_RECORDS or len(payload) > MAX_BODY):
            batch_id, payload = _body(agent_id, source_id, input_id, kind, pending,
                                      draft_id, sample_run_id)
            batches.append((batch_id, payload, len(pending)))
            candidate = [bounded]
            _, payload = _body(agent_id, source_id, input_id, kind, candidate,
                               draft_id, sample_run_id)
        if len(payload) > MAX_BODY:
            raise IngestUnavailable("single ingest record exceeds HTTPS body limit; queue retained")
        pending = candidate
    if pending:
        batch_id, payload = _body(agent_id, source_id, input_id, kind, pending,
                                  draft_id, sample_run_id)
        batches.append((batch_id, payload, len(pending)))
    return batches


@dataclass(frozen=True)
class _IdleConnection:
    key: tuple[str, Path | None, bytes | None, str | None]
    deadline: float
    client: httpx.Client


class IngestClient:
    def __init__(self, state: State, secret_path: Path, *, windows: bool = False):
        self.state = state
        self.secret_path = secret_path
        self.windows = windows
        self._lock = threading.Lock()
        self._idle: _IdleConnection | None = None

    def close(self) -> None:
        # Receiver.stop() joins all delivery handlers before this call.
        with self._lock:
            idle, self._idle = self._idle, None
        if idle is not None:
            idle.client.close()

    @contextmanager
    def _connection(self, server: str, ca: Path | None, input_id: str | None,
                    kind: str) -> Iterator[httpx.Client]:
        timeout = httpx.Timeout(50, connect=5)
        source = self.state.source(input_id) if self.windows and kind == "work" and input_id else None
        if source is None or source[0].kind not in {"file", "glob"}:
            with _client(server, ca, timeout=timeout) as client:
                yield client
            return

        # Each Forward connection still carries exactly one group. Only the
        # upstream HTTPS connection can outlive it. Never share an in-flight
        # client between handlers or retain more than one idle client.
        key = (server, ca, hashlib.sha256(ca.read_bytes()).digest() if ca else None, input_id)
        with self._lock:
            idle, self._idle = self._idle, None
        if idle is None or idle.key != key or time.monotonic() >= idle.deadline:
            if idle is not None:
                idle.client.close()
            idle = _IdleConnection(key, time.monotonic() + 60, _client(server, ca, timeout=timeout))
        retained = False
        try:
            yield idle.client
            idle.client.cookies.clear()
            with self._lock:
                if self._idle is None and time.monotonic() < idle.deadline:
                    self._idle = idle
                    retained = True
        finally:
            if not retained:
                idle.client.close()

    def send(self, source_id: str | None, kind: str, records: list[dict[str, str]],
             *, draft_id: str | None = None,
             sample_run_id: str | None = None, input_id: str | None = None) -> int:
        agent_id = self.state.get("agent_id")
        server = self.state.get("server")
        if not agent_id or not server or not self.secret_path.is_file():
            raise IngestUnavailable("ingest registration is incomplete")
        ca_path = self.state.get("ca_path")
        ca = Path(ca_path) if ca_path else None
        batches = split_batches(agent_id, source_id, kind, records,
                                draft_id, sample_run_id, input_id)
        try:
            with self._connection(server, ca, input_id, kind) as client:
                confirmed = 0
                for batch_id, payload, count in batches:
                    self._post(client, agent_id, batch_id, payload, count)
                    confirmed += count
                return confirmed
        except httpx.HTTPError as exc:
            raise IngestUnavailable("HTTPS ingest outcome unknown") from exc

    def _post(self, client: httpx.Client, agent_id: str, batch_id: str,
              payload: bytes, count: int) -> None:
        secret = self.secret_path.read_text(encoding="utf-8").strip()
        if len(secret) < 32:
            raise IngestUnavailable("ingest secret unavailable")
        response = client.post(PATH, content=payload, headers={
            "Authorization": f"Bearer {secret}", "X-Agent-ID": agent_id,
            "Content-Type": "application/json"})
        if response.status_code == 413 and count > 1:
            body = json.loads(payload)
            records = body["records"]
            midpoint = len(records) // 2
            for part in (records[:midpoint], records[midpoint:]):
                child_id, child_payload = _body(agent_id, body.get("source_id"),
                                                body["input_id"],
                                                body["kind"], part,
                                                body.get("draft_id"),
                                                body.get("sample_run_id"))
                self._post(client, agent_id, child_id, child_payload, len(part))
            return
        if response.status_code == 400:
            raise IngestInvalidBatch("ingest HTTP 400")
        if response.status_code in {401, 403, 413}:
            raise IngestRejected(response.status_code)
        if response.status_code != 200:
            raise IngestUnavailable(f"ingest HTTP {response.status_code}")
        try:
            result = response.json()
        except ValueError as exc:
            raise IngestUnavailable("invalid ingest confirmation") from exc
        if (not isinstance(result, dict)
                or result.get("protocol_version") != PROTOCOL
                or result.get("batch_id") != batch_id
                or result.get("confirmed_records") != count):
            raise IngestUnavailable("incomplete ingest confirmation")
