"""Isolated agent_control_v1 test server; never mounted into the application."""

from __future__ import annotations

import hmac
import json
import secrets
import socket
import ssl
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Self
from uuid import uuid4

from confluent_kafka import Producer

from managed_agent.identity import ensure_local_identity


class TestControlState:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.code = secrets.token_urlsafe(24)
        self.code_deadline = time.monotonic() + 600
        self.code_used = False
        self.agent_id: str | None = None
        self.secret: str | None = None
        self.ingest_secret: str | None = None
        self.revoked = False
        self.revision = 0
        self.command: dict[str, Any] | None = None
        self.reports: dict[int, dict[str, Any]] = {}
        self.report_statuses: list[tuple[str | None, str]] = []
        self.response_protocol_mode = "normal"
        self.source_topics: dict[str, str] = {}
        self.test_topic: str | None = None
        self.producer_config: dict[str, Any] | None = None
        self.ingest_mode = "normal"
        self.ingest_attempts: list[list[str]] = []
        self.rejected_attempts: list[tuple[str, list[str]]] = []
        self.ingest_slots = threading.BoundedSemaphore(8)

    def enqueue(self, action: str, *, source_id: str | None = None,
                settings: dict[str, Any] | None = None,
                credentials: dict[str, Any] | None = None) -> dict[str, Any]:
        with self.lock:
            if self.agent_id is None or self.command is not None:
                raise RuntimeError("agent unavailable or command already pending")
            command = {"command_id": str(uuid4()), "agent_id": self.agent_id,
                       "type": action, "expected_revision": self.revision,
                       "revision": self.revision + 1}
            if source_id is not None:
                command["source_id"] = source_id
            if settings is not None:
                command["settings"] = settings
            if credentials is not None:
                command["credentials"] = credentials
            self.command = command
            return command


class _Server(ThreadingHTTPServer):
    state: TestControlState


class Handler(BaseHTTPRequestHandler):
    server: _Server

    def log_message(self, _format: str, *_args: object) -> None:
        # Never log registration code, bearer secret, request body or raw log.
        return

    def _respond(self, status: int, body: dict[str, Any]) -> None:
        if status == 200 and "protocol_version" in body:
            mode = self.server.state.response_protocol_mode
            if mode == "missing":
                body = {key: value for key, value in body.items()
                        if key != "protocol_version"}
            elif mode == "wrong":
                body = {**body, "protocol_version": "agent_control_v2"}
        data = json.dumps(body, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _authorized(self, body: dict[str, Any]) -> bool:
        state = self.server.state
        provided = self.headers.get("Authorization", "")
        if not provided.startswith("Bearer "):
            return False
        with state.lock:
            return (not state.revoked and state.secret is not None
                    and hmac.compare_digest(provided[7:], state.secret)
                    and body.get("agent_id") == state.agent_id
                    and self.headers.get("X-Agent-ID") == state.agent_id)

    def _ingest(self, body: dict[str, Any]) -> None:
        state = self.server.state
        with state.lock:
            secret = state.ingest_secret
            authorized = (not state.revoked and secret is not None
                          and self.headers.get("X-Agent-ID") == state.agent_id
                          and body.get("agent_id") == state.agent_id
                          and hmac.compare_digest(self.headers.get("Authorization", ""),
                                                  "Bearer " + secret))
            source_id = body.get("source_id")
            kind = body.get("kind")
            topic = (state.test_topic if kind == "sample"
                     else state.source_topics.get(source_id))
            mode = state.ingest_mode
            if mode not in {"normal", "outage"}:
                state.ingest_mode = "normal"
        if not authorized or mode == "unauthorized":
            with state.lock:
                state.rejected_attempts.append((source_id, [
                    record.get("delivery_id", "") for record in body.get("records", [])
                    if isinstance(record, dict)]))
            self._respond(401, {"error": "unauthorized"})
            return
        if topic is None or mode == "forbidden":
            self._respond(403, {"error": "source unavailable"})
            return
        records = body.get("records")
        if (body.get("protocol_version") != "agent_ingest_v1"
                or not isinstance(records, list) or not 1 <= len(records) <= 128
                or not isinstance(body.get("batch_id"), str)):
            self._respond(400, {"error": "invalid batch"})
            return
        if mode in {"outage", "overload", "too_large"}:
            self._respond({"outage": 503, "overload": 429,
                           "too_large": 413}[mode], {"error": "unavailable"})
            return
        if state.producer_config is None:
            self._respond(503, {"error": "broker unavailable"})
            return
        count = 10 if mode == "partial10" else len(records)
        producer = Producer({**state.producer_config,
                             "message.timeout.ms": 30_000,
                             "acks": "all"})
        outcomes: list[bool] = []
        ids: list[str] = []
        try:
            for record in records[:count]:
                delivery_id = record["delivery_id"]
                ids.append(delivery_id)
                oversized = (record.get("payload_too_large") is True
                             and "log" not in record)
                if oversized:
                    value = {"timestamp": record["timestamp"], "log": ""}
                elif isinstance(record.get("log"), str) and "payload_too_large" not in record:
                    value = {"timestamp": record["timestamp"], "log": record["log"]}
                else:
                    raise ValueError("invalid ingest record shape")
                headers = {"delivery_id": delivery_id.encode()}
                if source_id is not None:
                    headers["source_id"] = source_id.encode()
                if oversized:
                    headers["payload_too_large"] = b"true"
                if kind == "sample":
                    headers["draft_id"] = body["draft_id"].encode()
                    headers["sample_run_id"] = body["sample_run_id"].encode()
                producer.produce(topic, json.dumps(value, ensure_ascii=False).encode(),
                                 headers=headers,
                                 on_delivery=lambda error, _message:
                                     outcomes.append(error is None))
            producer.flush(30)
        except (KeyError, TypeError, BufferError, ValueError):
            self._respond(400, {"error": "invalid record"})
            return
        with state.lock:
            state.ingest_attempts.append(ids)
        if len(outcomes) != len(records) or not all(outcomes):
            self._respond(503, {"error": "delivery unconfirmed"})
            return
        if mode == "lost_response":
            self.close_connection = True
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            self.connection.close()
            return
        self._respond(200, {"protocol_version": "agent_ingest_v1",
                            "batch_id": body["batch_id"],
                            "confirmed_records": len(records)})

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        if length > (4 * 1024 * 1024 if self.path ==
                     "/api/v1/agent-ingest/batches" else 1024 * 1024):
            self._respond(413, {"error": "request too large"})
            return
        try:
            body = json.loads(self.rfile.read(length))
        except (ValueError, UnicodeDecodeError):
            self._respond(400, {"error": "invalid JSON"})
            return
        if self.path == "/api/v1/agent-ingest/batches":
            if not self.server.state.ingest_slots.acquire(blocking=False):
                self._respond(429, {"error": "too many ingest requests"})
                return
            try:
                self._ingest(body)
            finally:
                self.server.state.ingest_slots.release()
            return
        if body.get("protocol_version") != "agent_control_v1":
            self._respond(400, {"error": "unsupported protocol"})
            return
        state = self.server.state
        if self.path == "/api/v1/agent-control/enroll":
            with state.lock:
                if (state.code_used or time.monotonic() >= state.code_deadline
                        or not hmac.compare_digest(str(body.get("code", "")), state.code)):
                    self._respond(409, {"error": "registration code unavailable"})
                    return
                state.code_used = True
                state.agent_id = str(uuid4())
                state.secret = secrets.token_urlsafe(48)
                state.ingest_secret = secrets.token_urlsafe(48)
                self._respond(200, {"protocol_version": "agent_control_v1",
                                    "agent_id": state.agent_id,
                                    "control_secret": state.secret,
                                    "ingest_secret": state.ingest_secret,
                                    "revision": 0})
            return
        if not self._authorized(body):
            self._respond(401, {"error": "unauthorized"})
            return
        if self.path == "/api/v1/agent-control/poll":
            with state.lock:
                self._respond(200, {"protocol_version": "agent_control_v1",
                                    "command": state.command})
            return
        if self.path == "/api/v1/agent-control/report":
            seq = body.get("report_seq")
            if not isinstance(seq, int) or seq < 1:
                self._respond(400, {"error": "invalid report sequence"})
                return
            with state.lock:
                previous = state.reports.get(seq)
                if previous is not None and previous != body:
                    self._respond(409, {"error": "report conflict"})
                    return
                if previous is None:
                    if seq != len(state.reports) + 1:
                        self._respond(409, {"error": "report sequence gap"})
                        return
                    state.reports[seq] = body
                    state.report_statuses.append((body.get("command_id"),
                                                  body.get("status", "unknown")))
                    command = state.command
                    if (command and body.get("command_id") == command["command_id"]
                            and body.get("status") in ("applied", "failed")):
                        state.revision = command["revision"]
                        state.command = None
                self._respond(200, {"protocol_version": "agent_control_v1",
                                    "report_seq": seq})
            return
        self._respond(404, {"error": "unknown route"})


class ControlTestServer:
    def __init__(self, directory: Path, *, bind_host: str = "127.0.0.1",
                 port: int = 0, cert_path: Path | None = None,
                 key_path: Path | None = None, ca_path: Path | None = None,
                 producer_config: dict[str, Any] | None = None,
                 source_topics: dict[str, str] | None = None,
                 test_topic: str | None = None):
        directory.mkdir(parents=True, exist_ok=True)
        if cert_path is None or key_path is None or ca_path is None:
            if any(path is not None for path in (cert_path, key_path, ca_path)):
                raise ValueError("control TLS paths must be supplied together")
            ensure_local_identity(directory, directory / "client-ca.pem")
            cert_path = directory / "receiver.pem"
            key_path = directory / "receiver.key"
            ca_path = directory / "client-ca.pem"
        self.state = TestControlState()
        self.state.producer_config = producer_config
        self.state.source_topics = source_topics or {}
        self.state.test_topic = test_topic
        self.httpd = _Server((bind_host, port), Handler)
        self.httpd.state = self.state
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert_path, key_path)
        self.httpd.socket = context.wrap_socket(self.httpd.socket, server_side=True)
        self.ca = ca_path
        hostname = "localhost" if bind_host == "127.0.0.1" else bind_host
        self.url = f"https://{hostname}:{self.httpd.server_port}"
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)

    def __enter__(self) -> Self:
        self.thread.start()
        return self

    def __exit__(self, *_args: object) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=3)
