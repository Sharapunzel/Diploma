"""Local Secure Forward receiver with HTTPS-confirmed, whole-packet ACKs.

The receiver has no disk spool. Fluent Bit retains every unacknowledged packet
in its filesystem storage. A failed or unknown HTTPS result closes the Forward
connection without an ACK so the original packet is retried.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import secrets
import socket
import ssl
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import msgpack

from .ingest import IngestRejected, IngestUnavailable

LOG = logging.getLogger(__name__)
MAX_PACKET_BYTES = 16 * 1024 * 1024
MAX_PACKET_RECORDS = 10_000
MAX_ACTIVE_HANDLERS = 8


class ForwardProtocolError(ValueError):
    """Malformed or unauthorized Forward packet."""


def _read_one(connection: socket.socket, *, raw: bool = False) -> Any:
    unpacker = msgpack.Unpacker(raw=raw, strict_map_key=False,
                                max_buffer_size=MAX_PACKET_BYTES)
    while True:
        try:
            return next(unpacker)
        except StopIteration:
            data = connection.recv(65536)
            if not data:
                raise ForwardProtocolError("connection closed mid-packet") from None
            unpacker.feed(data)


class MessageReader:
    def __init__(self, connection: socket.socket):
        self.connection = connection
        # Windows Event Log may contain byte values that are not UTF-8.
        # Decode protocol metadata strictly and event values separately.
        self.unpacker = msgpack.Unpacker(raw=True, strict_map_key=False,
                                         max_buffer_size=MAX_PACKET_BYTES)

    def read(self) -> Any:
        while True:
            try:
                return next(self.unpacker)
            except StopIteration:
                data = self.connection.recv(65536)
                if not data:
                    raise ForwardProtocolError("connection closed mid-packet") from None
                self.unpacker.feed(data)


def authenticate(connection: socket.socket, shared_key: bytes) -> bool:
    """Forward v1 shared-key handshake, without optional user authentication."""
    nonce = secrets.token_bytes(16)
    connection.sendall(msgpack.packb(["HELO", {"nonce": nonce,
                                                "keepalive": False}]))
    ping = _read_one(connection, raw=True)
    if (not isinstance(ping, list) or len(ping) != 6 or ping[0] != b"PING"
            or not all(isinstance(part, bytes) for part in ping[1:4])
            or len(ping[2]) != 16 or len(ping[3]) != 128):
        raise ForwardProtocolError("invalid Secure Forward PING")
    expected = hashlib.sha512(ping[2] + ping[1] + nonce + shared_key).hexdigest().encode()
    accepted = (hmac.compare_digest(expected, ping[3])
                and ping[4] == b"" and ping[5] == b"")
    hostname = "managed-receiver.local"
    digest = hashlib.sha512(ping[2] + hostname.encode() + nonce + shared_key).hexdigest()
    connection.sendall(msgpack.packb(["PONG", accepted,
                                      "" if accepted else "authentication failed",
                                      hostname, digest]))
    return accepted


def _timestamp(value: Any) -> str:
    if isinstance(value, list) and len(value) == 2 and isinstance(value[1], dict):
        value = value[0]
    if isinstance(value, msgpack.ExtType) and value.code == 0 and len(value.data) == 8:
        seconds = int.from_bytes(value.data[:4], "big")
        nanos = int.from_bytes(value.data[4:], "big")
        return datetime.fromtimestamp(seconds + nanos / 1e9, UTC).isoformat()
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, UTC).isoformat()
    if (isinstance(value, list) and len(value) == 2
            and all(isinstance(part, int) for part in value)):
        return datetime.fromtimestamp(value[0] + value[1] / 1e9, UTC).isoformat()
    raise ForwardProtocolError("unsupported timestamp")


def _protocol_text(value: Any, label: str) -> str:
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ForwardProtocolError(f"invalid {label}") from exc
    if not isinstance(value, str):
        raise ForwardProtocolError(f"invalid {label}")
    return value


def _field(body: dict, key: str) -> Any:
    return body.get(key, body.get(key.encode("ascii")))


def _event_value(value: Any) -> Any:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, dict):
        return {str(_event_value(key)): _event_value(item)
                for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_event_value(item) for item in value]
    return value


def decode_packet(packet: Any) -> tuple[str, list[dict[str, str]], str]:
    if not isinstance(packet, list) or len(packet) != 3:
        raise ForwardProtocolError("expected PackedForward array")
    tag, entries, options = packet
    if not isinstance(entries, (bytes, list)) or not isinstance(options, dict):
        raise ForwardProtocolError("invalid PackedForward types")
    tag = _protocol_text(tag, "Forward tag")
    chunk_value = _field(options, "chunk")
    chunk = _protocol_text(chunk_value, "Forward ACK chunk") if chunk_value is not None else ""
    if not chunk:
        raise ForwardProtocolError("Forward ACK was not requested")
    if isinstance(entries, bytes):
        unpacker = msgpack.Unpacker(raw=True, strict_map_key=False,
                                    max_buffer_size=MAX_PACKET_BYTES)
        unpacker.feed(entries)
        events = list(unpacker)
    else:
        events = entries
    if not 0 < len(events) <= MAX_PACKET_RECORDS:
        raise ForwardProtocolError("packet record count outside accepted range")
    records: list[dict[str, str]] = []
    for event in events:
        if not isinstance(event, list) or len(event) != 2 or not isinstance(event[1], dict):
            raise ForwardProtocolError("invalid Forward event")
        body = event[1]
        delivery_value = _field(body, "delivery_id")
        if delivery_value is None:
            raise ForwardProtocolError("missing delivery ID")
        delivery_id = _protocol_text(delivery_value, "delivery ID")
        try:
            UUID(delivery_id)
        except ValueError as exc:
            raise ForwardProtocolError("invalid delivery ID") from exc
        log = _field(body, "log")
        if isinstance(log, bytes):
            log = _event_value(log)
        if not isinstance(log, str):
            log = json.dumps({k: v for k, v in _event_value(body).items() if k not in (
                "delivery_id", "__diploma_path", "__diploma_offset")},
                             ensure_ascii=False, sort_keys=True, default=str)
        record = {"timestamp": _timestamp(event[0]), "log": log,
                  "delivery_id": delivery_id}
        path = _field(body, "__diploma_path")
        if isinstance(path, bytes):
            try:
                path = path.decode("utf-8")
            except UnicodeDecodeError:
                path = None
        offset = _field(body, "__diploma_offset")
        if (isinstance(path, str) and path and len(path) <= 1024
                and not any(ord(char) < 32 for char in path)
                and type(offset) is int and 0 <= offset <= 2**63 - 1):
            record["origin_path"] = path
            record["origin_offset"] = offset
        records.append(record)
    return tag, records, chunk


class ForwardReceiver:
    def __init__(self, *, host: str, port: int, cert: Path, key: Path,
                 shared_key: bytes,
                 source_for_tag: Callable[[str], str | None],
                 deliver: Callable[[str, list[dict[str, str]]], int],
                 on_confirmed: Callable[[str, list[dict[str, Any]]], None] | None = None,
                 on_rejected: Callable[[str, int], None] | None = None):
        if host not in ("127.0.0.1", "::1"):
            raise ValueError("receiver must bind only to loopback")
        self.host = host
        self.port = port
        self.shared_key = shared_key
        self.source_for_tag = source_for_tag
        self.deliver = deliver
        self.on_confirmed = on_confirmed
        self.on_rejected = on_rejected
        self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self.context.minimum_version = ssl.TLSVersion.TLSv1_2
        self.context.load_cert_chain(cert, key)
        self._stop = threading.Event()
        self.stopped = threading.Event()
        self.ready = threading.Event()
        self.startup_error: OSError | None = None
        self._listener: socket.socket | None = None
        self._threads: set[threading.Thread] = set()
        self._threads_lock = threading.Lock()
        self._handler_slots = threading.BoundedSemaphore(MAX_ACTIVE_HANDLERS)
        self._connections: set[socket.socket] = set()
        self._shutdown_error: str | None = None

    def stop(self) -> None:
        self._stop.set()
        if self._listener is not None:
            self._listener.close()
        if not self.stopped.wait(timeout=5):
            raise RuntimeError("local receiver listener did not stop")
        deadline = time.monotonic() + 55
        while True:
            with self._threads_lock:
                threads = list(self._threads)
                connections = list(self._connections)
            if not threads:
                break
            for connection in connections:
                try:
                    connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                connection.close()
            for thread in threads:
                thread.join(timeout=max(0.0, deadline - time.monotonic()))
            if any(thread.is_alive() for thread in threads):
                raise RuntimeError("local receiver handlers did not stop")
            with self._threads_lock:
                self._threads.difference_update(threads)
        if self._shutdown_error:
            raise RuntimeError(self._shutdown_error)

    def serve(self) -> None:
        family = socket.AF_INET6 if self.host == "::1" else socket.AF_INET
        try:
            with socket.socket(family) as listener:
                self._listener = listener
                listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                listener.bind((self.host, self.port))
                listener.listen(16)
                listener.settimeout(1)
                self.ready.set()
                while not self._stop.is_set():
                    try:
                        raw, _ = listener.accept()
                    except TimeoutError:
                        continue
                    except OSError:
                        if self._stop.is_set():
                            break
                        raise
                    if not self._handler_slots.acquire(blocking=False):
                        # Closing before TLS/Forward ACK leaves the chunk in
                        # Fluent Bit for a later retry; no packet is retained.
                        raw.close()
                        continue
                    thread = threading.Thread(target=self._handle, args=(raw,), daemon=True)
                    with self._threads_lock:
                        self._threads.add(thread)
                        self._connections.add(raw)
                    try:
                        thread.start()
                    except RuntimeError:
                        with self._threads_lock:
                            self._threads.discard(thread)
                            self._connections.discard(raw)
                        raw.close()
                        self._handler_slots.release()
                        raise
        except OSError as exc:
            self.startup_error = exc
            self.ready.set()
            raise
        finally:
            self.stopped.set()

    def _handle(self, raw: socket.socket) -> None:
        try:
            raw.settimeout(55)
            with self.context.wrap_socket(raw, server_side=True) as connection:
                with self._threads_lock:
                    self._connections.discard(raw)
                    self._connections.add(connection)
                if not authenticate(connection, self.shared_key):
                    LOG.warning("Rejected local Forward sender")
                    return
                # A session owns one slot only until one bounded HTTPS result.
                # Reconnects give other active sources a chance to use it.
                connection.settimeout(5)
                reader = MessageReader(connection)
                try:
                    packet = reader.read()
                except ForwardProtocolError as exc:
                    if str(exc) != "connection closed mid-packet":
                        LOG.warning("Forward packet rejected: %s", exc)
                    return
                tag, records, chunk = decode_packet(packet)
                source_id = self.source_for_tag(tag)
                if source_id is None:
                    LOG.warning("Forward tag not assigned")
                    return
                try:
                    confirmed = self.deliver(source_id, records)
                except IngestRejected as exc:
                    if self.on_rejected is not None:
                        self.on_rejected(source_id, exc.status)
                    LOG.warning("HTTPS delivery rejected: HTTP %d", exc.status)
                    return
                except IngestUnavailable as exc:
                    LOG.warning("HTTPS delivery unconfirmed: %s", type(exc).__name__)
                    return
                if confirmed != len(records):
                    LOG.warning("HTTPS delivery count incomplete")
                    return
                connection.sendall(msgpack.packb({"ack": chunk}))
                if self.on_confirmed is not None:
                    self.on_confirmed(tag, records)
        except (OSError, ssl.SSLError, ForwardProtocolError, ValueError) as exc:
            LOG.warning("Forward connection ended: %s", type(exc).__name__)
        finally:
            raw.close()
            with self._threads_lock:
                self._connections.discard(raw)
                if 'connection' in locals():
                    self._connections.discard(connection)
                self._threads.discard(threading.current_thread())
            self._handler_slots.release()
