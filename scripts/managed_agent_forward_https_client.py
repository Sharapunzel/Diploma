"""Synthetic Secure Forward client for the isolated HTTPS transport probe."""

from __future__ import annotations

import hashlib
import secrets
import socket
import ssl
import threading
import time
from pathlib import Path
from uuid import uuid4

import msgpack


def _read(connection):
    unpacker = msgpack.Unpacker(raw=False, strict_map_key=False)
    while True:
        try:
            return next(unpacker)
        except StopIteration:
            data = connection.recv(65536)
            if not data:
                raise ConnectionError("Forward response absent")
            unpacker.feed(data)


def send_packet(ca: Path, shared_key: str, tag: str,
                records: list[dict[str, str]], port: int = 24224,
                hold_after_ack: threading.Event | None = None) -> bool:
    """Return whether the original chunk received an ACK, without printing logs."""
    context = ssl.create_default_context(cafile=str(ca))
    with (socket.create_connection(("127.0.0.1", port), timeout=55) as raw,
          context.wrap_socket(raw, server_hostname="localhost") as connection):
            connection.settimeout(55)
            hello = _read(connection)
            nonce = hello[1]["nonce"]
            salt = secrets.token_bytes(16)
            hostname = b"task51-probe.local"
            digest = hashlib.sha512(salt + hostname + nonce +
                                    shared_key.encode("ascii")).hexdigest().encode()
            connection.sendall(msgpack.packb(["PING", hostname, salt,
                                              digest, "", ""]))
            pong = _read(connection)
            if pong[0] != "PONG" or pong[1] is not True:
                raise AssertionError("local Forward authentication failed")
            events = b"".join(msgpack.packb([
                int(time.time()), {"log": record["log"],
                                   "delivery_id": record["delivery_id"]}])
                for record in records)
            chunk = str(uuid4())
            connection.sendall(msgpack.packb([tag, events, {"chunk": chunk}]))
            try:
                answer = _read(connection)
            except (ConnectionError, OSError):
                return False
            if hold_after_ack is not None:
                hold_after_ack.wait(timeout=10)
            return answer == {"ack": chunk}
