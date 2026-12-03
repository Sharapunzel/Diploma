"""Disposable Forward v1 receiver for TASK-51 delivery-boundary measurements.

Run only in the isolated Docker profile. It keeps one Forward packet in memory,
publishes each record to Kafka, and acknowledges the packet only when every
delivery callback reports success. No raw-log spool exists here.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import secrets
import socket
import ssl
import time
from datetime import UTC, datetime
from pathlib import Path

import msgpack
from confluent_kafka import Producer


def event_timestamp(value: object) -> str:
    if isinstance(value, list) and len(value) == 2 and isinstance(value[1], dict):
        value = value[0]  # Fluent Bit v5 log event: [timestamp, metadata]
    if isinstance(value, msgpack.ExtType) and value.code == 0 and len(value.data) == 8:
        seconds = int.from_bytes(value.data[:4], "big")
        nanos = int.from_bytes(value.data[4:], "big")
        return datetime.fromtimestamp(seconds + nanos / 1e9, UTC).isoformat()
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, UTC).isoformat()
    if (isinstance(value, list) and len(value) == 2
            and all(isinstance(part, int) for part in value)):
        return datetime.fromtimestamp(value[0] + value[1] / 1e9, UTC).isoformat()
    raise ValueError(f"Unsupported Forward timestamp: {type(value).__name__} {value!r}")


def decode_packet(packet: object) -> tuple[str, list[dict], str]:
    if not isinstance(packet, list) or len(packet) != 3:
        raise ValueError("Expected PackedForward array of length 3")
    tag, entries, options = packet
    if not isinstance(tag, str) or not isinstance(entries, (bytes, list)) or not isinstance(options, dict):
        raise ValueError(f"Forward types: {[type(item).__name__ for item in packet]}")
    chunk = options.get("chunk")
    if not isinstance(chunk, str) or not chunk:
        raise ValueError("Forward packet did not request ACK")
    if isinstance(entries, bytes):
        unpacker = msgpack.Unpacker(raw=False, strict_map_key=False)
        unpacker.feed(entries)
        events = list(unpacker)
    else:
        events = entries
    records: list[dict] = []
    for event in events:
        if not isinstance(event, list) or len(event) != 2 or not isinstance(event[1], dict):
            raise ValueError("Invalid PackedForward event")
        body = event[1]
        if not isinstance(body.get("log"), str) or not isinstance(body.get("delivery_id"), str):
            raise ValueError("Forward event lacks log or delivery_id")
        records.append({"timestamp": event_timestamp(event[0]), "log": body["log"],
                        "delivery_id": body["delivery_id"]})
    return tag, records, chunk


def publish(producer: Producer, topic: str, records: list[dict], count: int) -> tuple[int, int]:
    delivered = 0
    failed = 0

    def callback(error, _message):
        nonlocal delivered, failed
        if error is None:
            delivered += 1
        else:
            failed += 1

    for record in records[:count]:
        envelope = {"timestamp": record["timestamp"], "log": record["log"]}
        producer.produce(topic, json.dumps(envelope).encode(),
                         headers={"delivery_id": record["delivery_id"].encode()},
                         on_delivery=callback)
    deadline = time.monotonic() + 12
    while delivered + failed < count and time.monotonic() < deadline:
        producer.poll(0.2)
    if delivered + failed < count:
        failed += count - delivered - failed
    return delivered, failed


def read_message(connection: socket.socket, *, raw: bool = False) -> object:
    unpacker = msgpack.Unpacker(raw=raw, strict_map_key=False,
                                max_buffer_size=16 * 1024 * 1024)
    while True:
        try:
            return next(unpacker)
        except StopIteration:
            payload = connection.recv(65536)
            if not payload:
                raise ValueError("Forward connection closed mid-packet") from None
            unpacker.feed(payload)


def authenticate(connection: socket.socket, shared_key: bytes) -> bool:
    nonce = secrets.token_bytes(16)
    # Fluent Bit treats a present (even empty) auth field as a request for
    # username/password authentication. Omit it for shared-key-only mode.
    connection.sendall(msgpack.packb(["HELO", {"nonce": nonce,
                                                "keepalive": False}]))
    ping = read_message(connection, raw=True)
    if (not isinstance(ping, list) or len(ping) != 6 or ping[0] != b"PING"
            or not isinstance(ping[1], bytes) or not isinstance(ping[2], bytes)
            or not isinstance(ping[3], bytes)):
        raise ValueError("Invalid Secure Forward PING")
    expected = hashlib.sha512(ping[2] + ping[1] + nonce + shared_key).hexdigest().encode()
    accepted = (hmac.compare_digest(expected, ping[3]) and ping[4] == b""
                and ping[5] == b"")
    hostname = "receiver.local"
    digest = hashlib.sha512(ping[2] + hostname.encode() + nonce + shared_key).hexdigest()
    connection.sendall(msgpack.packb(["PONG", accepted,
                                      "" if accepted else "authentication failed",
                                      hostname, digest]))
    return accepted


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--password-file", type=Path, required=True)
    parser.add_argument("--topic")
    parser.add_argument("--topic-map-file", type=Path)
    parser.add_argument("--mode", choices=("normal", "lose_ack_once", "partial_ten"),
                        default="normal")
    parser.add_argument("--bind", default="0.0.0.0")
    parser.add_argument("--tls-cert", type=Path)
    parser.add_argument("--tls-key", type=Path)
    parser.add_argument("--shared-key-file", type=Path)
    args = parser.parse_args()
    if not args.topic and not args.topic_map_file:
        parser.error("--topic or --topic-map-file is required")
    if any((args.tls_cert, args.tls_key, args.shared_key_file)) and not all(
            (args.tls_cert, args.tls_key, args.shared_key_file)):
        parser.error("TLS certificate, key and shared key must be supplied together")
    tls_context = None
    shared_key = None
    if args.tls_cert:
        tls_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls_context.minimum_version = ssl.TLSVersion.TLSv1_2
        tls_context.load_cert_chain(args.tls_cert, args.tls_key)
        shared_key = args.shared_key_file.read_bytes().strip()
    topics = (json.loads(args.topic_map_file.read_text(encoding="utf-8"))
              if args.topic_map_file else None)
    producer = Producer({
        "bootstrap.servers": "kafka:9092", "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanisms": "SCRAM-SHA-512", "sasl.username": "diploma-kafka-admin",
        "sasl.password": args.password_file.read_text(encoding="utf-8").strip(),
        "acks": "all", "message.timeout.ms": 3000,
    })
    first = True
    with socket.socket() as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((args.bind, 24224))
        listener.listen(4)
        print("receiver_ready", flush=True)
        while True:
            raw_connection, _peer = listener.accept()
            with raw_connection:
                raw_connection.settimeout(15)
                try:
                    connection = (tls_context.wrap_socket(raw_connection, server_side=True)
                                  if tls_context else raw_connection)
                    with connection:
                        if shared_key is not None and not authenticate(connection, shared_key):
                            print(json.dumps({"authentication_rejected": True}), flush=True)
                            continue
                        packet = read_message(connection)
                        tag, records, chunk = decode_packet(packet)
                        topic = topics[tag] if topics is not None else args.topic
                        count = min(10, len(records)) if first and args.mode == "partial_ten" else len(records)
                        delivered, failed = publish(producer, topic, records, count)
                        acked = (delivered == len(records) and failed == 0 and count == len(records)
                                 and not (first and args.mode == "lose_ack_once"))
                        if acked:
                            connection.sendall(msgpack.packb({"ack": chunk}))
                        print(json.dumps({"tag": tag, "count": len(records),
                                          "ids": [item["delivery_id"] for item in records],
                                          "delivered": delivered, "failed": failed,
                                          "acked": acked, "mode": args.mode if first else "normal"}),
                              flush=True)
                        first = False
                except Exception as exc:  # noqa: BLE001 -- test must report protocol failures.
                    print(json.dumps({"error": str(exc)}), flush=True)


if __name__ == "__main__":
    main()
