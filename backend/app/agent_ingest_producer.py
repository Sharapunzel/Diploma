"""Broker-confirmed, bounded Kafka writes for managed HTTPS agents."""

from __future__ import annotations

import threading
from collections import defaultdict
from time import monotonic
from typing import Protocol
from uuid import UUID

from confluent_kafka import KafkaException


class DeliveryProducer(Protocol):
    def publish(self, topic: str, agent_id: UUID, source_id: UUID,
                records: list[dict], timeout: float = 30) -> bool: ...


class ConfluentDeliveryProducer:
    def __init__(self, bootstrap: str, username: str, password: str,
                 protocol: str = "SASL_PLAINTEXT", ca_file: str | None = None):
        from confluent_kafka import Producer

        if protocol not in {"SASL_PLAINTEXT", "SASL_SSL"}:
            raise ValueError("unsupported internal Kafka security protocol")
        if protocol == "SASL_SSL" and not ca_file:
            raise ValueError("Kafka CA certificate is required")
        options = {
            "bootstrap.servers": bootstrap,
            "security.protocol": protocol,
            "sasl.mechanism": "SCRAM-SHA-512",
            "sasl.username": username,
            "sasl.password": password,
            "enable.idempotence": False,
            "acks": "all",
            "allow.auto.create.topics": False,
            "delivery.timeout.ms": 30000,
            "message.max.bytes": 7 * 1024 * 1024,
        }
        if protocol == "SASL_SSL":
            options["ssl.ca.location"] = ca_file
            options["ssl.endpoint.identification.algorithm"] = "https"
        self.client = Producer(options)
        self._inflight_lock = threading.Lock()
        self._inflight: dict[tuple[str, str], list[threading.Event]] = defaultdict(list)
        self._stop = threading.Event()
        self._poller = threading.Thread(target=self._poll, daemon=True)
        self._poller.start()

    def _poll(self) -> None:
        while not self._stop.is_set():
            self.client.poll(0.1)

    def publish(self, topic: str, agent_id: UUID, source_id: UUID,
                records: list[dict], timeout: float = 30) -> bool:
        keys = [(topic, str(record["delivery_id"])) for record in records]
        own = {key: threading.Event() for key in keys}
        with self._inflight_lock:
            previous = [event for key in keys for event in self._inflight[key]
                        if not event.is_set()]
            for key, event in own.items():
                self._inflight[key].append(event)

        def finish(key: tuple[str, str]) -> None:
            event = own[key]
            event.set()
            with self._inflight_lock:
                flights = self._inflight[key]
                flights.remove(event)
                if not flights:
                    del self._inflight[key]

        complete = threading.Event()
        lock = threading.Lock()
        failed = False

        def callback(error, _message, key: tuple[str, str]) -> None:
            nonlocal failed
            with lock:
                failed |= error is not None
            finish(key)
            if all(event.is_set() for event in own.values()):
                complete.set()

        deadline = monotonic() + timeout
        for event in previous:
            if not event.wait(max(0, deadline - monotonic())):
                for key in keys:
                    finish(key)
                return False
        for index, record in enumerate(records):
            key = keys[index]
            headers = [
                ("diploma-agent-id", str(agent_id).encode("ascii")),
                ("diploma-source-id", str(source_id).encode("ascii")),
                ("diploma-delivery-id", str(record["delivery_id"]).encode("ascii")),
            ]
            if record.get("origin_path") is not None:
                headers.extend([
                    ("diploma-origin-path", record["origin_path"].encode("utf-8")),
                    ("diploma-origin-offset", str(record["origin_offset"]).encode("ascii")),
                ])
            if record.get("payload_too_large") is True:
                headers.append(("diploma-payload-too-large", b"1"))
                value = b""
            else:
                import json

                value = json.dumps({"timestamp": record["timestamp"], "log": record["log"]},
                                   ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            try:
                self.client.produce(topic, value=value,
                                    key=str(record["delivery_id"]).encode("ascii"),
                                    headers=headers,
                                    on_delivery=lambda error, message, item=key: callback(
                                        error, message, item))
            except (BufferError, ValueError, KafkaException):
                for unqueued in keys[index:]:
                    finish(unqueued)
                return False
        if not complete.wait(max(0, deadline - monotonic())):
            return False
        with lock:
            return not failed

    def close(self) -> None:
        self._stop.set()
        self._poller.join(timeout=2)
