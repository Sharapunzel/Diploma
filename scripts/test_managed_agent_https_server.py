"""Causal HTTPS acknowledgement and retry probe with a test Kafka callback."""

from __future__ import annotations

import json
from collections import Counter
from typing import ClassVar
from uuid import uuid4

import pytest

from managed_agent.control import enroll
from managed_agent.ingest import IngestClient, IngestRejected, IngestUnavailable
from managed_agent.state import State
from scripts import managed_agent_control_server as server_module


class Producer:
    delivered: ClassVar[list[str]] = []

    def __init__(self, _config):
        pass

    def produce(self, _topic, _value, *, headers, on_delivery):
        self.delivered.append(headers["delivery_id"].decode())
        on_delivery(None, None)

    def flush(self, _timeout):
        return 0


def test_partial_and_unknown_https_result_repeat_original_ids(tmp_path, monkeypatch):
    monkeypatch.setattr(server_module, "Producer", Producer)
    Producer.delivered = []
    source_id = str(uuid4())
    with server_module.ControlTestServer(tmp_path / "server",
                                         producer_config={"test": "broker"},
                                         source_topics={source_id: "work"}) as server:
        state = State(tmp_path / "agent" / "control.db")
        try:
            enroll(state, server.url, server.ca,
                   tmp_path / "agent" / "control.secret", server.state.code)
            client = IngestClient(state, tmp_path / "agent" / "ingest.secret")
            batch = [{"delivery_id": str(uuid4()), "timestamp": "2026-12-02T00:00:00Z",
                      "log": "same independent line"} for _ in range(50)]
            server.state.ingest_mode = "partial10"
            with pytest.raises(IngestUnavailable):
                client.send(source_id, "work", batch)
            assert len(Producer.delivered) == 10
            server.state.ingest_mode = "lost_response"
            with pytest.raises(IngestUnavailable):
                client.send(source_id, "work", batch)
            assert client.send(source_id, "work", batch) == 50
            counts = Counter(Producer.delivered)
            assert len(counts) == 50
            assert len(Producer.delivered) == 110
            assert sum(value - 1 for value in counts.values()) == 60
            assert all(attempt == [record["delivery_id"] for record in batch]
                       for attempt in server.state.ingest_attempts[1:])
            server.state.ingest_mode = "unauthorized"
            with pytest.raises(IngestRejected) as error:
                client.send(source_id, "work", batch[:1])
            assert error.value.status == 401
            with pytest.raises(IngestRejected) as error:
                client.send(str(uuid4()), "work", batch[:1])
            assert error.value.status == 403
        finally:
            state.close()


def test_short_single_record_413_keeps_original_and_no_confirmation(tmp_path, monkeypatch):
    monkeypatch.setattr(server_module, "Producer", Producer)
    Producer.delivered = []
    source_id = str(uuid4())
    with server_module.ControlTestServer(tmp_path / "server",
                                         producer_config={"test": "broker"},
                                         source_topics={source_id: "work"}) as server:
        state = State(tmp_path / "agent" / "control.db")
        try:
            enroll(state, server.url, server.ca,
                   tmp_path / "agent" / "control.secret", server.state.code)
            client = IngestClient(state, tmp_path / "agent" / "ingest.secret")
            record = {"delivery_id": str(uuid4()),
                      "timestamp": "2026-12-02T00:00:00Z", "log": "valid short record"}
            server.state.ingest_mode = "too_large"
            with pytest.raises(IngestRejected) as rejected:
                client.send(source_id, "work", [record])
            assert rejected.value.status == 413
            assert not Producer.delivered
            assert not server.state.ingest_attempts
            assert client.send(source_id, "work", [record]) == 1
            assert Producer.delivered == [record["delivery_id"]]
        finally:
            state.close()


def test_oversized_marker_remains_explicit_error_signal(tmp_path, monkeypatch):
    seen = []

    class MarkerProducer:
        def __init__(self, _config):
            pass

        def produce(self, _topic, value, *, headers, on_delivery):
            seen.append((json.loads(value), headers))
            on_delivery(None, None)

        def flush(self, _timeout):
            return 0

    monkeypatch.setattr(server_module, "Producer", MarkerProducer)
    source_id = str(uuid4())
    with server_module.ControlTestServer(tmp_path / "server",
                                         producer_config={"test": "broker"},
                                         source_topics={source_id: "work"}) as server:
        state = State(tmp_path / "agent" / "control.db")
        try:
            enroll(state, server.url, server.ca,
                   tmp_path / "agent" / "control.secret", server.state.code)
            client = IngestClient(state, tmp_path / "agent" / "ingest.secret")
            delivery_id = str(uuid4())
            record = {"delivery_id": delivery_id,
                      "timestamp": "2026-12-02T00:00:00Z",
                      "log": "x" * (1024 * 1024 + 1)}
            assert client.send(source_id, "work", [record]) == 1
            assert len(seen) == 1
            value, headers = seen[0]
            assert value == {"timestamp": record["timestamp"], "log": ""}
            assert headers["delivery_id"] == delivery_id.encode()
            assert headers["payload_too_large"] == b"true"
        finally:
            state.close()
