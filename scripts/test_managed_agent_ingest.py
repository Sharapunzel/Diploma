"""Permanent causal checks for the broker-confirmed HTTPS client boundary."""

from __future__ import annotations

import json
from uuid import uuid4

import httpx
import pytest

from managed_agent import control, ingest
from managed_agent.fluent_config import SourceSpec
from managed_agent.sample import publish_records
from managed_agent.state import State as AgentState


class State:
    def __init__(self, agent_id: str):
        self.meta = {"agent_id": agent_id, "server": "https://localhost:8443",
                     "ca_path": ""}

    def get(self, key: str):
        return self.meta.get(key)


def records(count: int):
    return [{"delivery_id": str(uuid4()), "timestamp": "2026-12-02T00:00:00Z",
             "log": "same text"} for _ in range(count)]


@pytest.mark.parametrize("log", [
    "a" * 1024 * 1024,
    "\\" * 600_000,
    '"' * 600_000,
    "🙂" * 250_000,
], ids=["ascii", "slashes", "quotes", "multibyte"])
def test_source_utf8_boundary_survives_https_json_expansion(log):
    agent_id, source_id = str(uuid4()), str(uuid4())
    batch = records(1)
    batch[0]["log"] = log
    chunks = ingest.split_batches(agent_id, source_id, "work", batch)
    assert len(chunks) == 1
    assert len(chunks[0][1]) <= ingest.MAX_BODY
    assert json.loads(chunks[0][1])["records"][0]["log"] == log


def test_control_character_expansion_keeps_queue_unconfirmed():
    agent_id, source_id = str(uuid4()), str(uuid4())
    batch = records(1)
    batch[0]["log"] = "\x01" * 700_000
    with pytest.raises(ingest.IngestUnavailable, match="HTTPS body limit"):
        ingest.split_batches(agent_id, source_id, "work", batch)
    assert batch[0]["log"] == "\x01" * 700_000


def test_partial_and_lost_reply_repeat_same_ids_without_topic(tmp_path, monkeypatch):
    agent_id, source_id = str(uuid4()), str(uuid4())
    secret = tmp_path / "ingest.secret"
    secret.write_text("s" * 40, encoding="utf-8")
    sent = []

    def handler(request):
        body = json.loads(request.content)
        assert request.url.path == ingest.PATH
        assert "topic" not in body
        assert request.headers["authorization"] == "Bearer " + "s" * 40
        sent.append(body)
        if len(sent) == 1:
            return httpx.Response(503)
        if len(sent) == 2:
            raise httpx.ReadError("lost reply")
        return httpx.Response(200, json={"protocol_version": ingest.PROTOCOL,
                                         "batch_id": body["batch_id"],
                                         "confirmed_records": len(body["records"])})

    transport = httpx.MockTransport(handler)
    monkeypatch.setattr(ingest, "_client", lambda *_args, **_kwargs:
                        httpx.Client(base_url="https://localhost:8443",
                                     transport=transport))
    client = ingest.IngestClient(State(agent_id), secret)
    batch = records(50)
    for _ in range(2):
        with pytest.raises(ingest.IngestUnavailable):
            client.send(source_id, "work", batch)
    assert client.send(source_id, "work", batch) == 50
    assert len({record["delivery_id"] for record in batch}) == 50
    assert len({sent[0]["batch_id"], sent[1]["batch_id"], sent[2]["batch_id"]}) == 1
    assert all([record["delivery_id"] for record in attempt["records"]] ==
               [record["delivery_id"] for record in batch] for attempt in sent)


def test_lost_enrollment_reply_reuses_private_verifier(tmp_path, monkeypatch):
    state = AgentState(tmp_path / "agent.db")
    secret = tmp_path / "control.secret"
    attempts = []

    def handler(request):
        attempts.append(json.loads(request.content))
        if len(attempts) == 1:
            raise httpx.ReadError("reply lost")
        return httpx.Response(200, json={
            "protocol_version": control.PROTOCOL, "agent_id": str(uuid4()),
            "control_secret": "c" * 40, "ingest_secret": "i" * 40,
            "revision": 0,
        })

    monkeypatch.setattr(control, "_client", lambda *_args, **_kwargs:
                        httpx.Client(base_url="https://localhost:8443",
                                     transport=httpx.MockTransport(handler)))
    with pytest.raises(httpx.ReadError):
        control.enroll(state, "https://localhost:8443", None, secret, "synthetic-code")
    nonce = tmp_path / "enrollment.nonce"
    assert nonce.is_file() and not secret.exists()
    assert control.enroll(state, "https://localhost:8443", None, secret,
                          "synthetic-code") == state.get("agent_id")
    assert attempts[0]["verifier"] == attempts[1]["verifier"]
    assert not nonce.exists()
    state.close()


def test_limits_marker_rejection_and_full_confirmation(tmp_path, monkeypatch):
    agent_id, source_id = str(uuid4()), str(uuid4())
    batch = records(260)
    batch[0]["log"] = "x" * (ingest.MAX_RECORD + 1)
    chunks = ingest.split_batches(agent_id, source_id, "work", batch)
    assert [count for _, _, count in chunks] == [128, 128, 4]
    assert all(len(payload) <= ingest.MAX_BODY for _, payload, _ in chunks)
    assert json.loads(chunks[0][1])["records"][0]["payload_too_large"] is True
    assert "log" not in json.loads(chunks[0][1])["records"][0]

    secret = tmp_path / "ingest.secret"
    secret.write_text("s" * 40, encoding="utf-8")
    statuses = [401, 200]

    def handler(request):
        body = json.loads(request.content)
        status = statuses.pop(0)
        return httpx.Response(status, json={"batch_id": body["batch_id"],
                                            "confirmed_records": 0})

    monkeypatch.setattr(ingest, "_client", lambda *_args, **_kwargs:
                        httpx.Client(base_url="https://localhost:8443",
                                     transport=httpx.MockTransport(handler)))
    client = ingest.IngestClient(State(agent_id), secret)
    with pytest.raises(ingest.IngestRejected) as rejected:
        client.send(source_id, "work", records(1))
    assert rejected.value.status == 401
    with pytest.raises(ingest.IngestUnavailable, match="incomplete"):
        client.send(source_id, "work", records(1))


def test_sample_replay_keeps_ids_for_same_run_and_separates_equal_lines():
    source_id, draft_id, sample_run_id = (str(uuid4()) for _ in range(3))
    spec = SourceSpec(source_id, "file", "/synthetic.log")
    sent = []

    class Capture:
        def send(self, _source_id, _kind, batch, **_kwargs):
            sent.append([record["delivery_id"] for record in batch])
            return len(batch)

    for _ in range(2):
        outcome = publish_records(spec, ["same", "same"], 8, "end",
                                  draft_id=draft_id, sample_run_id=sample_run_id,
                                  ingest=Capture())
        assert outcome["status"] == "applied"
    assert sent[0] == sent[1]
    assert sent[0][0] != sent[0][1]


def test_connection_and_incomplete_confirmation_keep_batch_unconfirmed(tmp_path, monkeypatch):
    agent_id, source_id = str(uuid4()), str(uuid4())
    secret = tmp_path / "ingest.secret"
    secret.write_text("s" * 40, encoding="utf-8")
    batch = records(2)
    attempts = []

    def handler(request):
        body = json.loads(request.content)
        attempts.append(body)
        if len(attempts) == 1:
            raise httpx.ConnectError("connection refused")
        if len(attempts) == 2:
            return httpx.Response(429)
        if len(attempts) == 3:
            return httpx.Response(200, json={"protocol_version": ingest.PROTOCOL,
                                             "batch_id": body["batch_id"],
                                             "confirmed_records": 1})
        return httpx.Response(200, json={"protocol_version": ingest.PROTOCOL,
                                         "batch_id": body["batch_id"],
                                         "confirmed_records": 2})

    monkeypatch.setattr(ingest, "_client", lambda *_args, **_kwargs:
                        httpx.Client(base_url="https://localhost:8443",
                                     transport=httpx.MockTransport(handler)))
    client = ingest.IngestClient(State(agent_id), secret)
    for _ in range(3):
        with pytest.raises(ingest.IngestUnavailable):
            client.send(source_id, "work", batch)
    assert client.send(source_id, "work", batch) == 2
    assert len({attempt["batch_id"] for attempt in attempts}) == 1
    assert all([record["delivery_id"] for record in attempt["records"]] ==
               [record["delivery_id"] for record in batch] for attempt in attempts)


def test_http_413_splits_with_stable_record_ids(tmp_path, monkeypatch):
    agent_id, source_id = str(uuid4()), str(uuid4())
    secret = tmp_path / "ingest.secret"
    secret.write_text("s" * 40, encoding="utf-8")
    batch = records(4)
    received = []

    def handler(request):
        body = json.loads(request.content)
        received.append(body)
        if len(body["records"]) > 2:
            return httpx.Response(413)
        return httpx.Response(200, json={"protocol_version": ingest.PROTOCOL,
                                         "batch_id": body["batch_id"],
                                         "confirmed_records": len(body["records"])})

    monkeypatch.setattr(ingest, "_client", lambda *_args, **_kwargs:
                        httpx.Client(base_url="https://localhost:8443",
                                     transport=httpx.MockTransport(handler)))
    assert ingest.IngestClient(State(agent_id), secret).send(source_id, "work", batch) == 4
    assert [len(body["records"]) for body in received] == [4, 2, 2]
    child_ids = [record["delivery_id"] for body in received[1:]
                 for record in body["records"]]
    assert child_ids == [record["delivery_id"] for record in batch]


def test_endpoint_switch_waits_for_old_channel_report_ack(tmp_path):
    state = AgentState(tmp_path / "agent.db")
    command_id = str(uuid4())
    state.save_registration(str(uuid4()), "https://old.example", "")
    state.accept_command(command_id, 1, {"type": "update_endpoint"})
    seq = state.finish_command(command_id, "applied", {}, 1,
                               {"command_id": command_id, "status": "applied"},
                               pending_endpoint=("https://new.example", ""))
    assert state.get("server") == "https://old.example"
    assert state.next_report()[0] == seq
    state.close()
    state = AgentState(tmp_path / "agent.db")
    assert state.get("server") == "https://old.example"
    state.acknowledge_report(seq)
    assert state.get("server") == "https://new.example"
    assert state.get("endpoint_pending_seq") is None
    state.close()
