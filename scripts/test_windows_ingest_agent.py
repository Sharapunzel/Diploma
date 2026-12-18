"""Windows agent reports, independent of the pipeline and its speed."""

import os
import sqlite3
import threading
import time
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock
from uuid import uuid4

import httpx
import pytest

from managed_agent import control
from managed_agent.fluent_config import SourceSpec
from managed_agent.history import MAX_INITIAL_SCAN_BYTES
from managed_agent.state import State
from scripts.windows_ingest_agent import AgentProbe, control_observations


@pytest.fixture
def enrolled(tmp_path, monkeypatch):
    """Use actual report handling and card projections over an in-memory repository."""
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "backend"))
    from app.api.v1.endpoints.agent_control import Report
    from app.schemas.telemetry import AgentTelemetry, SourceTelemetry
    from app.services.implementations.ingest_telemetry import IngestTelemetryReadService
    from app.services.implementations.managed_agents import ManagedAgentService

    path = tmp_path / "input.jsonl"
    path.write_bytes(b"same\nsame\nnext\n")
    agent = SimpleNamespace(id=uuid4(), report_seq=0, desired_revision=1, applied_revision=0,
                            revoked_at=None, name="Test", host_name="test", os_kind="windows")
    entry = SimpleNamespace(id=uuid4(), agent_id=agent.id, source_id=uuid4(), warning=None,
                            first_started_at=None, initial_history=None, state="activating",
                            last_read_boundary=None, last_read_progress_at=None,
                            last_delivery_observed_at=None, last_delivery_received_at=None,
                            desired_revision=1, applied_revision=1, drain_warning=None,
                            created_at=datetime.now(UTC))
    command = SimpleNamespace(id=uuid4(), agent_id=agent.id, revision=1, input_id=entry.id,
                              kind="activate_source", state="pending")
    directory = tmp_path / "fluent" / entry.id.hex
    directory.mkdir(parents=True)
    repo = Mock()
    repo.agent.return_value = agent
    repo.input.return_value = entry
    repo.command.return_value = command
    repo.commands.return_value = []
    repo.agent_inputs.return_value = [entry]
    repo.agent_input_count.return_value = 1
    repo.source_context.return_value = (entry, agent, SimpleNamespace(normalizer_id=uuid4()))
    repo.state.return_value = None
    repo.latest_source_command.return_value = repo.latest_command.return_value = command
    service = ManagedAgentService(repo)
    read = IngestTelemetryReadService(repo)
    reports = []
    secret = tmp_path / "control.secret"
    secret.write_text("a" * 64, encoding="ascii")

    def report(request):
        assert request.url.path == "/api/v1/agent-control/report"
        assert request.headers["authorization"] == "Bearer " + "a" * 64
        body = Report.model_validate_json(request.content).model_dump(mode="json")
        assert body["agent_id"] == str(agent.id) and body["observations"]
        reports.append(body)
        return httpx.Response(200, json=service.report(agent, body))

    def request(method, url, *, timeout):
        assert method == "GET" and 0 < timeout <= 5
        if url == f"/ingest-telemetry/agents/{agent.id}":
            return AgentTelemetry.model_validate(read.agent(agent.id, 25, 0)).model_dump()
        assert url == f"/ingest-telemetry/sources/{entry.source_id}"
        return SourceTelemetry.model_validate(read.source(entry.source_id)).model_dump()

    api = SimpleNamespace(origin="https://127.0.0.1:23456", request=request)
    monkeypatch.setattr(control, "_client", lambda origin, ca: httpx.Client(
        base_url=origin, transport=httpx.MockTransport(report)))
    with closing(State(tmp_path / "control.db")) as state:
        state.save_registration(str(agent.id), "https://localhost:23456", str(directory / "ca.pem"))
        state.set("revision", "1")
        assert control_observations(state)["service"] == "running"

        def bind(kind):
            entry.selector = str(path if kind == "file" else path.with_name("*.jsonl"))
            entry.kind = kind
            spec = SourceSpec(str(entry.id), kind, entry.selector)
            state.put_source(spec, "starting", 1)
            state.bind_source(spec.source_id, str(entry.source_id))
            return AgentProbe(state, spec, path, api, activation=str(command.id))

        yield SimpleNamespace(bind=bind, agent=agent, entry=entry, command=command, path=path,
                              directory=directory, state=state, api=api, reports=reports,
                              other_client=control.ControlClient(state, secret))


def _process():
    return SimpleNamespace(is_running=Mock(return_value=True), create_time=time.time)


def _cursor(test, offset):
    with closing(sqlite3.connect(test.directory / "cursor.db")) as db:
        db.execute("CREATE TABLE IF NOT EXISTS in_tail_files(name TEXT PRIMARY KEY, inode, offset)")
        db.execute("INSERT OR REPLACE INTO in_tail_files VALUES (?,1,?)", (str(test.path), offset))
        db.commit()


def _start(test, kind="file"):
    probe = test.bind(kind)
    child = _process()
    _cursor(test, 10)
    (test.directory / "fluent-bit.log").write_bytes(
        b"[sp] stream processor started\ntail.0 paused (storage buf overlimit 1/1)\n")
    probe.started(child)
    assert test.reports[0]["command_id"] == str(test.command.id)
    assert test.entry.state == "active" and test.entry.initial_history["state"] == "captured"
    return probe, child


@pytest.mark.parametrize("paused", [True, False])
def test_file_evidence_requires_the_captured_file_and_actual_progress(paused):
    from scripts.windows_ingest_agent import _file_evidence

    file = {"path": "input.jsonl", "inode": 123, "size": 9, "record_count": 3, "last_record_start": 6}
    cursor = {"path": file["path"], "inode": file["inode"], "offset": 3 if paused else 9}
    row = {"initial_history": {"state": "captured", "files": [file]},
           "initial_files_status": {"state": "known"}, "read_boundary": {"files": [cursor]}}
    count = 1 if paused else 3
    proof = {"path": file["path"], "inode": file["inode"], "initial_size": 9, "initial_record_count": 3,
             "last_record_start": 6, "read_offset": cursor["offset"], "confirmed_initial_records": count,
             "processed_offset": 0 if paused else 6, "initial_last_record_saved": not paused}

    def verified(**overrides):
        card = {"history": {"files": [{**proof, **overrides}]}}
        return _file_evidence(card, row, count, paused=paused)

    assert verified()
    for change in ({"path": "new"}, {"inode": 124}, {"initial_size": 10}, {"read_offset": 6},
                   {"confirmed_initial_records": 2}, {"initial_last_record_saved": paused}):
        assert not verified(**change)
    if not paused:
        assert not verified(processed_offset=3)
    row["initial_history"] = {"state": "unknown", "reason": "initial_bytes_limit"}
    assert not verified()


@pytest.mark.parametrize("stale", ["agent", "source"])
@pytest.mark.parametrize("limited", [False, True])
def test_pause_waits_for_matching_histories_on_both_cards(monkeypatch, stale, limited):
    from scripts import windows_ingest_agent as agent

    probe = object.__new__(AgentProbe)
    probe.path = Mock()
    probe.path.stat.return_value.st_size = MAX_INITIAL_SCAN_BYTES + 1 if limited else 9
    probe.paused_cursor = 3
    reason = "initial_bytes_limit" if limited else "initial_read_incomplete"
    probe.last_observations = {"sources": [{"initial_history": {"reason": reason if limited else None}}]}
    correct = {"input_state": "paused", "pending": {"state": "known", "value": 0},
               "processing": {"state": "known", "value": {"totals": {"complete": 1}}},
               "history": {"code": "unconfirmed", "reason": reason}}
    prior = {**correct, "history": {"code": "processing", "reason": "reading_initial_files"}}
    probe._cards = Mock(side_effect=[
        ({"sources": [prior if stale == "agent" else correct]}, prior if stale == "source" else correct),
        ({"sources": [correct]}, correct),
    ])
    clock = [0]
    monkeypatch.setattr(agent, "time", SimpleNamespace(perf_counter=lambda: clock[-1],
                                                      sleep=lambda wait: clock.append(clock[-1] + wait)))
    monkeypatch.setattr(agent, "_file_evidence", lambda *args, **kwargs: True)
    result = probe.paused_history(1)
    assert result["wait_s"] == 1 and probe._cards.call_count == 2
    assert result["agent"]["verified"] and result["source"]["verified"]
    assert result["captured"] is not limited
    assert result["agent"]["reason"] == result["source"]["reason"] == reason


@pytest.mark.parametrize("kind", ["file", "glob"])
def test_retry_pause_and_resume_inside_existing_file(enrolled, kind):
    t = enrolled
    probe, child = _start(t, kind)
    storage = t.directory / "storage"
    storage.mkdir()
    chunk = storage / "data.flb"
    chunk.write_bytes(b"queued")
    retry = probe.report("retry", child, expected=0)
    assert retry["confirmed"] is None and retry["queue"] == 6 and retry["last_delivery"] is None
    assert retry["input_state"] == "active" and retry["running"] and retry["read_state"] == "paused"
    rows = [{"origin_offset": i, "origin_path": str(t.path)} for i in (0, 5, 10)]
    probe.confirm(probe.spec.tag, rows[:2])
    chunk.unlink()
    (t.directory / "fluent-bit.log").write_bytes(b"tail.0 resume (storage buf overlimit 0/1)\n")
    reading = probe.report("reading", child, expected=2)
    assert reading["read_state"] == "reading" and reading["last_delivery"]
    child.is_running.return_value = False
    t.entry.state = "paused"
    t.state.set_source_status(str(t.entry.id), "paused")
    paused = probe.report("paused")
    assert paused["cursor"] == 10 < t.path.stat().st_size
    assert not paused["running"] and paused["read_state"] == "stopped" and paused["queue"] == 0
    assert paused["last_read"] == reading["last_read"] == retry["last_read"]
    t.state.queue_report({"status": "observation", "observations": probe.observations(),
                          "revision": 1, "observed_at": datetime.now(UTC).isoformat()})
    with pytest.raises(RuntimeError, match="pending control report"):
        probe.report("paused")
    assert t.other_client.send_next_report()
    t.entry.state = "active"
    t.state.set_source_status(str(t.entry.id), "active")
    child = _process()
    probe.started(child)
    with pytest.raises(RuntimeError, match="resume progress"):
        probe.report("resumed", child)
    _cursor(t, 15)
    probe.confirm(probe.spec.tag, rows[2:])
    resumed = probe.report("resumed", child, expected=3)
    assert resumed["cursor"] == 15 and resumed["confirmed"] == 3
    assert resumed["last_read"] > paused["last_read"]
    assert resumed["last_delivery"] > paused["last_delivery"]
    assert probe.report("drained", child, expected=3)["queue"] == 0
    assert [r["report_seq"] for r in t.reports] == list(range(1, len(t.reports) + 1))
    assert t.state.next_report() is None


@pytest.mark.parametrize("bad_card", ["nested", "direct"])
@pytest.mark.parametrize("damage", ["processing", "storage"])
def test_each_received_card_is_audited_against_its_own_checkpoint(enrolled, bad_card, damage):
    from scripts.windows_ingest_telemetry import audit_source, telemetry_summary

    probe, child = _start(enrolled)
    request = enrolled.api.request
    database = MagicMock()
    audit = SimpleNamespace(source_id=enrolled.entry.source_id, database=database)
    audit.audit_source = lambda *args, **kwargs: audit_source(audit, *args, **kwargs)
    db = database.engine.connect.return_value.__enter__.return_value
    db.execute.return_value.mappings.return_value.one_or_none.side_effect = [
        {"topic_identity": "generation", "expected_complete": n, "expected_partial": 0,
         "expected_failed": 0, "records": n,
         "partitions": {"0": {"committed": n, "low": 0, "high": n}}}
        for n in (1, 2)]

    def cards(*args, **kwargs):
        body = request(*args, **kwargs)
        name, card, n = (("nested", body["sources"][0], 1) if "sources" in body
                         else ("direct", body, 2))
        stamp = f"2026-12-17T00:00:0{n}+00:00"
        copies = {"unique_available_events": n, "hot_copies": n, "archived_copies": n,
                  "released_hot_copies": 0, "unarchived_events": 0}
        total = n
        if name == bad_card:
            if damage == "processing":
                total -= 1
            else:
                copies["archived_copies"] += 1
        card.update(measured_at=stamp, pending={"state": "known", "observed_at": stamp, "value": 0},
                    processing={"state": "known", "value": {"totals": {"complete": total}}},
                    storage={"state": "known", "value": copies, "observed_at": stamp})
        return body

    enrolled.api.request = cards
    samples = []
    probe.report("reading", child, audit=audit, samples=samples)
    assert [row["expected_complete"] for row in samples] == [1, 2]
    assert samples[0]["api_after"] <= samples[1]["api_at"]
    assert telemetry_summary(samples)["mismatches"] == 1
    assert telemetry_summary(samples)["storage_mismatches"] == int(damage == "storage")


@pytest.mark.parametrize("damage,reason", [
    ("source", "cards disagree"), ("both", "queue_bytes"),
    ("stale", "report freshness"), ("prior", "last report time"),
    ("regression", "cursor regression"),
])
def test_disagreement_stale_receipt_or_cursor_regression_aborts(enrolled, damage, reason):
    t = enrolled
    probe, child = _start(t)
    prior = probe.report("reading", child)
    request = t.api.request

    def bad_card(*args, **kwargs):
        result = request(*args, **kwargs)
        card = result["sources"][0] if "sources" in result else result
        if damage == "both" or (damage == "source" and "sources" not in result):
            card["agent"]["value"]["queue_bytes"]["value"] += 1
        elif damage == "stale":
            card["agent"]["state"] = "stale"
        elif damage == "prior":
            at = prior["received_at"]
            if "sources" in result:
                result["last_report_received_at"] = result["service"]["received_at"] = at
            card["agent"]["received_at"] = at
            for field in card["agent"]["value"].values():
                field["received_at"] = at
        return result

    if damage == "regression":
        _cursor(t, 5)
    t.api.request = bad_card
    with pytest.raises(RuntimeError, match=reason):
        probe.report("reading", child)


@pytest.mark.parametrize("kind", ["file", "glob"])
def test_native_large_file_is_read_while_initial_completeness_is_unknown(enrolled, kind):
    if os.name != "nt" or not os.environ.get("DIPLOMA_WINDOWS_FLUENT_BIT"):
        pytest.skip("Requires Windows and a pinned test copy of Fluent Bit 5.2.1")
    from windows_ingest_performance import (
        FLUENT_DLL_SHA256,
        FLUENT_EXE_SHA256,
        Delivery,
        receiver_for,
        sha256,
        tail,
    )

    binary = Path(os.environ["DIPLOMA_WINDOWS_FLUENT_BIT"]).resolve(strict=True)
    assert binary.is_relative_to(Path(__file__).resolve().parents[1] / ".test_runs/runs")
    assert sha256(binary) == FLUENT_EXE_SHA256
    assert sha256(binary.with_suffix(".dll")) == FLUENT_DLL_SHA256
    t = enrolled
    with t.path.open("ab") as stream:
        stream.write((b"x" * 1023 + b"\n") * (MAX_INITIAL_SCAN_BYTES // 1024))
    assert t.path.stat().st_size > 16 * 1024 * 1024
    probe = t.bind(kind)
    entered, release, acked = threading.Event(), threading.Event(), threading.Event()
    delivery = Delivery(t.state, reuse=True)
    delivery.agent = probe

    def hold(input_id, rows):
        assert input_id == probe.spec.source_id
        entered.set()
        assert release.wait(15)
        return len(rows)

    def ack(tag, rows):
        probe.confirm(tag, rows)
        acked.set()

    delivery.deliver, delivery.ack = hold, ack
    with receiver_for(probe.spec, t.directory, delivery, case="windows-final") as config, tail(
            binary, t.directory, config, os.environ) as (child, _):
        try:
            probe.started(child)
            assert entered.wait(10)
            pending = probe.report("reading", child, expected=0)
            assert pending["queue"] > 0 and pending["running"]
            assert pending["initial_reason"] == "initial_bytes_limit"
        finally:
            release.set()
        assert acked.wait(10)
        active = probe.report("reading", child)
        assert active["confirmed"] > 0 and active["cursor"] >= pending["cursor"]
        assert active["initial_reason"] == "initial_bytes_limit"
        assert active["input_state"] == "active" and active["history"] != "complete"
