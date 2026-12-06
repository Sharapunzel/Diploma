"""Causal regressions for Tail stop/remove and credential replacement."""

from __future__ import annotations

import sys
import threading
import types
from pathlib import Path
from uuid import uuid4

import pytest

try:
    import msgpack  # noqa: F401
except ModuleNotFoundError:
    # These tests exercise durable control state without Forward serialization.
    sys.modules["msgpack"] = types.ModuleType("msgpack")

from managed_agent.fluent_config import SourceSpec
from managed_agent.runtime import TAIL_SKIP_WARNING, AgentRuntime
from managed_agent.state import State

OLD_INGEST = "synthetic-ingest-secret-before-rotation-0001"
OLD_CONTROL = "synthetic-control-secret-before-rotation-0001"
NEW_INGEST = "synthetic-ingest-secret-after-rotation-00002"
NEW_CONTROL = "synthetic-control-secret-after-rotation-00002"
DIAGNOSTIC = b"[warn] file=synthetic have long lines. Skipping long lines.\n"


class Child:
    def __init__(self) -> None:
        self.stopped = False

    def poll(self) -> int | None:
        return 0 if self.stopped else None

    def terminate(self) -> None:
        self.stopped = True

    def wait(self, *, timeout: float) -> int:
        return 0


def runtime(state: State, root: Path) -> AgentRuntime:
    agent = object.__new__(AgentRuntime)
    agent.state = state
    agent.state_dir = root
    agent.fluent_root = root / "fluent"
    agent.windows = False
    agent.fluent_user = None
    agent.processes = {}
    agent.process_started_monotonic = {}
    agent.process_logs = {}
    agent.process_log_offsets = {}
    agent.delivery_lock = threading.Lock()
    agent.delivery_progress = {}
    agent.receiver = object()
    agent._source_access = lambda _spec: {"status": "known", "readable": True}
    agent.observations = lambda: {"sources": []}
    return agent


def command(state: State, action: str, **fields: object) -> dict:
    revision = int(state.get("revision", "0") or "0")
    return {"agent_id": state.get("agent_id"), "command_id": str(uuid4()),
            "expected_revision": revision, "revision": revision + 1,
            "type": action, **fields}


def apply(agent: AgentRuntime, payload: dict) -> dict:
    assert agent.apply_command(payload)["status"] == "accepted"
    return agent.apply_command(payload)


def source_with_diagnostic(state: State, root: Path, *, status: str) -> SourceSpec:
    spec = SourceSpec(str(uuid4()), "file", str(root / "input.log"))
    state.put_source(spec, status, 1)
    state.set(f"tail_diag_offset:{spec.source_id}", "0")
    path = root / "fluent" / spec.source_id.replace("-", "") / "fluent-bit.log"
    path.parent.mkdir(parents=True)
    path.write_bytes(DIAGNOSTIC)
    return spec


def test_immediate_stop_persists_tail_warning_before_pause(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    state = State(tmp_path / "control.db")
    state.set("agent_id", str(uuid4()))
    spec = source_with_diagnostic(state, tmp_path, status="active")
    neighbor = SourceSpec(str(uuid4()), "file", str(tmp_path / "neighbor.log"))
    state.put_source(neighbor, "active", 1)
    agent = runtime(state, tmp_path)
    agent.processes[spec.source_id] = Child()
    agent.processes[neighbor.source_id] = Child()
    reports: list[dict] = []
    agent._report = lambda _id, _status, body: reports.append(body)
    monkeypatch.setattr("managed_agent.runtime.time.sleep", lambda _seconds: None)
    agent._start_source = lambda source, **_kwargs: agent.processes.__setitem__(
        source.source_id, Child())
    result = apply(agent, command(state, "stop_source", source_id=spec.source_id))
    assert result["status"] == "applied"
    assert state.source(spec.source_id)[1] == "paused"
    assert state.get(f"tail_skip_warning:{spec.source_id}") == TAIL_SKIP_WARNING
    assert state.get(f"tail_skip_warning:{neighbor.source_id}") is None
    assert neighbor.source_id in agent.processes
    assert sum(body.get("reason") == TAIL_SKIP_WARNING for body in reports) == 1
    agent._check_source_processes()
    assert sum(body.get("reason") == TAIL_SKIP_WARNING for body in reports) == 1
    state.close()


def test_paused_source_recovers_unscanned_tail_after_crash(tmp_path: Path) -> None:
    state = State(tmp_path / "control.db")
    spec = source_with_diagnostic(state, tmp_path, status="paused")
    state.close()
    state = State(tmp_path / "control.db")
    agent = runtime(state, tmp_path)
    agent._report = lambda *_args: None
    agent._check_source_processes()
    assert state.get(f"tail_skip_warning:{spec.source_id}") == TAIL_SKIP_WARNING
    assert state.source(spec.source_id)[1] == "paused"
    state.close()


def test_remove_reports_tail_skip_before_deleting_source(tmp_path: Path) -> None:
    state = State(tmp_path / "control.db")
    state.set("agent_id", str(uuid4()))
    spec = source_with_diagnostic(state, tmp_path, status="paused")
    agent = runtime(state, tmp_path)
    reports: list[dict] = []
    agent._report = lambda _id, _status, body: reports.append(body)
    result = apply(agent, command(state, "remove_source", source_id=spec.source_id))
    assert result["status"] == "applied"
    assert state.source(spec.source_id) is None
    assert any(body.get("source_id") == spec.source_id and
               body.get("reason") == TAIL_SKIP_WARNING for body in reports)
    state.close()


def test_missing_diagnostic_keeps_remove_pending_until_positive_warning(
        tmp_path: Path) -> None:
    state = State(tmp_path / "control.db")
    state.set("agent_id", str(uuid4()))
    spec = source_with_diagnostic(state, tmp_path, status="paused")
    path = tmp_path / "fluent" / spec.source_id.replace("-", "") / "fluent-bit.log"
    path.unlink()
    agent = runtime(state, tmp_path)
    agent._report = lambda *_args: None
    payload = command(state, "remove_source", source_id=spec.source_id)
    assert apply(agent, payload)["status"] == "waiting"
    assert state.source(spec.source_id) is not None
    assert state.get(f"tail_diag_unavailable:{spec.source_id}") == "1"
    path.write_bytes(DIAGNOSTIC)
    assert agent.apply_command(payload)["status"] == "applied"
    assert state.source(spec.source_id) is None
    state.close()


def test_never_started_prepared_source_can_be_removed_without_tail_log(
        tmp_path: Path) -> None:
    state = State(tmp_path / "control.db")
    state.set("agent_id", str(uuid4()))
    spec = SourceSpec(str(uuid4()), "file", str(tmp_path / "input.log"))
    state.put_source(spec, "prepared", 1)
    agent = runtime(state, tmp_path)
    assert apply(agent, command(state, "remove_source",
                                source_id=spec.source_id))["status"] == "applied"
    assert state.source(spec.source_id) is None
    state.close()


def credential_runtime(root: Path) -> tuple[State, AgentRuntime]:
    root.mkdir(exist_ok=True)
    (root / "ingest.secret").write_text(OLD_INGEST, encoding="utf-8")
    (root / "control.secret").write_text(OLD_CONTROL, encoding="utf-8")
    state = State(root / "control.db")
    state.set("agent_id", str(uuid4()))
    state.set("revision", "0")
    agent = runtime(state, root)
    agent._start_receiver = lambda: None
    return state, agent


def assert_old_credentials(root: Path) -> None:
    assert (root / "ingest.secret").read_text(encoding="utf-8") == OLD_INGEST
    assert (root / "control.secret").read_text(encoding="utf-8") == OLD_CONTROL


def test_compound_credential_request_is_rejected_before_file_write(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    state, agent = credential_runtime(tmp_path / "state")
    writes: list[str] = []
    from managed_agent import runtime as runtime_module
    original = runtime_module.private_file

    def write(path: Path, data: bytes, **kwargs: object) -> None:
        writes.append(path.name)
        if path.name == "control.secret":
            raise OSError("synthetic second write failure")
        original(path, data, **kwargs)

    monkeypatch.setattr(runtime_module, "private_file", write)
    payload = command(state, "replace_credentials", credentials={
        "ingest_secret": NEW_INGEST, "control_secret": NEW_CONTROL})
    result = apply(agent, payload)
    assert result["status"] == "failed"
    assert writes == []
    assert_old_credentials(tmp_path / "state")
    assert agent.apply_command(payload) == result
    state.close()


@pytest.mark.parametrize("field,filename,new", [
    ("ingest_secret", "ingest.secret", NEW_INGEST),
    ("control_secret", "control.secret", NEW_CONTROL),
])
def test_single_credential_write_failure_keeps_old_value(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        field: str, filename: str, new: str) -> None:
    state, agent = credential_runtime(tmp_path / "state")
    from managed_agent import runtime as runtime_module
    original = runtime_module.private_file

    def write(path: Path, data: bytes, **kwargs: object) -> None:
        if path.name == filename:
            raise OSError("synthetic write failure")
        original(path, data, **kwargs)

    monkeypatch.setattr(runtime_module, "private_file", write)
    payload = command(state, "replace_credentials", credentials={field: new})
    result = apply(agent, payload)
    assert result["status"] == "waiting"
    assert_old_credentials(tmp_path / "state")
    assert state.get("revision") == "0"
    assert agent.apply_command(payload)["status"] == "waiting"
    monkeypatch.setattr(runtime_module, "private_file", original)
    assert agent.apply_command(payload)["status"] == "applied"
    assert (tmp_path / "state" / filename).read_text(encoding="utf-8") == new
    state.close()


def test_interrupted_single_rotation_replays_after_restart(tmp_path: Path) -> None:
    root = tmp_path / "state"
    state, agent = credential_runtime(root)
    agent.receiver = None
    payload = command(state, "replace_credentials",
                      credentials={"ingest_secret": NEW_INGEST})
    assert agent.apply_command(payload)["status"] == "accepted"

    def interrupt() -> None:
        raise KeyboardInterrupt

    agent._start_receiver = interrupt
    with pytest.raises(KeyboardInterrupt):
        agent.apply_command(payload)
    assert state.command(payload["command_id"])[0] == "accepted"
    assert state.get("revision") == "0"
    state.close()

    state = State(root / "control.db")
    agent = runtime(state, root)
    agent._start_receiver = lambda: None
    assert agent.apply_command(payload)["status"] == "applied"
    assert (root / "ingest.secret").read_text(encoding="utf-8") == NEW_INGEST
    assert (root / "control.secret").read_text(encoding="utf-8") == OLD_CONTROL
    assert agent.apply_command(payload)["status"] == "applied"
    state.close()


def test_ingest_rotation_waits_when_receiver_cannot_start(tmp_path: Path) -> None:
    root = tmp_path / "state"
    state, agent = credential_runtime(root)
    agent.receiver = None
    payload = command(state, "replace_credentials",
                      credentials={"ingest_secret": NEW_INGEST})

    def reject_start() -> None:
        raise RuntimeError("synthetic receiver outage")

    agent._start_receiver = reject_start
    assert apply(agent, payload)["status"] == "waiting"
    assert state.get("revision") == "0"
    assert (root / "ingest.secret").read_text(encoding="utf-8") == NEW_INGEST
    agent._start_receiver = lambda: None
    assert agent.apply_command(payload)["status"] == "applied"
    state.close()


def test_single_rotation_with_active_queued_source_does_not_touch_queue(
        tmp_path: Path) -> None:
    root = tmp_path / "state"
    state, agent = credential_runtime(root)
    source = SourceSpec(str(uuid4()), "file", str(tmp_path / "input.log"))
    state.put_source(source, "active", 1)
    agent.processes[source.source_id] = Child()
    queue = agent._source_dir(source.source_id) / "storage" / "chunk.flb"
    queue.parent.mkdir(parents=True)
    queue.write_bytes(b"synthetic-unconfirmed-chunk")
    payload = command(state, "replace_credentials",
                      credentials={"ingest_secret": NEW_INGEST})
    result = apply(agent, payload)
    assert result["status"] == "applied"
    assert queue.read_bytes() == b"synthetic-unconfirmed-chunk"
    assert state.source(source.source_id)[1] == "active"
    assert agent.processes[source.source_id].poll() is None
    assert (root / "ingest.secret").read_text(encoding="utf-8") == NEW_INGEST
    state.close()
