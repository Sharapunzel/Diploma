"""Durable Tail skip warning and source lifecycle regression."""

from __future__ import annotations

import sys
import threading
import time
import types
from pathlib import Path
from uuid import uuid4

try:
    import msgpack  # noqa: F401
except ModuleNotFoundError:
    # This test observes the supervisor and SQLite state, not Forward I/O.
    sys.modules["msgpack"] = types.ModuleType("msgpack")

from managed_agent.fluent_config import SourceSpec
from managed_agent.runtime import TAIL_SKIP_WARNING, AgentRuntime
from managed_agent.state import State


class RunningChild:
    def poll(self) -> None:
        return None


def runtime_with_source(state: State, root: Path, source: SourceSpec) -> AgentRuntime:
    runtime = object.__new__(AgentRuntime)
    runtime.state = state
    runtime.fluent_root = root / "fluent"
    runtime.processes = {source.source_id: RunningChild()}
    runtime.process_started_monotonic = {source.source_id: time.monotonic()}
    runtime.started_monotonic = time.monotonic()
    runtime.process_log_offsets = {
        source.source_id: int(state.get(f"tail_diag_offset:{source.source_id}", "0"))}
    runtime.delivery_lock = threading.Lock()
    runtime.delivery_progress = {}
    runtime.receiver = object()
    runtime._source_access = lambda _source: {"status": "known", "readable": True}
    return runtime


def test_tail_skip_warning_survives_crash_and_remains_source_scoped(tmp_path: Path):
    source = SourceSpec(str(uuid4()), "file", str(tmp_path / "input.log"))
    neighbor = SourceSpec(str(uuid4()), "file", str(tmp_path / "neighbor.log"))
    state_path = tmp_path / "control.db"
    state = State(state_path)
    state.set("agent_id", str(uuid4()))
    state.put_source(source, "active", 1)
    state.put_source(neighbor, "active", 1)
    state.set(f"tail_diag_offset:{source.source_id}", "0")
    directory = tmp_path / "fluent" / source.source_id.replace("-", "")
    directory.mkdir(parents=True)
    (directory / "fluent-bit.log").write_text(
        "[warn] file=synthetic have long lines. Skipping long lines.\n",
        encoding="utf-8")
    # Simulate the supervisor crashing before it inspected the child log.
    state.close()

    state = State(state_path)
    runtime = runtime_with_source(state, tmp_path, source)
    runtime._check_source_processes()
    assert state.source(source.source_id)[1] == "active"
    assert state.get(f"tail_skip_warning:{source.source_id}") == TAIL_SKIP_WARNING
    report = state.next_report()[1]
    warning = next(row for row in report["observations"]["sources"]
                   if row["source_id"] == source.source_id)["tail_warning"]
    assert warning == {"reason": TAIL_SKIP_WARNING}
    assert state.get(f"tail_skip_warning:{neighbor.source_id}") is None
    state.close()

    state = State(state_path)
    runtime = runtime_with_source(state, tmp_path, source)
    observed = next(row for row in runtime.observations()["sources"]
                    if row["source_id"] == source.source_id)
    assert observed["tail_warning"] == warning
    state.delete_source(source.source_id)
    assert state.get(f"tail_skip_warning:{source.source_id}") is None
    assert state.get(f"tail_diag_offset:{source.source_id}") is None
    state.close()
