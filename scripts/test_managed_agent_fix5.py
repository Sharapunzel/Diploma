"""Causal regressions for Tail boundaries and permanent HTTPS rejection."""

from __future__ import annotations

import queue
import sys
import threading
import types
from pathlib import Path
from uuid import uuid4

import pytest

try:
    import msgpack  # noqa: F401
except ModuleNotFoundError:
    # These lifecycle tests do not serialize Forward packets.
    sys.modules["msgpack"] = types.ModuleType("msgpack")

from managed_agent.fluent_config import TAIL_BUFFER_MAX_SIZE_BYTES, SourceSpec, render
from managed_agent.runtime import AgentRuntime, _tail_skip_diagnostic
from managed_agent.state import State


def test_tail_config_has_finite_buffer_with_skip_without_truncate(tmp_path: Path):
    selector = tmp_path / "unicode-😀" / "*.log"
    spec = SourceSpec(str(uuid4()), "glob", str(selector))
    config = render(spec, state_dir=tmp_path, ca_file=tmp_path / "ca.pem",
                    shared_key="a" * 64, receiver_port=24224, windows=True)
    assert TAIL_BUFFER_MAX_SIZE_BYTES > 1024 * 1024
    assert "Buffer_Max_Size 2M" in config
    assert "Skip_Long_Lines On" in config
    assert "Truncate_Long_Lines Off" in config
    assert "Windows.Path_Encoding utf8" in config
    assert "😀" in config
    assert "    Path " + str(selector) in config


def test_tail_skip_diagnostic_detected_across_reads(tmp_path: Path):
    path = tmp_path / "fluent-bit.log"
    path.write_bytes(b"[warn] file=synthetic have long lines. Skipping long li")
    exceeded, offset = _tail_skip_diagnostic(tmp_path, 0)
    assert not exceeded and offset == 0
    with path.open("ab") as handle:
        handle.write(b"nes.\n")
    exceeded, offset = _tail_skip_diagnostic(tmp_path, offset)
    assert exceeded and offset >= 0


@pytest.mark.parametrize("status", [401, 403, 413])
def test_permanent_rejection_stops_child_before_fault_and_resume(
        tmp_path: Path, status: int):
    source = SourceSpec(str(uuid4()), "file", str(tmp_path / "input.log"))
    state = State(tmp_path / "control.db")
    state.put_source(source, "active", 1)
    runtime = object.__new__(AgentRuntime)
    runtime.state = state
    runtime.processes = {source.source_id: object()}
    runtime.pending_ingest_faults = queue.SimpleQueue()
    runtime.fault_event = threading.Event()
    runtime._report = lambda *_args, **_kwargs: None
    events: list[str] = []

    def stop(source_id: str) -> None:
        events.append("stop")
        assert source_id == source.source_id
        runtime.processes.pop(source_id)

    runtime._stop_source_process = stop
    runtime._on_ingest_rejected(source.source_id, status)
    assert state.source(source.source_id)[1] == "active"
    assert events == []
    runtime._process_ingest_faults()
    assert events == ["stop"]
    assert state.source(source.source_id)[1] == "faulted"
    assert source.source_id not in runtime.processes
    assert str(status) in state.get(f"source_failure:{source.source_id}")
    state.close()
