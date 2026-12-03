"""Causal host checks for FIX-TASK-51-1 process and observation boundaries."""

from __future__ import annotations

import argparse
import queue
import shutil
import subprocess
import sys
import threading
import time
import types
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
try:
    import msgpack  # noqa: F401
except ModuleNotFoundError:
    # This host-only lifecycle probe does not encode or decode Forward data.
    sys.modules["msgpack"] = types.ModuleType("msgpack")

from managed_agent.fluent_config import SourceSpec
from managed_agent.forward import ForwardReceiver
from managed_agent.runtime import AgentRuntime, SourceStartError, _read_state
from managed_agent.sample import collect
from managed_agent.state import State


class FakeProcess:
    def __init__(self, code: int | None, output=None):
        self.code = code
        if output is not None and code is None:
            output.write(b"[2026/12/02] [ info] [sp] stream processor started\n")

    def poll(self) -> int | None:
        return self.code


def _runtime(root: Path) -> AgentRuntime:
    runtime = object.__new__(AgentRuntime)
    runtime.receiver = object()
    runtime.processes = {}
    runtime.process_logs = {}
    runtime.process_log_offsets = {}
    runtime.pending_ingest_faults = queue.SimpleQueue()
    runtime.fault_event = threading.Event()
    runtime.ingest_client = object()
    runtime.windows = False
    runtime.fluent_user = None
    runtime.fluent_bin = root / "fluent-bit"
    runtime._source_dir = lambda _source_id: root  # type: ignore[method-assign]
    runtime._render_source = lambda _spec, drain=False: root / "fluent.conf"  # type: ignore[method-assign]
    runtime._fluent_identity = lambda **_kwargs: {}  # type: ignore[method-assign]
    return runtime


def run(run_root: Path) -> None:
    project = Path(__file__).resolve().parent.parent
    run_root = run_root.resolve(strict=True)
    if not run_root.is_relative_to(project / ".test_runs" / "runs"):
        raise ValueError("FIX probe requires isolated run directory")
    root = run_root / ("fix-probe-" + uuid4().hex)
    root.mkdir()
    try:
        source = SourceSpec(str(uuid4()), "file", str(root / "input.log"), "test")
        source_file = root / "input.log"
        source_file.write_text("synthetic\n", encoding="utf-8")
        runtime = _runtime(root)
        with patch("managed_agent.runtime.subprocess.Popen",
                   side_effect=lambda *args, **kwargs: FakeProcess(2)):
            try:
                runtime._start_source(source)
            except SourceStartError as error:
                assert "exited during startup (2)" in error.reason
            else:
                raise AssertionError("instant Fluent Bit exit accepted")
        assert not runtime.processes and not runtime.process_logs
        with patch("managed_agent.runtime.subprocess.Popen",
                   side_effect=lambda *args, **kwargs: FakeProcess(
                       None, kwargs["stdout"])):
            runtime._start_source(source)
        assert source.source_id in runtime.processes
        runtime.processes[source.source_id].code = 9
        runtime.state = State(root / "control.db")
        runtime.state.put_source(source, "active", 1)
        runtime.state.set("agent_id", str(uuid4()))
        reported = []
        runtime._report = lambda *args: reported.append(args)  # type: ignore[method-assign]
        runtime._check_source_processes()
        assert runtime.state.source(source.source_id)[1] == "faulted"
        assert "(9)" in runtime.state.get(f"source_failure:{source.source_id}")
        assert reported and not runtime.processes
        runtime.state.close()

        second = SourceSpec(str(uuid4()), "file", str(source_file), "test")
        runtime = _runtime(root)
        runtime.state = State(root / "restart.db")
        runtime.state.put_source(source, "active", 1)
        runtime.state.put_source(second, "active", 1)
        runtime.state.set("agent_id", str(uuid4()))
        runtime.stop_event = threading.Event()
        runtime.stop_event.set()
        runtime._start_receiver = lambda: None  # type: ignore[method-assign]
        started = []

        def start(spec, **_kwargs):
            started.append(spec.source_id)
            if spec.source_id == source.source_id:
                raise SourceStartError("Fluent Bit exited during startup (2)")

        runtime._start_source = start  # type: ignore[method-assign]
        runtime._report = lambda *args: reported.append(args)  # type: ignore[method-assign]
        runtime.serve()
        assert set(started) == {source.source_id, second.source_id}
        assert runtime.state.source(source.source_id)[1] == "faulted"
        assert runtime.state.source(second.source_id)[1] == "active"
        runtime.state.close()

        for kind, plugin in (("file", "tail"), ("glob", "tail"),
                             ("journald", "systemd"), ("winevtlog", "winevtlog")):
            log = root / "fluent-bit.log"
            log.write_text(f"{plugin}.0 paused (storage buf overlimit 1)\n",
                           encoding="utf-8")
            assert _read_state(root, kind)["status"] == "paused"
            with log.open("a", encoding="utf-8") as handle:
                handle.write(f"{plugin}.0 resume (storage buf overlimit 1)\n")
            assert _read_state(root, kind)["status"] == "reading"
        runtime = _runtime(root)
        runtime.access_cache = {}
        runtime.access_pending = {}
        runtime.access_lock = threading.Lock()
        source_file.unlink()
        assert runtime._source_access(source)["reason"] == "source file absent"
        glob_spec = SourceSpec(str(uuid4()), "glob", str(root / "missing-*.log"), "test")
        assert runtime._source_access(glob_spec)["reason"] == "no matching files"
        source_file.write_text("synthetic\n", encoding="utf-8")
        runtime.access_cache.clear()
        with patch("managed_agent.runtime.os.access", return_value=False):
            assert runtime._source_access(source)["reason"] == "source access denied"

        slow_spec = SourceSpec(str(uuid4()), "glob", str(root / "slow-*.log"),
                               "test")

        def slow_glob(_selector):
            time.sleep(3)
            return iter(())

        with patch("managed_agent.runtime.glob.iglob", side_effect=slow_glob):
            before = time.monotonic()
            assert runtime._source_access(slow_spec)["reason"] == \
                "source access check timed out"
            assert time.monotonic() - before < 2.5
            before = time.monotonic()
            assert runtime._source_access(slow_spec)["reason"] == \
                "source access check timed out"
            assert time.monotonic() - before < 0.2
            assert len(runtime.access_pending) == 1
        time.sleep(1.2)
        assert runtime._source_access(slow_spec)["reason"] == "no matching files"

        journal = SourceSpec(str(uuid4()), "journald", "task51-test.service", "test")
        actual_popen = subprocess.Popen

        def fake_journal(command, **kwargs):
            assert command[0] == "journalctl"
            return actual_popen([sys.executable, "-c",
                                 "import sys;sys.stderr.write('insufficient permissions')"],
                                **kwargs)

        with patch("managed_agent.sample.subprocess.Popen", side_effect=fake_journal):
            try:
                collect(journal)
            except OSError:
                pass
            else:
                raise AssertionError("inaccessible journal returned empty sample")
        with patch("managed_agent.sample.subprocess.Popen",
                   side_effect=lambda command, **kwargs: actual_popen(
                       [sys.executable, "-c", "pass"], **kwargs)):
            records, _, reason = collect(journal)
        assert records == [] and reason == "end_of_available_history"
        runtime = _runtime(root)
        runtime.state_dir = root
        runtime.state = State(root / "journal-control.db")
        runtime.state.put_source(journal, "prepared", 0)
        runtime._share_source_directory = lambda path: path.mkdir(  # type: ignore[method-assign]
            parents=True, exist_ok=True)
        identity_flags = []
        runtime._fluent_identity = lambda **kwargs: identity_flags.append(  # type: ignore[method-assign]
            kwargs) or {}
        completed = subprocess.CompletedProcess([], 0,
            stdout=b'{"records":[],"content_bytes":0,"reason":"end_of_available_history"}')
        with patch("managed_agent.runtime.subprocess.run", return_value=completed), \
             patch("managed_agent.runtime.publish_records", return_value={"status": "applied"}):
            runtime._sample({"source_id": journal.source_id,
                             "draft_id": str(uuid4()), "sample_run_id": str(uuid4())})
        assert identity_flags == [{"journal_access": True}]
        runtime.state.close()

        receiver = object.__new__(ForwardReceiver)
        receiver._stop = threading.Event()
        receiver.stopped = threading.Event()
        receiver.stopped.set()
        receiver._listener = None
        receiver._threads_lock = threading.Lock()
        receiver._connections = set()
        receiver._shutdown_error = None
        release = threading.Event()
        worker = threading.Thread(target=lambda: release.wait(3.5))
        receiver._threads = {worker}
        worker.start()
        started_at = time.monotonic()
        receiver.stop()
        assert time.monotonic() - started_at >= 3.3
        credentials_root = root / "credential-state"
        credentials_root.mkdir()
        old = "synthetic-old-https-secret-1234567890"
        new = "synthetic-new-https-secret-1234567890"
        credential_file = credentials_root / "ingest.secret"
        credential_file.write_text(old, encoding="utf-8")
        runtime = _runtime(root)
        runtime.state_dir = credentials_root
        runtime.state = State(credentials_root / "control.db")
        agent_id = str(uuid4())
        runtime.state.set("agent_id", agent_id)
        runtime.state.set("revision", "0")
        runtime.state.set("test_mode", "1")
        runtime.observations = dict  # type: ignore[method-assign]
        started = []
        runtime._start_receiver = lambda: started.append(  # type: ignore[method-assign]
            credential_file.read_text(encoding="utf-8"))
        command = {"agent_id": agent_id, "command_id": str(uuid4()),
                   "expected_revision": 0, "revision": 1,
                   "type": "replace_credentials", "credentials": {"ingest_secret": new}}
        assert runtime.apply_command(command)["status"] == "accepted"
        assert runtime.apply_command(command)["status"] == "applied"
        assert started == [new] and credential_file.read_text() == new
        invalid = {**command, "command_id": str(uuid4()), "revision": 2,
                   "expected_revision": 1, "credentials": {"kafka": "not-permitted"}}
        assert runtime.apply_command(invalid)["status"] == "accepted"
        assert runtime.apply_command(invalid)["status"] == "failed"
        assert credential_file.read_text() == new
        runtime.state.close()
        print("FIX process/observations: instant exit rejected, late crash reported, "
              "neighbor starts, journal sample identity and denial distinguished, "
              "journal pause/resume parsed, bounded file/glob/access causes "
              "visible, receiver waits beyond old 3-second boundary, "
              "HTTPS credentials replace atomically and Kafka settings are rejected")
    finally:
        shutil.rmtree(root)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", type=Path, required=True)
    run(parser.parse_args().run)
