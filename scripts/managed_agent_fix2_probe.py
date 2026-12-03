"""Causal regressions for faulted-source drain and interrupted enrollment."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
import types
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
try:
    import msgpack  # noqa: F401
except ModuleNotFoundError:
    sys.modules["msgpack"] = types.ModuleType("msgpack")

from managed_agent.control import ControlClient, ControlError, enroll
from managed_agent.fluent_config import SourceSpec
from managed_agent.runtime import AgentRuntime
from managed_agent.state import State, private_file


class Reply:
    status_code = 200

    def __init__(self, body: dict[str, object]):
        self.body = body

    def json(self) -> dict[str, object]:
        return self.body


class EnrollmentServer:
    def __init__(self):
        self.responses: list[dict[str, object]] = []

    def __enter__(self) -> EnrollmentServer:
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def post(self, _path: str, *, json: dict[str, str]) -> Reply:
        assert json["code"].startswith("synthetic-")
        body = {"protocol_version": "agent_control_v1", "agent_id": str(uuid4()),
                "control_secret": "synthetic-control-secret-" + uuid4().hex,
                "revision": 0}
        self.responses.append(body)
        return Reply(body)


def enrollment_boundaries(root: Path) -> None:
    for boundary in ("secret", "agent_id", "revision", "server", "ca_path",
                     "registration_status", "committed"):
        directory = root / boundary
        state_path = directory / "control.db"
        secret_path = directory / "control.secret"
        state = State(state_path)
        server = EnrollmentServer()
        try:
            with patch("managed_agent.control._client", return_value=server):
                if boundary == "secret":
                    def interrupt_secret(path: Path, data: bytes) -> None:
                        private_file(path, data)
                        raise RuntimeError("synthetic interruption")

                    interruption = patch("managed_agent.control.private_file",
                                         side_effect=interrupt_secret)
                elif boundary == "committed":
                    original = state.save_registration

                    def interrupt_after_commit(*args: str) -> None:
                        original(*args)
                        raise RuntimeError("synthetic interruption")

                    interruption = patch.object(state, "save_registration",
                                                side_effect=interrupt_after_commit)
                else:
                    original_field = state._set_registration_field

                    def interrupt_field(key: str, value: str) -> None:
                        original_field(key, value)
                        if key == boundary:
                            raise RuntimeError("synthetic interruption")

                    interruption = patch.object(state, "_set_registration_field",
                                                side_effect=interrupt_field)
                with interruption:
                    try:
                        enroll(state, "https://synthetic.invalid", None, secret_path,
                               "synthetic-first")
                    except RuntimeError:
                        pass
                    else:
                        raise AssertionError(f"{boundary} interruption did not fire")
        finally:
            state.close()
        reopened = State(state_path)
        try:
            if boundary == "committed":
                client = ControlClient(reopened, secret_path)
                assert client.agent_id == server.responses[0]["agent_id"]
                assert secret_path.read_text() == server.responses[0]["control_secret"]
                with patch("managed_agent.control._client", return_value=server):
                    try:
                        enroll(reopened, "https://synthetic.invalid", None,
                               secret_path, "synthetic-second")
                    except ControlError:
                        pass
                    else:
                        raise AssertionError("committed registration was replaced")
                assert len(server.responses) == 1
            else:
                try:
                    ControlClient(reopened, secret_path)
                except ControlError:
                    pass
                else:
                    raise AssertionError(f"{boundary} partial state accepted")
                with patch("managed_agent.control._client", return_value=server):
                    agent_id = enroll(reopened, "https://synthetic.invalid", None,
                                      secret_path, "synthetic-second")
                assert len(server.responses) == 2
                assert agent_id == server.responses[1]["agent_id"]
                assert agent_id != server.responses[0]["agent_id"]
                assert ControlClient(reopened, secret_path).agent_id == agent_id
                assert secret_path.read_text() == server.responses[1]["control_secret"]
        finally:
            reopened.close()
    legacy = root / "legacy-partial"
    partial = State(legacy / "control.db")
    partial_secret = legacy / "control.secret"
    try:
        partial.set("agent_id", str(uuid4()))
        private_file(partial_secret, b"synthetic-orphan-secret")
        server = EnrollmentServer()
        with patch("managed_agent.control._client", return_value=server):
            recovered_id = enroll(partial, "https://synthetic.invalid", None,
                                  partial_secret, "synthetic-retry")
        assert recovered_id == server.responses[0]["agent_id"]
        assert ControlClient(partial, partial_secret).agent_id == recovered_id
    finally:
        partial.close()


class FakeProcess:
    def __init__(self, code: int | None):
        self.code = code

    def poll(self) -> int | None:
        return self.code


def faulted_queue(root: Path, action: str) -> None:
    directory = root / action
    state = State(directory / "control.db")
    first = SourceSpec("00000000-0000-4000-8000-000000000001", "file",
                       str(directory / "first.log"), "synthetic-first")
    neighbor = SourceSpec("00000000-0000-4000-8000-000000000002", "file",
                          str(directory / "neighbor.log"), "synthetic-second")
    chunk = directory / first.source_id / "storage" / "chunk.0"
    chunk.parent.mkdir(parents=True)
    chunk.write_bytes(b"synthetic-undelivered-record")
    state.put_source(first, "active", 0)
    if action == "stop_all_sources":
        state.put_source(neighbor, "active", 0)
    agent_id = str(uuid4())
    state.set("agent_id", agent_id)
    state.set("revision", "0")
    runtime = object.__new__(AgentRuntime)
    runtime.state = state
    runtime.processes = {first.source_id: FakeProcess(9)}
    runtime.process_logs = {}
    runtime._source_dir = lambda source_id: directory / source_id  # type: ignore[method-assign]
    runtime._report = lambda *_args: None  # type: ignore[method-assign]
    runtime.observations = lambda: {}  # type: ignore[method-assign]
    runtime._stop_source_process = lambda source_id: runtime.processes.pop(  # type: ignore[method-assign]
        source_id, None)
    broker_up = False

    def start(spec: SourceSpec, *, drain: bool = False) -> None:
        assert drain
        runtime.processes[spec.source_id] = FakeProcess(None)
        if broker_up and spec.source_id == first.source_id:
            chunk.unlink()

    runtime._start_source = start  # type: ignore[method-assign]
    runtime._check_source_processes()
    assert state.source(first.source_id)[1] == "faulted"
    command = {"agent_id": agent_id, "command_id": str(uuid4()),
               "expected_revision": 0, "revision": 1, "type": action}
    if action == "remove_source":
        command["source_id"] = first.source_id
    assert runtime.apply_command(command)["status"] == "accepted"
    clock = [0.0]

    def tick() -> float:
        clock[0] += 1
        return clock[0]

    try:
        with patch("managed_agent.runtime.time.monotonic", side_effect=tick), \
             patch("managed_agent.runtime.time.sleep", return_value=None):
            waiting = runtime.apply_command(command)
            assert waiting["status"] == "waiting"
            assert chunk.read_bytes() == b"synthetic-undelivered-record"
            assert state.source(first.source_id) is not None
            assert state.get("revision") == "0"
            if action == "stop_all_sources":
                assert state.source(neighbor.source_id)[1] == "paused"
            broker_up = True
            applied = runtime.apply_command(command)
        assert applied["status"] == "applied"
        assert not chunk.exists()
        assert state.get("revision") == "1"
        if action == "remove_source":
            assert state.source(first.source_id) is None
        else:
            assert state.source(first.source_id)[1] == "paused"
    finally:
        state.close()


def run(run_root: Path) -> None:
    project = Path(__file__).resolve().parent.parent
    run_root = run_root.resolve(strict=True)
    if not run_root.is_relative_to(project / ".test_runs" / "runs"):
        raise ValueError("FIX-2 probe requires isolated run directory")
    root = run_root / ("fix2-probe-" + uuid4().hex)
    root.mkdir()
    try:
        enrollment_boundaries(root)
        faulted_queue(root, "stop_all_sources")
        faulted_queue(root, "remove_source")
        print(json.dumps({"enrollment_boundaries": 7,
                          "faulted_queue_commands": 2,
                          "waiting_keeps_source_and_chunk": True,
                          "recovery_applies": True}))
    finally:
        shutil.rmtree(root)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", type=Path, required=True)
    run(parser.parse_args().run)
