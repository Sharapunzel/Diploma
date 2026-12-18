"""Verify Windows profile observations through agent_control_v1 and both user APIs."""

from __future__ import annotations

import json
import threading
import time
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

from managed_agent.control import ControlClient
from managed_agent.fluent_config import SourceSpec
from managed_agent.history import MAX_INITIAL_SCAN_BYTES, initial_files
from managed_agent.runtime import AgentRuntime
from managed_agent.state import State

_RUNS = Path(__file__).resolve().parents[1] / ".test_runs" / "runs"


def _require(ok, field: str) -> None:
    if not ok:
        # Never include the report, paths, registration or raw records in diagnostics.
        raise RuntimeError(f"Windows agent telemetry mismatch: {field}")


def _file_evidence(card, row, expected, *, paused):
    """Match this single-file fixture to the original capture and the last Tail report."""
    initial = row["initial_history"]
    history = card["history"]
    if (initial["state"] != "captured" or len(initial["files"]) != 1
            or row["initial_files_status"]["state"] != "known" or len(history["files"]) != 1):
        return False
    file, = initial["files"]
    cursor, = row["read_boundary"]["files"]
    progress, = history["files"]
    size = file["size"]
    if paused:
        if not (0 < cursor["offset"] < size and expected < file["record_count"]):
            return False
    elif (cursor["offset"] != size or file["record_count"] != expected
          or progress["processed_offset"] != file["last_record_start"]):
        return False
    return (progress["path"] == cursor["path"] == file["path"]
            and progress["inode"] == cursor["inode"] == file["inode"]
            and progress["initial_size"] == size
            and progress["last_record_start"] == file["last_record_start"]
            and progress["initial_record_count"] == file["record_count"]
            and progress["confirmed_initial_records"] == expected
            and progress["initial_last_record_saved"] is (not paused)
            and progress["read_offset"] == cursor["offset"])


class _ProfileRuntime(AgentRuntime):
    """Keep the real observations, progress and outbox, without SCM or changing ACLs."""

    def __init__(self, state: State):
        self.state = state
        self.state_dir = state.path.parent
        self.fluent_root = self.state_dir / "fluent"
        self.started_monotonic = time.monotonic()
        self.processes = {}
        self.process_started_monotonic = {}
        self.receiver = None
        self.delivery_lock = threading.Lock()
        self.delivery_progress = {}
        self.access_lock = threading.Lock()
        self.access_pending = {}
        self.access_cache = {}
        # Tail runs as the profile user. Let _source_access_check use os.access
        # as this same user, without starting a restricted LocalSystem child.
        self.windows = False
        self.fluent_user = None


def control_observations(state: State) -> dict:
    """Prepare/sample reports, before attaching the first work process."""
    return _ProfileRuntime(state).observations()


class AgentProbe(_ProfileRuntime):
    """One enrolled file or glob in the disposable managed-development profile."""

    def __init__(self, state: State, spec: SourceSpec, path: Path, api, *, activation: str):
        super().__init__(state)
        server = urlsplit(state.get("server") or "")
        self.agent_id = state.get("agent_id")
        self.source_id = state.bound_source_id(spec.source_id)
        self.spec, self.path, self.api = spec, path, api
        self.activation = activation
        self.previous = None
        self.last_observations = None
        self.child = None
        self.paused_cursor = None
        self.history_key = f"initial_history:{spec.source_id}"
        secret = self.state_dir / "control.secret"
        selector = path if spec.kind == "file" else path.with_name("*.jsonl")
        _require(self.agent_id and self.source_id and activation
                 and server.scheme == "https" and server.hostname == "localhost" and server.port
                 and api.origin == f"https://127.0.0.1:{server.port}"
                 and state.path.resolve().is_relative_to(_RUNS)
                 and secret.resolve().parent == self.state_dir
                 and Path(state.get("ca_path") or "").resolve().is_relative_to(_RUNS)
                 and spec.kind in {"file", "glob"} and Path(spec.selector) == selector
                 and path.resolve().parent == self.state_dir and path.is_file()
                 and len(state.sources()) == 1 and state.sources()[0][0] == spec
                 and state.get(self.history_key) is None, "profile binding")
        self.control = ControlClient(state, secret)
        self.state.set(self.history_key, json.dumps(initial_files(spec)))

    def started(self, fluent) -> None:
        """Attach each live child. Only the first successful start activates the input."""
        key = self.spec.source_id
        _require(fluent.is_running() and (self.child is None or not self.child.is_running()),
                 "Tail process")
        self.child = fluent
        self.processes[key] = SimpleNamespace(poll=lambda: None if fluent.is_running() else 1)
        self.process_started_monotonic[key] = time.monotonic() - max(0, time.time() - fluent.create_time())
        if self.activation is None:
            return
        # Same startup signal and initial boundary transition as AgentRuntime._start_source.
        log = self._source_dir(key) / "fluent-bit.log"
        deadline = time.monotonic() + 5
        while fluent.is_running() and time.monotonic() < deadline:
            if log.is_file():
                with log.open("rb") as stream:
                    if b"[sp] stream processor started" in stream.read(65536):
                        break
            time.sleep(0.05)
        else:
            raise RuntimeError("No Windows Tail startup observation")
        time.sleep(0.25)
        _require(fluent.is_running(), "first Tail start")
        history = json.loads(self.state.get(self.history_key))
        if history["state"] == "prepared":
            history["state"] = "captured"
            self.state.set(self.history_key, json.dumps(history))
        self.state.set(f"first_started:{key}", "1")
        self.state.set_source_status(key, "active")
        self._send(self.activation)
        self.activation = None

    def confirm(self, tag: str, records: list[dict]) -> None:
        """Called only by ForwardReceiver after sending its whole-group ACK."""
        _require(tag == self.spec.tag and records, "Forward ACK")
        self._on_confirmed(tag, records)

    def _send(self, command_id=None):
        # A separate ControlClient handles the profile's ordered commands on
        # this same thread. Neither client may consume the other's pending report.
        _require(self.state.next_report() is None, "pending control report")
        self._report(command_id, "applied" if command_id else "observation", {})
        seq, body = self.state.next_report()
        _require(self.control.send_next_report() and self.state.next_report() is None,
                 "unconfirmed control report")
        return seq, body["observations"]

    def _cards(self, local, deadline_at=None):
        from windows_ingest_telemetry import get_card

        start = time.perf_counter()
        agent = get_card(self.api, f"/ingest-telemetry/agents/{self.agent_id}", 5, deadline_at)
        between = time.perf_counter()
        source = get_card(self.api, f"/ingest-telemetry/sources/{self.source_id}", 5, deadline_at)
        end = time.perf_counter()
        self._check_cards(agent, source, local)
        return agent, source, start, between, end

    def audit_drained(self, audit, samples, expected, *, deadline_at):
        # A retry reads the next materialization of the same delivered report.
        # Do not publish another observation to manufacture progress.
        local = self.last_observations
        agent, source, start, between, end = self._cards(local, deadline_at)
        for card, left, right in ((agent["sources"][0], start, between), (source, between, end)):
            sample = audit.audit_source(card, left, right, deadline_at=deadline_at)
            sample["history_verified"] = _file_evidence(card, local["sources"][0], expected, paused=False)
            samples.append(sample)

    def paused_history(self, expected):
        """Check both paused materializations before starting the continuation clock."""
        began = time.perf_counter()
        deadline = began + 15
        local = self.last_observations
        row, = local["sources"]
        limited = self.path.stat().st_size > MAX_INITIAL_SCAN_BYTES
        reason = "initial_bytes_limit" if limited else "initial_read_incomplete"
        if limited:
            _require(row["initial_history"].get("reason") == reason, "uncaptured file boundary")
        status = {}
        while time.perf_counter() < deadline:
            agent, source, *_ = self._cards(local, deadline)
            for name, card in (("agent", agent["sources"][0]), ("source", source)):
                history = card["history"]
                totals = (card["processing"]["value"] or {}).get("totals", {})
                verified = (card["input_state"] == "paused" and card["pending"]["state"] == "known"
                            and card["pending"]["value"] == 0 and card["processing"]["state"] == "known"
                            and totals.get("complete") == expected and history["code"] == "unconfirmed"
                            and history["reason"] == reason
                            and (limited or _file_evidence(card, row, expected, paused=True)))
                status[name] = {"code": history["code"], "reason": history["reason"], "verified": verified}
            now = time.perf_counter()
            if now <= deadline and all(card["verified"] for card in status.values()):
                return {"wait_s": now - began, "confirmed": expected, "cursor": self.paused_cursor,
                        "captured": not limited, **status}
            time.sleep(max(0, min(1, deadline - now)))
        raise RuntimeError(f"Paused history not confirmed within 15 s: {status}")

    def report(self, phase: str, fluent=None, *, expected: int | None = None,
               audit=None, samples: list[dict] | None = None, deadline_at=None) -> dict:
        _require((audit is None) == (samples is None), "pipeline audit arguments")
        paused = phase == "paused"
        _require(phase in {"reading", "retry", "paused", "resumed", "drained"}
                 and self.activation is None and self.child is not None
                 and (fluent is None if paused else self.child == fluent)
                 and self.child.is_running() != paused, "input lifecycle")
        before = time.monotonic()
        seq, local = self._send()
        self.last_observations = local
        agent, source, start, between, end = self._cards(local, deadline_at)
        if samples is not None:
            samples.append(audit.audit_source(agent["sources"][0], start, between, deadline_at=deadline_at))
            samples.append(audit.audit_source(source, between, end, deadline_at=deadline_at))
        row, = local["sources"]
        cursor, = row["read_boundary"]["files"]
        offset, queue = cursor["offset"], row["queue_bytes"]
        delivery = row["https_kafka_boundary"]
        confirmed = delivery.get("confirmed_records_since_start")
        _require(Path(cursor["path"]) == self.path and 0 < offset <= self.path.stat().st_size,
                 "read position")
        _require(row["process_running"] != paused and row["status"] == ("paused" if paused else "active")
                 and row["source_access"]["status"] == "known", "source status")
        if confirmed is not None:
            (path, position), = delivery["files"].items()
            _require(Path(path) == self.path and 0 <= position < offset, "ACK position")
        if expected is not None:
            _require(confirmed == expected if expected else confirmed is None, "ACK count")
        if phase == "retry":
            _require(type(queue) is int and queue > 0 and confirmed is None, "unconfirmed retry")
        if phase == "drained" or paused:
            _require(queue == 0 and confirmed, "drained queue")
        if paused:
            _require(row["read_state"]["status"] == "stopped", "operator pause")
            self.paused_cursor = offset
        if phase == "resumed":
            _require(self.paused_cursor is not None and offset > self.paused_cursor, "resume progress")
            self.paused_cursor = None
        result = {
            "phase": phase, "seq": seq, "observed_at": local["observed_at"],
            "received_at": agent["last_report_received_at"], "input_state": source["input_state"],
            "service": agent["service"]["value"], "kind": self.spec.kind,
            "running": row["process_running"], "read_state": row["read_state"]["status"],
            "cursor": offset, "queue": queue, "confirmed": confirmed,
            "last_read": source["last_read_progress_at"], "last_delivery": source["last_delivery_received_at"],
            "history": source["history"]["code"], "history_reason": source["history"]["reason"],
            "initial_reason": row["initial_history"].get("reason"),
            "seconds": time.monotonic() - before,
        }
        self._check_progress(result)
        self.previous = result
        return result

    def _check_cards(self, agent, source, local):
        _require(agent["agent_id"] == source["agent_id"] == self.agent_id
                 and agent["total_inputs"] == len(agent["sources"]) == 1
                 and source["source_id"] == self.source_id, "card identity")
        nested, = agent["sources"]
        # The processing and archive snapshots may refresh between these two
        # requests. Only the agent's acknowledged report is common to both.
        for key in ("source_id", "agent_id", "agent", "input_state", "last_read_progress_at",
                    "last_delivery_received_at", "applied_agent_revision", "desired_agent_revision"):
            _require(nested[key] == source[key], f"cards disagree on {key}")
        report = source["agent"]
        row, = local["sources"]
        _require(report["state"] == "known" and report["observed_at"] == local["observed_at"]
                 and report["received_at"] == agent["last_report_received_at"]
                 and agent["service"] == report["value"]["service"]
                 and agent["applied_revision"] == source["applied_agent_revision"]
                 == int(self.state.get("revision"))
                 and source["input_state"] == row["status"], "report freshness or revision")
        fields = report["value"]
        status = row["read_state"]["status"]
        read = None if status == "unknown" else {"status": status}
        ack = row["https_kafka_boundary"]
        delivery = ({key: value for key, value in ack.items() if key != "note"}
                    if ack["status"] == "known" else None)
        queue = row["queue_bytes"]
        expected = {"service": "running", "uptime_seconds": local["uptime_seconds"],
                    "kind": self.spec.kind, "selector": self.spec.selector,
                    "input_state": row["status"], "process_running": row["process_running"],
                    "process_uptime_seconds": row["process_uptime_seconds"],
                    "read_boundary": row["read_boundary"], "read_state": read,
                    "delivery": delivery, "queue_bytes": queue if type(queue) is int else None}
        for key, value in expected.items():
            field = fields[key]
            _require(field["state"] == ("unknown" if value is None else "known")
                     and field["value"] == value and field["observed_at"] == local["observed_at"]
                     and field["received_at"] == report["received_at"], key)
        initial = row["initial_history"]
        for card in (nested, source):
            boundary = card["history"]["initial_boundary"]
            _require(boundary and boundary["state"] == initial["state"]
                     and boundary.get("reason") == initial.get("reason")
                     and (initial["state"] == "captured" or card["history"]["code"] != "complete"),
                     "initial history")

    def _check_progress(self, current):
        prior = self.previous
        received = datetime.fromisoformat(current["received_at"])
        if prior:
            _require(received > datetime.fromisoformat(prior["received_at"]), "last report time")
        for name, stamp in (("cursor", "last_read"), ("confirmed", "last_delivery")):
            count, at = current[name], current[stamp]
            _require((count is None) == (at is None)
                     and (at is None or datetime.fromisoformat(at) <= received), stamp)
            if prior and prior[name] is not None:
                _require(count is not None and count >= prior[name], f"{name} regression")
                if count > prior[name]:
                    _require(datetime.fromisoformat(at) > datetime.fromisoformat(prior[stamp]), stamp)
