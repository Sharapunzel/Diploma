"""Reproducible TLS, enrollment, report replay and revocation probe."""

from __future__ import annotations

import json
import os
import secrets
import stat
import sys
import tempfile
import time
from pathlib import Path
from uuid import uuid4

import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from managed_agent.control import ControlClient, ControlError, enroll
from managed_agent.state import State, private_file
from scripts.managed_agent_control_server import ControlTestServer


def run() -> None:
    root = ROOT / ".test_runs" / "runs"
    root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="task51-control-", dir=root) as temporary:
        run_dir = Path(temporary)
        with ControlTestServer(run_dir / "server") as server:
            state = State(run_dir / "agent" / "control.db")
            secret_path = run_dir / "agent" / "control.secret"
            try:
                wrong_tls = False
                try:
                    enroll(state, server.url, None, secret_path, server.state.code)
                except httpx.TransportError:
                    wrong_tls = True
                if not wrong_tls or state.get("agent_id") is not None:
                    raise AssertionError("invalid TLS was not rejected before enrollment")
                # The Linux service may already have granted group traverse
                # access for its Fluent Bit child before enrollment begins.
                if os.name == "posix":
                    secret_path.parent.chmod(0o710)
                agent_id = enroll(state, server.url, server.ca, secret_path,
                                  server.state.code)
                if (os.name == "posix" and
                        stat.S_IMODE(secret_path.parent.stat().st_mode) != 0o710):
                    raise AssertionError("enrollment revoked Fluent Bit traverse")
                reused = False
                second = State(run_dir / "second" / "control.db")
                try:
                    enroll(second, server.url, server.ca,
                           run_dir / "second" / "control.secret", server.state.code)
                except ControlError:
                    reused = True
                finally:
                    second.close()
                client = ControlClient(state, secret_path)
                protocol_rejected = {}
                for mode in ("missing", "wrong"):
                    server.state.response_protocol_mode = mode
                    try:
                        client.poll()
                    except ControlError:
                        protocol_rejected[mode] = True
                    else:
                        raise AssertionError(f"{mode} protocol response accepted")
                server.state.response_protocol_mode = "normal"
                command = server.state.enqueue("prepare_source", source_id=str(uuid4()),
                                               settings={"kind": "file", "selector":
                                                         str(run_dir / "example.log")})
                polled = client.poll()
                if polled != command:
                    raise AssertionError("command poll mismatch")
                accepted = {"protocol_version": "agent_control_v1", "agent_id": agent_id,
                            "command_id": command["command_id"], "status": "accepted",
                            "observed_at": "test", "revision": 0}
                state.queue_report(accepted)
                pending = state.next_report()
                assert pending is not None
                _, body = pending
                server.state.response_protocol_mode = "wrong"
                try:
                    client.send_next_report()
                except ControlError:
                    if state.next_report() != pending:
                        raise AssertionError("invalid protocol acknowledged report")
                else:
                    raise AssertionError("wrong report protocol accepted")
                server.state.response_protocol_mode = "normal"
                client.send_next_report()
                replay = client._post("/api/v1/agent-control/report", body)
                replay_ok = replay["report_seq"] == 1
                conflicting = False
                try:
                    client._post("/api/v1/agent-control/report", {**body,
                                 "status": "applied"})
                except ControlError:
                    conflicting = True
                state.queue_report({**accepted, "status": "applied", "revision": 1})
                client.send_next_report()
                applied_separate = (server.state.report_statuses == [
                    (command["command_id"], "accepted"),
                    (command["command_id"], "applied")])
                server.state.revoked = True
                revoked = False
                try:
                    client.poll()
                except ControlError:
                    revoked = True
                server.state.secret = secrets.token_urlsafe(48)
                private_file(secret_path, server.state.secret.encode())
                server.state.revoked = False
                rotated = client.poll() is None
                print("Managed control probe=" + json.dumps({
                    "tls_rejected": wrong_tls, "code_reuse_rejected": reused,
                    "command_polled": polled == command,
                    "same_report_replay": replay_ok,
                    "different_report_conflict": conflicting,
                    "accepted_and_applied_separate": applied_separate,
                    "revoked_rejected": revoked, "rotated_secret_accepted": rotated,
                    "missing_and_wrong_response_rejected": protocol_rejected,
                    "enrollment_kept_fluent_traverse": (True if os.name == "posix"
                                                       else None),
                }), flush=True)
            finally:
                state.close()
        # A previous direct-Kafka installation has no ingest secret yet.
        # It must retain the control channel to receive the new secret.
        secret_path.with_name("ingest.secret").unlink()
        offline_state = State(run_dir / "agent" / "control.db")
        try:
            offline_state.queue_report({"status": "waiting", "reason": "server unavailable"})
            pending_before = offline_state.next_report()
            offline_client = ControlClient(offline_state, secret_path)
            try:
                enroll(offline_state, "https://localhost", None,
                       secret_path, "unused-code")
            except ControlError:
                pass
            else:
                raise AssertionError("old enrollment permitted identity replacement")
            poll_failed = False
            report_failed = False
            try:
                offline_client.poll()
            except httpx.TransportError:
                poll_failed = True
            try:
                offline_client.send_next_report()
            except httpx.TransportError:
                report_failed = True
            if not (poll_failed and report_failed and pending_before is not None
                    and offline_state.next_report() == pending_before):
                raise AssertionError("offline control request lost a pending report")
            print("Managed control offline report retained=true; "
                  "legacy_control_without_ingest_secret=true", flush=True)
        finally:
            offline_state.close()
        expired_dir = run_dir / "expired-server"
        with ControlTestServer(expired_dir) as expired_server:
            expired_server.state.code_deadline = time.monotonic() - 1
            expired_state = State(run_dir / "expired-agent" / "control.db")
            try:
                try:
                    enroll(expired_state, expired_server.url, expired_server.ca,
                           run_dir / "expired-agent" / "control.secret",
                           expired_server.state.code)
                except ControlError:
                    print("Managed control expired_code_rejected=true", flush=True)
                else:
                    raise AssertionError("expired code was accepted")
            finally:
                expired_state.close()
        journal_path = run_dir / "crash-state" / "control.db"
        durable_command = {"command_id": str(uuid4()), "type": "stop_source",
                           "expected_revision": 0, "revision": 1,
                           "source_id": str(uuid4()), "agent_id": str(uuid4())}
        journal = State(journal_path)
        journal.accept_with_report(durable_command["command_id"], 1,
                                   durable_command, {"status": "accepted"})
        journal.close()  # Simulate a process crash after accepted, before action.
        recovered = State(journal_path)
        try:
            if recovered.pending_commands() != [durable_command]:
                raise AssertionError("accepted command not recovered")
            recovered.finish_command(durable_command["command_id"], "applied",
                                     {"status": "applied"}, 1,
                                     {"status": "applied"})
        finally:
            recovered.close()
        finalized = State(journal_path)
        try:
            if (finalized.get("revision") != "1" or
                    finalized.command(durable_command["command_id"])[0] != "applied" or
                    len(finalized.pending_commands()) != 0):
                raise AssertionError("recovered command not finalized")
            print("Managed command journal crash recovery=true", flush=True)
        finally:
            finalized.close()


if __name__ == "__main__":
    run()
