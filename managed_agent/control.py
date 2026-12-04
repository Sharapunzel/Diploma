"""Outgoing agent_control_v1 HTTPS client."""

from __future__ import annotations

import getpass
import platform
import secrets
import socket
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from uuid import UUID

import httpx

from .state import State, private_file

PROTOCOL = "agent_control_v1"


class ControlError(RuntimeError):
    pass


def _control_enrolled(state: State, secret_path: Path) -> bool:
    return (state.get("registration_status") != "pending"
            and all(state.get(key) is not None for key in
                ("agent_id", "revision", "server", "ca_path"))
            and bool(state.get("server")) and secret_path.is_file()
            and secret_path.stat().st_size > 0)


def _enrolled(state: State, secret_path: Path) -> bool:
    ingest_path = secret_path.with_name("ingest.secret")
    return (_control_enrolled(state, secret_path) and ingest_path.is_file()
            and ingest_path.stat().st_size > 0)


def _client(server: str, ca: Path | None, *, timeout: float = 20) -> httpx.Client:
    parsed = urlparse(server)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("control server must be an HTTPS origin without credentials")
    if parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise ValueError("control server must be an HTTPS origin")
    return httpx.Client(base_url=server, verify=str(ca) if ca else True,
                        timeout=timeout, trust_env=False)


def enroll(state: State, server: str, ca: Path | None,
           secret_path: Path, code: str | None = None) -> str:
    if _control_enrolled(state, secret_path):
        raise ControlError("agent already enrolled")
    if code is None:
        code = getpass.getpass("One-time registration code: ")
    if not code or len(code) > 256:
        raise ValueError("invalid registration code")
    verifier_path = secret_path.with_name("enrollment.nonce")
    if not verifier_path.is_file():
        private_file(verifier_path, secrets.token_urlsafe(48).encode("ascii"),
                     prepare_parent=False)
    verifier = verifier_path.read_text(encoding="ascii").strip()
    if not 32 <= len(verifier) <= 256:
        raise ControlError("local enrollment verifier is invalid")
    with _client(server, ca) as client:
        response = client.post("/api/v1/agent-control/enroll",
                               json={"protocol_version": PROTOCOL, "code": code,
                                     "verifier": verifier,
                                     "host_name": socket.gethostname()[:120],
                                     "os_kind": "windows" if platform.system() == "Windows"
                                     else "linux"})
    if response.status_code != 200:
        raise ControlError(f"enrollment rejected: HTTP {response.status_code}")
    body = response.json()
    if not isinstance(body, dict) or body.get("protocol_version") != PROTOCOL:
        raise ControlError("incompatible control protocol response")
    agent_id = str(UUID(body["agent_id"]))
    secret = body["control_secret"]
    ingest_secret = body.get("ingest_secret")
    if (not isinstance(secret, str) or len(secret) < 32
            or not isinstance(ingest_secret, str) or len(ingest_secret) < 32
            or secret == ingest_secret or int(body["revision"]) != 0):
        raise ControlError("invalid enrollment response")
    state.set("registration_status", "pending")
    # The running Linux supervisor grants its Fluent Bit group traverse-only
    # access to the state root. Enrollment must preserve that 0710 mode.
    private_file(secret_path, secret.encode("utf-8"), prepare_parent=False)
    private_file(secret_path.with_name("ingest.secret"), ingest_secret.encode("utf-8"),
                 prepare_parent=False)
    state.save_registration(agent_id, server, str(ca) if ca else "")
    verifier_path.unlink()
    return agent_id


class ControlClient:
    def __init__(self, state: State, secret_path: Path):
        self.state = state
        self.agent_id = state.get("agent_id")
        self.server = state.get("server")
        self.ca = Path(state.get("ca_path")) if state.get("ca_path") else None
        # An upgraded direct-Kafka agent can still poll for an HTTPS secret.
        if not _control_enrolled(state, secret_path):
            raise ControlError("agent is not enrolled")
        self.secret_path = secret_path

    def _post(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        secret = self.secret_path.read_text(encoding="utf-8").strip()
        with _client(self.server, self.ca) as client:
            response = client.post(path, json={"protocol_version": PROTOCOL,
                                               "agent_id": self.agent_id, **body},
                                   headers={"Authorization": f"Bearer {secret}",
                                            "X-Agent-ID": self.agent_id})
        if response.status_code in (401, 409):
            raise ControlError(f"control request rejected: HTTP {response.status_code}")
        if response.status_code in (429, 503):
            raise ControlError("control server temporarily unavailable")
        response.raise_for_status()
        result = response.json()
        if not isinstance(result, dict) or result.get("protocol_version") != PROTOCOL:
            raise ControlError("incompatible control protocol response")
        return result

    def poll(self) -> dict[str, Any] | None:
        result = self._post("/api/v1/agent-control/poll", {
            "revision": int(self.state.get("revision", "0") or "0"),
            "last_command_id": self.state.get("last_command_id"),
        })
        command = result.get("command")
        return command if isinstance(command, dict) else None

    def send_next_report(self) -> bool:
        pending = self.state.next_report()
        if pending is None:
            return False
        seq, body = pending
        response = self._post("/api/v1/agent-control/report", body)
        if response.get("report_seq") != seq:
            raise ControlError("report sequence not confirmed")
        self.state.acknowledge_report(seq)
        self.server = self.state.get("server")
        ca_path = self.state.get("ca_path")
        self.ca = Path(ca_path) if ca_path else None
        return True
