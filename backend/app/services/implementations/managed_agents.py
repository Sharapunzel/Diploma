"""Server-owned control state for installed HTTPS agents and their inputs."""

from __future__ import annotations

import hashlib
import hmac
import re
import secrets
from datetime import UTC, datetime, timedelta
from pathlib import PurePosixPath, PureWindowsPath
from urllib.parse import urlsplit
from uuid import UUID, uuid4

from cryptography import x509
from cryptography.fernet import InvalidToken
from cryptography.hazmat.primitives import hashes

from ...agent_credentials import (
    decrypt_pending,
    decrypt_registration_code,
    encrypt_pending,
    encrypt_registration_code,
)
from ...config import settings as app_settings
from ...core.errors import DomainError
from ...managed_identity import (
    INTERNAL_BOOTSTRAP,
    INTERNAL_CONNECTION_ID,
    INTERNAL_CONNECTION_NAME,
    INTERNAL_PROTOCOL,
)
from ...models import (
    KafkaConnection,
    ManagedAgent,
    ManagedCommand,
    ManagedInput,
    ManagedSample,
    ManagedTopic,
    Source,
)
from ...repositories.protocols.managed_agents import (
    ManagedAgentRepository,
    ManagedConnectionConflict,
)
from ...telemetry_values import public_number, public_path
from .connections import executable_rule

UNIT = re.compile(r"[A-Za-z0-9_.@:-]+\.(?:service|scope|socket|timer)\Z")
CHANNEL = re.compile(r"[A-Za-z0-9_. /-]+\Z")


def _digest(secret: str) -> str:
    return hashlib.sha256(secret.encode("utf-8")).hexdigest()


def _fail(code: str, status: int = 409) -> None:
    raise DomainError(code, code.replace("_", " "), status)


def _validate_report_observations(value: object) -> None:
    if value is None:
        return
    if not isinstance(value, dict):
        _fail("report_observations_invalid", 422)
    sources = value.get("sources", [])
    if not isinstance(sources, list) or len(sources) > 1024:
        _fail("report_observations_invalid", 422)
    for observed in sources:
        if not isinstance(observed, dict) or any(
            name in observed and type(observed[name]) is not str for name in ("source_id", "status")
        ):
            _fail("report_observations_invalid", 422)
        candidate = observed.get("initial_history")
        if candidate is None:
            continue
        if not isinstance(candidate, dict) or any(
            name in candidate and type(candidate[name]) is not str
            for name in ("applicability", "state", "reason")
        ):
            _fail("report_observations_invalid", 422)
        files = candidate.get("files")
        if files is not None and (
            not isinstance(files, list)
            or len(files) > 32
            or any(not isinstance(row, dict) for row in files)
        ):
            _fail("report_observations_invalid", 422)


def validate_input_settings(settings: dict, os_kind: str) -> dict:
    if not isinstance(settings, dict) or set(settings) - {
        "kind",
        "selector",
        "read_from_head",
        "refresh_interval",
        "rotate_wait",
        "interval_sec",
    }:
        _fail("invalid_input_settings", 422)
    kind, selector = settings.get("kind"), settings.get("selector")
    windows = os_kind == "windows"
    if (
        kind not in {"file", "glob", "journald", "winevtlog"}
        or not isinstance(selector, str)
        or not selector.strip()
        or len(selector) > 1024
        or any(ord(char) < 32 for char in selector)
    ):
        _fail("invalid_input_settings", 422)
    if kind in {"file", "glob"}:
        path = PureWindowsPath(selector) if windows else PurePosixPath(selector)
        wildcards = "*?[]"
        if (
            not path.is_absolute()
            or (kind == "file" and any(c in selector for c in wildcards))
            or (
                kind == "glob"
                and "*" not in selector
                and not (not windows and any(c in selector for c in "?[]"))
            )
            or (windows and kind == "glob" and any(c in selector for c in "?[]"))
        ):
            _fail("invalid_input_selector", 422)
        refresh = settings.get("refresh_interval", 1)
        rotate = settings.get("rotate_wait", 5)
        if (
            type(refresh) is not int
            or not 1 <= refresh <= 60
            or type(rotate) is not int
            or not 5 <= rotate <= 120
            or "interval_sec" in settings
        ):
            _fail("invalid_input_settings", 422)
        result = {
            "kind": kind,
            "selector": selector,
            "read_from_head": settings.get("read_from_head", True),
            "refresh_interval": refresh,
            "rotate_wait": rotate,
        }
    elif kind == "journald":
        if (
            windows
            or not UNIT.fullmatch(selector)
            or any(key in settings for key in ("refresh_interval", "rotate_wait", "interval_sec"))
        ):
            _fail("invalid_input_settings", 422)
        result = {
            "kind": kind,
            "selector": selector,
            "read_from_head": settings.get("read_from_head", True),
        }
    else:
        interval = settings.get("interval_sec", 1)
        if (
            not windows
            or not CHANNEL.fullmatch(selector)
            or type(interval) is not int
            or not 1 <= interval <= 60
            or any(key in settings for key in ("refresh_interval", "rotate_wait"))
        ):
            _fail("invalid_input_settings", 422)
        result = {
            "kind": kind,
            "selector": selector,
            "read_from_head": settings.get("read_from_head", True),
            "interval_sec": interval,
        }
    if type(result["read_from_head"]) is not bool:
        _fail("invalid_input_settings", 422)
    return result


class ManagedAgentService:
    def __init__(self, repository: ManagedAgentRepository):
        self.repository = repository

    def _agent(self, agent_id: UUID, *, lock: bool = False) -> ManagedAgent:
        agent = self.repository.agent(agent_id, lock=lock)
        if agent is None:
            _fail("agent_not_found", 404)
        return agent

    def _input(self, input_id: UUID, *, lock: bool = False) -> ManagedInput:
        entry = self.repository.input(input_id, lock=lock)
        if entry is None:
            _fail("input_not_found", 404)
        return entry

    def _agent_and_input(self, input_id: UUID) -> tuple[ManagedAgent, ManagedInput]:
        # Control reports lock the agent before the input. All command paths
        # use the same order so a concurrent report cannot form a lock cycle.
        agent_id = self._input(input_id).agent_id
        agent = self._agent(agent_id, lock=True)
        entry = self._input(input_id, lock=True)
        if entry.agent_id != agent.id:
            _fail("input_agent_changed")
        return agent, entry

    @staticmethod
    def _active_agent(agent: ManagedAgent) -> None:
        if agent.revoked_at is not None or getattr(agent, "deleted_at", None) is not None:
            _fail("agent_revoked")

    def list_agents(self) -> list[ManagedAgent]:
        return self.repository.agents()

    def source_links(self, source_ids: list[UUID]) -> list[tuple[ManagedInput, ManagedAgent]]:
        if len(source_ids) > 20:
            _fail("source_link_limit_exceeded", 422)
        return self.repository.source_links(source_ids)

    def agent_inputs(self, agent_id: UUID) -> tuple[ManagedAgent, list[ManagedInput]]:
        agent = self._agent(agent_id)
        entries = self.repository.inputs(agent_id)
        return agent, entries

    @staticmethod
    def _safe_input_command(command: ManagedCommand | None) -> dict | None:
        if command is None or command.kind not in {
            "prepare_source", "sample_source", "activate_source", "stop_source",
            "resume_source", "remove_source",
        }:
            return None
        reason = f"{command.kind}_failed" if command.state == "failed" else None
        if (
            command.kind == "sample_source"
            and command.state == "failed"
            and isinstance(command.outcome, dict)
            and command.outcome.get("reason") == "source_access_denied"
        ):
            reason = "source_access_denied"
        return {
            "kind": command.kind,
            "state": command.state,
            "revision": command.revision,
            "transition_at": command.updated_at or command.created_at,
            # Agent outcomes are untrusted and may contain paths or secrets.
            "reason": reason,
        }

    def input_command_status(self, input_id: UUID) -> dict | None:
        return self._safe_input_command(self.repository.input_command(input_id))

    def input_command_statuses(self, agent_id: UUID) -> dict[UUID, dict | None]:
        return {
            input_id: self._safe_input_command(command)
            for input_id, command in self.repository.input_commands(agent_id).items()
        }

    def endpoint_status(self, agent: ManagedAgent) -> dict:
        def safe_settings(value: object) -> dict | None:
            if not isinstance(value, dict):
                return None
            server = value.get("server")
            ca = value.get("ca_sha256")
            if (
                not isinstance(server, str)
                or len(server) > 256
                or any(ord(char) < 33 for char in server)
            ):
                return None
            try:
                url = urlsplit(server)
                valid_url = (
                    url.scheme == "https"
                    and url.hostname is not None
                    and url.username is None
                    and url.password is None
                    and url.path in {"", "/"}
                    and not url.query
                    and not url.fragment
                    and (url.port is None or 1 <= url.port <= 65535)
                )
            except ValueError:
                return None
            if not valid_url:
                return None
            if ca is not None and (
                not isinstance(ca, str)
                or len(ca) != 64
                or any(char not in "0123456789abcdef" for char in ca)
            ):
                return None
            return {"server": server, "trust": "custom_ca" if ca else "system", "ca_sha256": ca}

        command = self.repository.endpoint_command(agent.id)
        raw_reason = (
            (command.outcome or {}).get("reason")
            if command is not None and isinstance(command.outcome, dict)
            else None
        )
        safe_reasons = {
            "ValueError": "endpoint_settings_rejected",
            "ConnectError": "endpoint_unreachable",
            "ConnectTimeout": "endpoint_unreachable",
            "ReadTimeout": "endpoint_unreachable",
            "TimeoutException": "endpoint_unreachable",
            "SSLError": "endpoint_tls_failed",
            "OSError": "endpoint_unreachable",
            "RuntimeError": "endpoint_update_failed",
            "HTTPError": "endpoint_unreachable",
            "invalid HTTPS credentials": "endpoint_credentials_rejected",
        }
        reason = None
        if command is not None:
            if command.state == "failed":
                reason = safe_reasons.get(raw_reason) if type(raw_reason) is str else None
                reason = reason or "endpoint_update_failed"
            elif command.state == "waiting":
                reason = "endpoint_waiting"
        return {
            "desired": safe_settings(agent.desired_settings),
            "applied": safe_settings(agent.applied_settings),
            "command": None
            if command is None
            else {
                "state": command.state,
                "revision": command.revision,
                "transition_at": command.updated_at or command.created_at,
                "reason": reason,
            },
        }

    def rename_agent(self, agent_id: UUID, name: str) -> ManagedAgent:
        if not name.strip() or len(name) > 120:
            _fail("invalid_agent_name", 422)
        agent = self._agent(agent_id, lock=True)
        if agent.revoked_at is not None or agent.deleted_at is not None:
            _fail("agent_revoked")
        agent.name = name.strip()
        self.repository.commit()
        return agent

    def update_endpoint(self, agent_id: UUID, server: str, ca_pem: str | None) -> ManagedAgent:
        if (
            not isinstance(server, str)
            or len(server) > 256
            or any(ord(char) < 33 for char in server)
        ):
            _fail("invalid_agent_endpoint", 422)
        try:
            url = urlsplit(server)
            port = url.port
            valid = (
                url.scheme == "https"
                and url.hostname is not None
                and url.username is None
                and url.password is None
                and url.path in {"", "/"}
                and not url.query
                and not url.fragment
                and (port is None or 1 <= port <= 65535)
            )
        except ValueError:
            _fail("invalid_agent_endpoint", 422)
        if not valid:
            _fail("invalid_agent_endpoint", 422)
        fingerprint = None
        if ca_pem is not None:
            if not isinstance(ca_pem, str) or not 1 <= len(ca_pem) <= 32768:
                _fail("invalid_agent_ca", 422)
            try:
                certificate = x509.load_pem_x509_certificate(ca_pem.encode("ascii"))
            except (ValueError, UnicodeEncodeError):
                _fail("invalid_agent_ca", 422)
            fingerprint = certificate.fingerprint(hashes.SHA256()).hex()
        agent = self._agent(agent_id, lock=True)
        if (
            agent.revoked_at is not None
            or agent.deleted_at is not None
            or not agent.control_secret_hash
        ):
            _fail("agent_not_registered")
        desired = {"server": server.rstrip("/"), "ca_sha256": fingerprint}
        self._command(agent, "update_endpoint", {**desired, "ca_pem": ca_pem})
        agent.desired_settings = desired
        self.repository.commit()
        return agent

    def input_samples(self, input_id: UUID) -> tuple[ManagedInput, list[ManagedSample]]:
        entry = self._input(input_id)
        if entry.sample_run_id is None:
            return entry, []
        samples = self.repository.samples(input_id, entry.draft_id, entry.sample_run_id)
        return entry, samples

    def sample_result(self, entry: ManagedInput) -> dict | None:
        if entry.sample_run_id is None:
            return None
        command = self.repository.sample_command(entry.id, entry.draft_id, entry.sample_run_id)
        if command is None:
            return None
        outcome = command.outcome if isinstance(command.outcome, dict) else {}
        file_input = entry.desired_settings.get("kind") in {"file", "glob"}
        matched = outcome.get("matches") if file_input else None
        matches = []
        if isinstance(matched, list):
            for path in matched:
                if (
                    type(path) is str
                    and 0 < len(path) <= 1024
                    and not any(ord(char) < 32 for char in path)
                    and (
                        path.startswith(("/", "\\\\"))
                        or len(path) > 2
                        and path[1] == ":"
                        and path[2] == "\\"
                    )
                ):
                    matches.append(path)
                    if len(matches) == 64:
                        break
        reason = outcome.get("reason")
        if reason not in {
            "source_access_denied",
            "no_matching_files",
            "end_of_available_history",
            "content_limit",
            "record_limit",
            "time_limit",
            "sample delivery unconfirmed",
            "sample delivery incomplete",
            "sample_batch_rejected",
        }:
            reason = None
        if not file_input and reason in {"no_matching_files", "source_access_denied"}:
            reason = None
        count = outcome.get("count")
        return {
            "draft_id": str(entry.draft_id),
            "sample_run_id": str(entry.sample_run_id),
            "state": command.state,
            "reason": reason,
            "count": count if type(count) is int and 0 <= count <= 100 else None,
            "matches": matches,
            "matches_truncated": isinstance(matched, list) and len(matched) > len(matches),
        }

    def create_agent(
        self,
        name: str,
        os_kind: str,
        *,
        idempotency_key: UUID | None = None,
        actor_id: UUID | None = None,
    ) -> dict:
        if not name.strip() or len(name) > 120 or os_kind not in {"linux", "windows"}:
            _fail("invalid_agent", 422)
        if (idempotency_key is None) != (actor_id is None):
            _fail("invalid_agent_creation_key", 422)
        name = name.strip()
        key_file = None
        if idempotency_key is not None:
            key_file = app_settings.agent_credentials_key_file
            if key_file is None or not key_file.is_file():
                _fail("credential_encryption_unavailable", 503)
            self.repository.creation_lock(idempotency_key)
            previous = self.repository.agent_by_creation_key(idempotency_key)
            if previous is not None:
                if (
                    previous.create_idempotency_actor_id != actor_id
                    or previous.name != name
                    or previous.os_kind != os_kind
                ):
                    _fail("idempotency_key_conflict")
                if (
                    previous.revoked_at is not None
                    or previous.deleted_at is not None
                    or previous.registration_consumed_at is not None
                    or previous.control_secret_hash is not None
                    or previous.registration_expires_at is None
                    or previous.registration_expires_at <= datetime.now(UTC)
                    or previous.registration_code_hash is None
                    or previous.registration_code_ciphertext is None
                ):
                    _fail("registration_code_unavailable")
                try:
                    code = decrypt_registration_code(
                        key_file, previous.registration_code_ciphertext
                    )
                except (OSError, ValueError, InvalidToken):
                    _fail("credential_encryption_unavailable", 503)
                if not hmac.compare_digest(previous.registration_code_hash, _digest(code)):
                    _fail("credential_encryption_unavailable", 503)
                return {
                    "agent_id": str(previous.id),
                    "registration_code": code,
                    "expires_at": previous.registration_expires_at.isoformat(),
                }
        connection = self.repository.connection(INTERNAL_CONNECTION_ID, lock=True)
        if connection is None:
            if self.repository.internal_connection_name_taken():
                _fail("managed_connection_name_conflict")
            connection = KafkaConnection(
                id=INTERNAL_CONNECTION_ID,
                name=INTERNAL_CONNECTION_NAME,
                bootstrap_servers=list(INTERNAL_BOOTSTRAP),
                security_protocol=INTERNAL_PROTOCOL,
                extra_config={},
            )
            try:
                self.repository.add_internal_connection(connection)
            except ManagedConnectionConflict as error:
                raise DomainError(
                    "managed_connection_conflict",
                    "Managed Kafka connection conflicts with existing data",
                    409,
                ) from error
        if (
            connection.name != INTERNAL_CONNECTION_NAME
            or tuple(connection.bootstrap_servers) != INTERNAL_BOOTSTRAP
            or connection.security_protocol != INTERNAL_PROTOCOL
            or connection.extra_config != {}
        ):
            _fail("managed_connection_configuration_invalid")
        code = secrets.token_urlsafe(32)
        try:
            encrypted_code = encrypt_registration_code(key_file, code) if key_file else None
        except (OSError, ValueError):
            _fail("credential_encryption_unavailable", 503)
        agent = ManagedAgent(
            id=uuid4(),
            name=name,
            os_kind=os_kind,
            connection_id=connection.id,
            registration_code_hash=_digest(code),
            registration_code_ciphertext=encrypted_code,
            create_idempotency_key=idempotency_key,
            create_idempotency_actor_id=actor_id,
            registration_expires_at=datetime.now(UTC) + timedelta(minutes=15),
            desired_settings={},
            applied_settings={},
            observations={},
        )
        self.repository.add(agent)
        self.repository.add(
            ManagedTopic(
                id=uuid4(),
                agent_id=agent.id,
                name=f"managed.sample.{agent.id.hex}",
                state="pending",
            )
        )
        self.repository.commit()
        return {
            "agent_id": str(agent.id),
            "registration_code": code,
            "expires_at": agent.registration_expires_at.isoformat(),
        }

    def enroll(
        self,
        code: str,
        *,
        verifier: str | None = None,
        host_name: str | None = None,
        os_kind: str | None = None,
    ) -> dict:
        if (
            not code
            or len(code) > 256
            or not isinstance(verifier, str)
            or not 32 <= len(verifier) <= 256
        ):
            _fail("registration_rejected", 401)
        agent = self.repository.agent_by_registration(_digest(code))
        if (
            agent is None
            or agent.revoked_at is not None
            or agent.deleted_at is not None
            or (os_kind is not None and agent.os_kind != os_kind)
        ):
            _fail("registration_rejected", 401)
        if agent.registration_consumed_at is None:
            if (
                agent.registration_expires_at is None
                or agent.registration_expires_at < datetime.now(UTC)
            ):
                _fail("registration_rejected", 401)
            agent.registration_verifier_hash = _digest(verifier)
            agent.registration_consumed_at = datetime.now(UTC)
            agent.registration_code_ciphertext = None
        elif agent.registration_verifier_hash is None or not hmac.compare_digest(
            agent.registration_verifier_hash, _digest(verifier)
        ):
            _fail("registration_rejected", 401)
        control = secrets.token_urlsafe(48)
        ingest = secrets.token_urlsafe(48)
        agent.control_secret_hash = _digest(control)
        agent.ingest_secret_hash = _digest(ingest)
        agent.host_name = host_name[:120] if host_name else None
        agent.last_seen_at = datetime.now(UTC)
        self.repository.commit()
        return {
            "protocol_version": "agent_control_v1",
            "agent_id": str(agent.id),
            "control_secret": control,
            "ingest_secret": ingest,
            "revision": 0,
        }

    @staticmethod
    def _finalize_enrollment(agent: ManagedAgent) -> None:
        agent.registration_code_hash = None
        agent.registration_code_ciphertext = None
        agent.registration_verifier_hash = None
        agent.registration_expires_at = None
        agent.registration_consumed_at = None

    def authenticate(self, agent_id: UUID, secret: str, *, kind: str = "control") -> ManagedAgent:
        agent = self._agent(agent_id, lock=True)
        expected = agent.control_secret_hash if kind == "control" else agent.ingest_secret_hash
        pending = (
            agent.pending_control_secret_hash
            if kind == "control"
            else agent.pending_ingest_secret_hash
        )
        if (
            agent.revoked_at is not None
            or agent.deleted_at is not None
            or not expected
            or not (
                hmac.compare_digest(expected, _digest(secret))
                or pending
                and hmac.compare_digest(pending, _digest(secret))
            )
        ):
            _fail("agent_authentication_failed", 401)
        return agent

    def rotate_secret(self, agent_id: UUID, kind: str) -> UUID:
        agent = self._agent(agent_id, lock=True)
        if (
            agent.revoked_at is not None
            or agent.deleted_at is not None
            or not agent.control_secret_hash
        ):
            _fail("agent_not_registered")
        rotation = self.access_rotation_status(agent)
        if rotation is not None and rotation["state"] != "applied":
            _fail("access_rotation_in_progress")
        command = self._rotate_uncommitted(agent, kind)
        self.repository.commit()
        return command.id

    def _rotate_uncommitted(self, agent: ManagedAgent, kind: str) -> ManagedCommand:
        if kind not in {"control_secret", "ingest_secret"}:
            _fail("invalid_credential_kind", 422)
        key_file = app_settings.agent_credentials_key_file
        if key_file is None or not key_file.is_file():
            _fail("credential_encryption_unavailable", 503)
        value = secrets.token_urlsafe(48)
        command = self._command(
            agent,
            "replace_credentials",
            {
                "encrypted_secret": encrypt_pending(key_file, kind, value),
                "kind": kind,
            },
        )
        if kind == "control_secret":
            agent.pending_control_secret_hash = _digest(value)
        else:
            agent.pending_ingest_secret_hash = _digest(value)
        return command

    def access_rotation_status(self, agent: ManagedAgent) -> dict | None:
        rotation = getattr(agent, "access_rotation", None)
        if not isinstance(rotation, dict):
            return None

        def command_state(kind: str) -> str:
            raw_id = rotation.get(f"{kind}_command_id")
            if not isinstance(raw_id, str):
                return "not_started"
            try:
                command = self.repository.command(UUID(raw_id))
            except ValueError:
                command = None
            if command is None or command.agent_id != agent.id:
                return "unknown"
            return command.state

        ingest = command_state("ingest")
        control = command_state("control")
        if ingest == control == "applied":
            state = "applied"
        elif "failed" in {ingest, control}:
            state = "partial" if "applied" in {ingest, control} else "failed"
        else:
            state = "pending"
        if agent.revoked_at is not None and state != "applied":
            state = "revoked"
        return {
            "operation_id": rotation.get("operation_id"),
            "state": state,
            "ingest": ingest,
            "control": control,
        }

    def rotate_access(self, agent_id: UUID, operation_id: UUID, *, retry: bool = False) -> dict:
        agent = self._agent(agent_id, lock=True)
        if (
            agent.revoked_at is not None
            or agent.deleted_at is not None
            or not agent.control_secret_hash
        ):
            _fail("agent_not_registered")
        current = self.access_rotation_status(agent)
        if (
            current is not None
            and current["operation_id"] != str(operation_id)
            and current["state"] != "applied"
        ):
            _fail("access_rotation_in_progress")
        if current is None or current["operation_id"] != str(operation_id):
            command = self._rotate_uncommitted(agent, "ingest_secret")
            agent.access_rotation = {
                "operation_id": str(operation_id),
                "ingest_command_id": str(command.id),
                "control_command_id": None,
            }
        elif retry and current["state"] in {"failed", "partial"}:
            kind = "ingest" if current["ingest"] == "failed" else "control"
            command = self._rotate_uncommitted(agent, f"{kind}_secret")
            agent.access_rotation = {**agent.access_rotation, f"{kind}_command_id": str(command.id)}
        self.repository.commit()
        return self.access_rotation_status(agent) or {}

    def _command(
        self,
        agent: ManagedAgent,
        kind: str,
        payload: dict,
        entry: ManagedInput | None = None,
        *,
        queue_after_pending: bool = False,
    ) -> ManagedCommand:
        pending = self.repository.commands(agent.id, states=("pending", "accepted", "waiting"))
        if pending and not queue_after_pending:
            _fail("agent_command_pending")
        command = ManagedCommand(
            id=uuid4(),
            agent_id=agent.id,
            input_id=entry.id if entry else None,
            revision=agent.desired_revision + 1,
            kind=kind,
            payload=payload,
            state="pending",
            updated_at=datetime.now(UTC),
        )
        agent.desired_revision = command.revision
        self.repository.add(command)
        return command

    def create_input(self, agent_id: UUID, settings: dict) -> ManagedInput:
        agent = self._agent(agent_id, lock=True)
        self._active_agent(agent)
        if not agent.control_secret_hash:
            _fail("agent_not_registered")
        normalized = validate_input_settings(settings, agent.os_kind or "")
        entry = ManagedInput(
            id=uuid4(),
            agent_id=agent.id,
            draft_id=uuid4(),
            desired_settings=normalized,
            applied_settings={},
            desired_revision=1,
            state="draft",
        )
        self.repository.add(entry)
        if agent.control_secret_hash:
            self._command(
                agent,
                "prepare_source",
                {
                    "source_id": str(entry.id),
                    "input_id": str(entry.id),
                    "settings": normalized,
                },
                entry,
            )
        self.repository.commit()
        return entry

    def update_input(self, input_id: UUID, settings: dict) -> ManagedInput:
        agent, entry = self._agent_and_input(input_id)
        self._active_agent(agent)
        if entry.first_started_at is not None or entry.state not in {"draft", "prepared"}:
            _fail("input_immutable")
        normalized = validate_input_settings(settings, agent.os_kind or "")
        self._command(
            agent,
            "prepare_source",
            {
                "source_id": str(entry.id),
                "input_id": str(entry.id),
                "settings": normalized,
            },
            entry,
        )
        entry.desired_settings = normalized
        entry.desired_revision += 1
        entry.draft_id = uuid4()
        entry.sample_run_id = None
        entry.sample_ready = False
        entry.state = "draft"
        self.repository.delete_samples(entry.id)
        self.repository.commit()
        return entry

    def sample(self, input_id: UUID) -> UUID:
        agent, entry = self._agent_and_input(input_id)
        self._active_agent(agent)
        if entry.state not in {"prepared", "active", "paused"}:
            _fail("input_not_sampleable")
        if (entry.applied_revision != entry.desired_revision
                or entry.applied_settings != entry.desired_settings):
            _fail("input_settings_pending")
        if not self.repository.sample_topic_ready(agent.id):
            _fail("sample_topic_unavailable", 503)
        run_id = uuid4()
        self._command(
            agent,
            "sample_source",
            {
                "source_id": str(entry.id),
                "input_id": str(entry.id),
                "draft_id": str(entry.draft_id),
                "sample_run_id": str(run_id),
            },
            entry,
        )
        entry.sample_run_id = run_id
        entry.sample_ready = False
        self.repository.delete_samples(entry.id)
        self.repository.commit()
        return run_id

    def activate(
        self, input_id: UUID, name: str, normalizer_id: UUID, description: str | None = None
    ) -> Source:
        agent, entry = self._agent_and_input(input_id)
        self._active_agent(agent)
        if (
            entry.first_started_at is not None
            or entry.state != "prepared"
            or not entry.sample_ready
            or not name.strip()
            or len(name) > 120
        ):
            _fail("source_draft_incomplete")
        normalizer = self.repository.normalizer(normalizer_id, lock=True)
        if normalizer is None or self.repository.normalizer_in_use(normalizer_id, entry.source_id):
            _fail("normalizer_unavailable")
        if entry.source_id is not None:
            source = self.repository.source(entry.source_id, lock=True)
            topic = self.repository.topic_by_source(entry.source_id, lock=True)
            if (
                source is None
                or topic is None
                or topic.state != "ready"
                or source.is_enabled
                or source.is_archived
            ):
                _fail("source_retry_unavailable")
            source.name = name.strip()
            source.description = description
            source.normalizer_id = normalizer_id
            entry.state = "provisioning"
            self.repository.commit()
            return source
        source_id = uuid4()
        source = Source(
            id=source_id,
            name=name.strip(),
            description=description,
            source_type="kafka",
            connection_id=agent.connection_id,
            normalizer_id=normalizer_id,
            topic_name=f"managed.work.{source_id.hex}",
            is_enabled=False,
            is_archived=False,
        )
        self.repository.add(source)
        self.repository.flush()
        entry.source_id = source_id
        entry.state = "provisioning"
        self.repository.add(
            ManagedTopic(
                id=uuid4(),
                agent_id=agent.id,
                source_id=source_id,
                name=source.topic_name,
                state="pending",
            )
        )
        self.repository.commit()
        return source

    def source_details(self, input_id: UUID) -> tuple[ManagedInput, Source]:
        entry = self._input(input_id)
        source = self.repository.source(entry.source_id) if entry.source_id else None
        if source is None or source.is_archived:
            _fail("managed_source_not_found", 404)
        return entry, source

    def update_source(self, input_id: UUID, values: dict) -> tuple[ManagedInput, Source]:
        _, entry = self._agent_and_input(input_id)
        source = self.repository.source(entry.source_id, lock=True) if entry.source_id else None
        if source is None or source.is_archived:
            _fail("managed_source_not_found", 404)
        if "name" in values:
            name = values["name"]
            if not isinstance(name, str) or not name.strip() or len(name) > 120:
                _fail("invalid_source_name", 422)
            source.name = name.strip()
        if "description" in values:
            description = values["description"]
            if description is not None and (
                not isinstance(description, str) or len(description) > 2000
            ):
                _fail("invalid_source_description", 422)
            source.description = description
        self.repository.commit()
        return entry, source

    def set_source_normalizer(
        self, input_id: UUID, normalizer_id: UUID | None
    ) -> tuple[ManagedInput, Source]:
        _, entry = self._agent_and_input(input_id)
        if entry.state not in {"paused", "paused_with_gap"}:
            _fail("source_not_drained")
        source = self.repository.source(entry.source_id, lock=True) if entry.source_id else None
        if source is None or source.is_archived or source.is_enabled:
            _fail("managed_source_not_found", 404)
        if normalizer_id is not None:
            normalizer = self.repository.normalizer(normalizer_id, lock=True)
            if normalizer is None or not executable_rule(normalizer.rule):
                _fail("normalizer_unavailable")
            if self.repository.normalizer_in_use(normalizer_id, source.id):
                _fail("normalizer_unavailable")
        source.normalizer_id = normalizer_id
        self.repository.commit()
        return entry, source

    def stop_input(self, input_id: UUID) -> ManagedInput:
        agent, entry = self._agent_and_input(input_id)
        self._active_agent(agent)
        if entry.state != "active" or entry.source_id is None:
            _fail("source_not_active")
        self._command(agent, "stop_source", {"source_id": str(entry.id)}, entry)
        entry.state = "stopping"
        self.repository.commit()
        return entry

    def resume_input(self, input_id: UUID) -> ManagedInput:
        agent, entry = self._agent_and_input(input_id)
        self._active_agent(agent)
        if entry.state not in {"paused", "paused_with_gap"} or entry.source_id is None:
            _fail("source_not_paused")
        source = self.repository.source(entry.source_id, lock=True)
        normalizer = (
            self.repository.normalizer(source.normalizer_id, lock=True)
            if source is not None and source.normalizer_id is not None
            else None
        )
        if normalizer is None or not executable_rule(normalizer.rule):
            _fail("source_normalizer_unavailable")
        source.is_enabled = True
        self._command(agent, "resume_source", {"source_id": str(entry.id)}, entry)
        entry.state = "resuming"
        self.repository.commit()
        return entry

    def remove_input(self, input_id: UUID) -> ManagedInput:
        agent, entry = self._agent_and_input(input_id)
        if agent.revoked_at is not None:
            if entry.source_id is None:
                _fail("managed_source_not_found", 404)
            if entry.state in {"draining", "removed"}:
                return entry
            source = self.repository.source(entry.source_id, lock=True)
            if source is None:
                _fail("managed_source_not_found", 404)
            if (
                not source.is_enabled
                and not source.is_archived
                and source.kafka_topic_identity
            ):
                normalizer = (
                    self.repository.normalizer(source.normalizer_id, lock=True)
                    if source.normalizer_id
                    else None
                )
                if normalizer is None or not executable_rule(normalizer.rule):
                    _fail("source_normalizer_unavailable")
                source.is_enabled = True
            entry.state = "draining"
            entry.drain_warning = "revoked_host_unknown"
            self.repository.commit()
            return entry
        self._active_agent(agent)
        if entry.state not in {"paused", "paused_with_gap"}:
            _fail("source_not_drained")
        self._command(agent, "remove_source", {"source_id": str(entry.id)}, entry)
        entry.state = "removing"
        self.repository.commit()
        return entry

    def cancel_input(self, input_id: UUID) -> ManagedInput:
        entry = self._input(input_id, lock=True)
        if (
            entry.source_id is not None
            or entry.first_started_at is not None
            or entry.state not in {"draft", "prepared", "cancelled"}
        ):
            _fail("input_not_cancellable")
        entry.state = "cancelled"
        entry.sample_run_id = None
        entry.sample_ready = False
        self.repository.delete_samples(entry.id)
        self.repository.commit()
        return entry

    def accept_unconfirmed_delivery_risk(self, input_id: UUID) -> ManagedInput:
        agent, entry = self._agent_and_input(input_id)
        if agent.revoked_at is None or entry.state != "draining" or entry.source_id is None:
            _fail("unconfirmed_delivery_action_unavailable")
        if not self.repository.has_uncertain_delivery(entry.id):
            _fail("unconfirmed_delivery_not_found")
        if entry.uncertain_delivery_risk_accepted_at is None:
            entry.uncertain_delivery_risk_accepted_at = datetime.now(UTC)
        entry.drain_warning = "delivery_outcome_unknown"
        self.repository.commit()
        return entry

    def _stop_agent(self, agent_id: UUID) -> dict:
        agent = self._agent(agent_id, lock=True)
        if agent.revoked_at is not None:
            _fail("agent_revoked")
        entries = self.repository.inputs(
            agent_id,
            states=("active", "activating", "provisioning", "resuming", "stopping", "draining"),
            source_required=True,
            order_by_id=True,
            lock=True,
        )
        sources = [entry.source_id for entry in entries]
        pending_stop = next(
            iter(
                self.repository.commands(
                    agent_id, states=("pending", "accepted", "waiting"), kind="stop_all_sources"
                )
            ),
            None,
        )
        need_stop = any(
            entry.state in {"active", "activating", "provisioning", "resuming", "stopping"}
            for entry in entries
        )
        if need_stop:
            if pending_stop is None:
                self._command(
                    agent,
                    "stop_all_sources",
                    {
                        "revoke_after_stop": False,
                        "affected_input_ids": [str(entry.id) for entry in entries],
                    },
                    queue_after_pending=True,
                )
            else:
                affected = set(pending_stop.payload.get("affected_input_ids", []))
                affected.update(str(entry.id) for entry in entries)
                pending_stop.payload = {
                    **pending_stop.payload,
                    "revoke_after_stop": False,
                    "affected_input_ids": sorted(affected),
                }
            for entry in entries:
                if entry.state in {"active", "activating", "provisioning", "resuming"}:
                    entry.state = "stopping"
            self.repository.commit()
            return {"source_ids": sources, "status": "stopping"}
        if entries:
            return {"source_ids": sources, "status": "draining"}
        return {"source_ids": [], "status": "already_stopped"}

    def stop_agent(self, agent_id: UUID) -> dict:
        return self._stop_agent(agent_id)

    def revoke_agent(self, agent_id: UUID) -> dict:
        agent = self._agent(agent_id, lock=True)
        sources = list(
            dict.fromkeys(
                entry.source_id
                for entry in self.repository.inputs(agent_id, source_required=True)
                if entry.source_id is not None
            )
        )
        if agent.revoked_at is not None:
            return {"source_ids": sources, "status": "revoked"}
        agent.revoked_at = datetime.now(UTC)
        agent.revoke_pending = False
        agent.control_secret_hash = None
        agent.ingest_secret_hash = None
        agent.pending_control_secret_hash = None
        agent.pending_ingest_secret_hash = None
        agent.registration_code_ciphertext = None
        self.repository.commit()
        return {"source_ids": sources, "status": "revoked"}

    def delete_agent(self, agent_id: UUID) -> dict:
        agent = self._agent(agent_id, lock=True)
        if agent.revoked_at is None:
            _fail("agent_not_revoked")
        if agent.deleted_at is None:
            agent.deleted_at = datetime.now(UTC)
            self.repository.commit()
        return {"agent_id": str(agent.id), "status": "deleted"}

    def poll(self, agent: ManagedAgent, revision: int) -> dict:
        agent = self._agent(agent.id, lock=True)
        self._active_agent(agent)
        if revision > agent.desired_revision:
            _fail("agent_revision_invalid")
        self._finalize_enrollment(agent)
        pending = next(
            iter(self.repository.commands(agent.id, states=("pending", "accepted", "waiting"))),
            None,
        )
        if pending is None:
            cancelled = self.repository.first_input(agent.id, "cancelled", lock=True)
            if cancelled is not None:
                pending = self._command(
                    agent,
                    "remove_source",
                    {
                        "source_id": str(cancelled.id),
                    },
                    cancelled,
                )
                cancelled.state = "removing"
                self.repository.commit()
        if pending is None:
            entry = self.repository.ready_provisioning_input(agent.id)
            if entry is not None:
                source = self.repository.source(entry.source_id)
                source.is_enabled = True
                pending = self._command(
                    agent,
                    "activate_source",
                    {
                        "source_id": str(entry.id),
                        "input_id": str(entry.id),
                        "server_source_id": str(entry.source_id),
                    },
                    entry,
                )
                entry.state = "activating"
                self.repository.commit()
        agent.last_seen_at = datetime.now(UTC)
        self.repository.commit()
        if pending is None:
            return {"protocol_version": "agent_control_v1", "command": None}
        payload = dict(pending.payload)
        if pending.kind == "replace_credentials":
            key_file = app_settings.agent_credentials_key_file
            if key_file is None or not key_file.is_file():
                _fail("credential_encryption_unavailable", 503)
            kind, value = decrypt_pending(key_file, payload.pop("encrypted_secret"))
            if kind != payload.pop("kind") or kind not in {"control_secret", "ingest_secret"}:
                _fail("credential_encryption_unavailable", 503)
            payload = {"credentials": {kind: value}}
        return {
            "protocol_version": "agent_control_v1",
            "command": {
                "command_id": str(pending.id),
                "agent_id": str(agent.id),
                "expected_revision": pending.revision - 1,
                "revision": pending.revision,
                "type": pending.kind,
                **payload,
            },
        }

    def report(self, agent: ManagedAgent, body: dict) -> dict:
        agent = self._agent(agent.id, lock=True)
        self._active_agent(agent)
        first_activation_in_report = None
        seq = body.get("report_seq")
        if type(seq) is not int or seq <= 0:
            _fail("report_sequence_invalid", 422)
        _validate_report_observations(body.get("observations"))
        if seq <= agent.report_seq:
            return {"protocol_version": "agent_control_v1", "report_seq": seq}
        if seq != agent.report_seq + 1:
            _fail("report_sequence_gap")
        self._finalize_enrollment(agent)
        command_id = body.get("command_id")
        status = body.get("status")
        if status not in {"accepted", "waiting", "applied", "failed", "observation"}:
            _fail("report_status_invalid", 422)
        try:
            command = self.repository.command(UUID(command_id)) if command_id else None
        except ValueError:
            _fail("command_not_found", 404)
        if command_id and (command is None or command.agent_id != agent.id):
            _fail("command_not_found", 404)
        if command is not None and command.state in {"applied", "failed", "superseded"}:
            _fail("command_already_terminal")
        if command is not None and body.get("revision") != (
            command.revision if status in {"applied", "failed"} else command.revision - 1
        ):
            _fail("report_revision_invalid")
        if command is not None and status in {"accepted", "waiting", "applied", "failed"}:
            if command.state != status:
                command.updated_at = datetime.now(UTC)
            command.state = status
            command.outcome = body.get("outcome") if isinstance(body.get("outcome"), dict) else {}
            if status in {"applied", "failed"}:
                agent.terminal_revision = command.revision
                if command.kind == "replace_credentials":
                    kind = command.payload.get("kind")
                    if kind == "control_secret":
                        if status == "applied":
                            agent.control_secret_hash = agent.pending_control_secret_hash
                        agent.pending_control_secret_hash = None
                    elif kind == "ingest_secret":
                        if status == "applied":
                            agent.ingest_secret_hash = agent.pending_ingest_secret_hash
                        agent.pending_ingest_secret_hash = None
                    rotation = agent.access_rotation or {}
                    if (
                        status == "applied"
                        and kind == "ingest_secret"
                        and rotation.get("ingest_command_id") == str(command.id)
                        and rotation.get("control_command_id") is None
                    ):
                        next_command = self._rotate_uncommitted(agent, "control_secret")
                        agent.access_rotation = {
                            **rotation,
                            "control_command_id": str(next_command.id),
                        }
                elif command.kind == "update_endpoint" and status == "applied":
                    agent.applied_settings = {
                        "server": command.payload["server"],
                        "ca_sha256": command.payload["ca_sha256"],
                    }
            if command.input_id is not None:
                entry = self._input(command.input_id, lock=True)
                if (
                    command.kind == "prepare_source"
                    and status == "applied"
                    and entry.state != "cancelled"
                ):
                    entry.applied_settings = entry.desired_settings
                    entry.applied_revision = entry.desired_revision
                    entry.state = "prepared"
                elif (
                    command.kind == "sample_source"
                    and status == "applied"
                    and entry.state != "cancelled"
                ):
                    count = (command.outcome or {}).get("count", 0)
                    entry.sample_ready = bool(
                        count
                        and self.repository.sample_exists(
                            entry.id, entry.draft_id, entry.sample_run_id
                        )
                    )
                elif command.kind == "activate_source":
                    if status == "applied":
                        if entry.first_started_at is None:
                            first_activation_in_report = entry.id
                        entry.first_started_at = datetime.now(UTC)
                        if entry.state != "stopping":
                            entry.state = "active"
                    elif status == "failed":
                        if entry.state != "stopping":
                            entry.state = "prepared"
                        source = self.repository.source(entry.source_id)
                        source.is_enabled = False
                elif command.kind == "stop_source" and status in {"applied", "failed"}:
                    if status == "applied":
                        entry.state = "draining"
                    elif entry.state != "stopping":
                        entry.state = "active"
                elif command.kind == "resume_source" and status in {"applied", "failed"}:
                    if entry.state != "stopping":
                        entry.state = "active" if status == "applied" else "paused"
                    if status == "applied":
                        entry.drain_boundary = None
                    if status == "failed":
                        source = self.repository.source(entry.source_id)
                        source.is_enabled = False
                elif command.kind == "remove_source" and status == "applied":
                    entry.state = "removed"
                    entry.sample_ready = False
                    entry.sample_run_id = None
                    self.repository.delete_samples(entry.id)
                    if entry.source_id is not None:
                        source = self.repository.source(entry.source_id)
                        if source is not None:
                            source.is_archived = True
                            source.is_enabled = False
                            source.normalizer_id = None
                        topic = self.repository.topic_by_source(entry.source_id)
                        if topic is not None:
                            topic.state = "removing"
            if command.kind == "stop_all_sources" and status == "applied":
                for entry in self.repository.inputs(agent.id, states=("stopping",)):
                    entry.state = "draining"
                self.repository.flush()
            elif command.kind == "stop_all_sources" and status == "failed":
                for entry in self.repository.inputs(agent.id, states=("stopping",)):
                    entry.drain_warning = "agent_stop_unconfirmed"
            if status == "applied":
                for prior in self.repository.commands(
                    agent.id, states=("failed",), before_revision=command.revision
                ):
                    if (
                        prior.kind == command.kind
                        and prior.input_id == command.input_id
                        and (
                            command.kind != "replace_credentials"
                            or prior.payload.get("kind") == command.payload.get("kind")
                        )
                    ):
                        prior.state = "superseded"
                        prior.updated_at = datetime.now(UTC)
                self.repository.flush()
                if not self.repository.commands(agent.id, states=("failed",)):
                    agent.applied_revision = command.revision
        if isinstance(body.get("observations"), dict):
            agent.observations = body["observations"]
            for observed in body["observations"].get("sources", []):
                if not isinstance(observed, dict):
                    continue
                try:
                    observed_id = UUID(observed.get("source_id", ""))
                except (TypeError, ValueError):
                    continue
                entry = self.repository.input(observed_id)
                if entry is None or entry.agent_id != agent.id:
                    continue
                boundary = observed.get("read_boundary")
                if isinstance(boundary, dict) and boundary.get("status") == "known":
                    files = boundary.get("files")
                    if (
                        isinstance(files, list)
                        and len(files) <= 64
                        and all(
                            isinstance(item, dict)
                            and public_path(item.get("path")) is not None
                            and public_number(item.get("inode")) is not None
                            and public_number(item.get("offset")) is not None
                            for item in files
                        )
                    ):
                        files = [
                            {"path": item["path"], "inode": item["inode"], "offset": item["offset"]}
                            for item in files
                        ]
                        current = {
                            (item.get("path"), item.get("inode")): item.get("offset")
                            for item in files
                        }
                        prior = entry.last_read_boundary or {}
                        older = {
                            (item.get("path"), item.get("inode")): item.get("offset")
                            for item in prior.get("files", [])
                            if isinstance(item, dict)
                        }
                        if any(
                            value > 0
                            and (key not in older or type(older[key]) is int and value > older[key])
                            for key, value in current.items()
                        ):
                            entry.last_read_progress_at = datetime.now(UTC)
                        entry.last_read_boundary = {"status": "known", "files": files}
                delivery = observed.get("https_kafka_boundary")
                if isinstance(delivery, dict) and delivery.get("status") == "known":
                    observed_at = delivery.get("last_progress_at")
                    if (
                        isinstance(observed_at, str)
                        and len(observed_at) <= 64
                        and observed_at != entry.last_delivery_observed_at
                    ):
                        entry.last_delivery_observed_at = observed_at
                        entry.last_delivery_received_at = datetime.now(UTC)
                if entry.initial_history is None and isinstance(
                    observed.get("initial_history"), dict
                ):
                    candidate = observed["initial_history"]
                    files = candidate.get("files")
                    if (
                        candidate.get("applicability") == "not_applicable"
                        and candidate.get("state") == "not_applicable"
                    ):
                        entry.initial_history = {
                            "applicability": "not_applicable",
                            "state": "not_applicable",
                        }
                    elif (
                        entry.first_started_at is not None
                        and entry.id != first_activation_in_report
                    ):
                        entry.initial_history = {
                            "applicability": "applicable",
                            "state": "unknown",
                            "reason": "initial_snapshot_missing",
                        }
                    elif candidate.get("applicability") == "applicable":
                        if (
                            candidate.get("state") == "captured"
                            and isinstance(files, list)
                            and 0 < len(files) <= 32
                            and all(
                                isinstance(item, dict)
                                and public_path(item.get("path")) is not None
                                and public_number(item.get("inode")) not in (None, 0)
                                and public_number(item.get("device")) is not None
                                and public_number(item.get("size")) is not None
                                and public_number(item.get("record_count")) is not None
                                and item["record_count"] <= item["size"]
                                and isinstance(item.get("offsets_digest"), str)
                                and re.fullmatch(r"[0-9a-f]{64}", item["offsets_digest"])
                                is not None
                                and isinstance(item.get("content_digest"), str)
                                and re.fullmatch(r"[0-9a-f]{64}", item["content_digest"])
                                is not None
                                and (
                                    item.get("last_record_start") is None
                                    or public_number(item.get("last_record_start")) is not None
                                    and item["last_record_start"] < max(1, item["size"])
                                )
                                for item in files
                            )
                        ):
                            files = [
                                {
                                    key: item.get(key)
                                    for key in (
                                        "path",
                                        "inode",
                                        "device",
                                        "size",
                                        "last_record_start",
                                        "record_count",
                                        "offsets_digest",
                                        "content_digest",
                                    )
                                }
                                for item in files
                            ]
                            entry.initial_history = {
                                "applicability": "applicable",
                                "state": "captured",
                                "observed_at": candidate.get("observed_at"),
                                "files": files,
                            }
                        else:
                            entry.initial_history = {
                                "applicability": "applicable",
                                "state": "unknown",
                                "reason": candidate.get("reason")
                                if type(candidate.get("reason")) is str
                                and candidate.get("reason")
                                in {
                                    "enumeration_timeout",
                                    "file_limit_exceeded",
                                    "no_matching_files",
                                    "file_identity_unavailable",
                                    "duplicate_match",
                                    "file_unavailable",
                                    "initial_bytes_limit",
                                    "file_changed_during_snapshot",
                                }
                                else "initial_snapshot_unconfirmed",
                            }
                warning = observed.get("tail_warning")
                if isinstance(warning, dict) and warning.get("reason") == (
                    "Строка длиннее буфера Tail, часть журнала пропущена"
                ):
                    entry.warning = warning["reason"]
                if (
                    type(observed.get("status")) is str
                    and observed["status"] in {"active", "draining"}
                    and entry.source_id
                ):
                    entry.first_started_at = entry.first_started_at or datetime.now(UTC)
        agent.report_seq = seq
        received_at = datetime.now(UTC)
        agent.last_report_at = received_at
        agent.last_seen_at = received_at
        if isinstance(body.get("observations"), dict):
            agent.last_observations_received_at = received_at
        self.repository.commit()
        return {"protocol_version": "agent_control_v1", "report_seq": seq}
