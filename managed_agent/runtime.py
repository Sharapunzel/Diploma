"""One management service supervising one Fluent Bit process per source."""

from __future__ import annotations

import glob
import hashlib
import itertools
import json
import logging
import os
import queue
import re
import sqlite3
import stat
import subprocess
import sys
import threading
import time
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import httpx
from cryptography import x509
from cryptography.hazmat.primitives import hashes

from .control import PROTOCOL, ControlClient, ControlError, _client
from .fluent_config import SourceSpec, render
from .forward import ForwardReceiver
from .history import initial_files, verify_initial_files
from .identity import (
    ensure_local_identity,
    identity_generation,
    local_identity_expiring,
)
from .ingest import IngestClient
from .sample import MAX_READ_SECONDS, publish_records
from .state import State, private_directory, private_file
from .subprocess_env import system_command_env

LOG = logging.getLogger(__name__)
TAIL_SKIP_WARNING = "Строка длиннее буфера Tail, часть журнала пропущена"


class SourceStartError(RuntimeError):
    """A source did not reach Fluent Bit's engine-start boundary."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def _utc() -> str:
    return datetime.now(UTC).isoformat()


def _queue_bytes(directory: Path) -> int | dict[str, str]:
    storage = directory / "storage"
    if not storage.exists():
        return 0
    started = time.monotonic()
    total = 0
    for index, path in enumerate(storage.rglob("*")):
        if index >= 4096 or time.monotonic() - started > 2:
            return {"status": "unknown", "reason": "queue_measurement_limit"}
        try:
            if path.is_file():
                total += path.stat().st_size
        except OSError:
            return {"status": "unknown", "reason": "queue_measurement_unavailable"}
    return total


def _file_cursor(directory: Path) -> dict[str, Any]:
    cursor = directory / "cursor.db"
    if not cursor.exists():
        return {"status": "unknown", "reason": "cursor database absent"}
    try:
        with closing(sqlite3.connect(f"file:{cursor.as_posix()}?mode=ro", uri=True,
                                    timeout=1)) as db:
            rows = db.execute("SELECT name,inode,offset FROM in_tail_files LIMIT 65").fetchall()
        if len(rows) > 64:
            return {"status": "unknown", "reason": "cursor_file_limit"}
        return {"status": "known", "files": [
            {"path": row[0], "inode": row[1], "offset": row[2]} for row in rows]}
    except (sqlite3.Error, OSError):
        return {"status": "unknown", "reason": "cursor unavailable"}


def _read_state(directory: Path, kind: str) -> dict[str, str]:
    """Use Fluent Bit's own pause/resume messages, not queue size as a proxy."""
    path = directory / "fluent-bit.log"
    if not path.exists():
        return {"status": "unknown", "reason": "Fluent Bit log absent"}
    try:
        with path.open("rb") as handle:
            handle.seek(max(0, path.stat().st_size - 65536))
            lines = handle.read().decode("utf-8", errors="replace").splitlines()
        plugin = {"file": "tail", "glob": "tail", "journald": "systemd",
                  "winevtlog": "winevtlog"}[kind]
        for line in reversed(lines):
            if re.search(rf"{plugin}\.\d+ resume \(storage buf overlimit", line):
                return {"status": "reading", "reason": "Fluent Bit resumed input"}
            if re.search(rf"{plugin}\.\d+ paused \(storage buf overlimit", line):
                return {"status": "paused", "reason": "Fluent Bit storage overlimit"}
    except OSError:
        pass
    return {"status": "unknown", "reason": f"no {kind} storage pause observation"}


def _tail_skip_diagnostic(directory: Path, offset: int) -> tuple[bool | None, int]:
    """Scan new child diagnostics without retaining a source log in memory."""
    path = directory / "fluent-bit.log"
    try:
        with path.open("rb") as handle:
            if handle.seek(0, os.SEEK_END) < offset:
                offset = 0
            handle.seek(offset)
            data = handle.read(1024 * 1024)
    except OSError:
        return None, offset
    # Keep an overlap in case Fluent Bit split its diagnostic across reads.
    # Fluent Bit 5.2.1 emits this warning once per file with Skip_Long_Lines On.
    return b"have long lines. Skipping long lines." in data, offset + max(0, len(data) - 128)


class AgentRuntime:
    def __init__(self, *, state_dir: Path, fluent_bin: Path,
                 receiver_port: int = 24224, fluent_user: str | None = None):
        if fluent_user not in (None, "root"):
            raise ValueError("Fluent Bit must run as the agent service identity")
        # The installed Linux service and all children share UID 0.  Keep the
        # old CLI spelling for existing probes, without activating setuid.
        fluent_user = None
        private_directory(state_dir)
        self.windows = os.name == "nt"
        if self.windows:
            from .windows_security import secure_state_root
            secure_state_root(state_dir)
        self.state_dir = state_dir
        self.state = State(state_dir / "control.db")
        # A previous direct-Kafka installation may leave credentials behind.
        (state_dir / "receiver" / "kafka.json").unlink(missing_ok=True)
        self.fluent_bin = fluent_bin
        self.receiver_port = receiver_port
        self.fluent_user = fluent_user
        self.child_identity: Any | None = None
        self.processes: dict[str, subprocess.Popen[bytes]] = {}
        self.process_started_monotonic: dict[str, float] = {}
        self.process_logs: dict[str, Any] = {}
        self.process_log_offsets: dict[str, int] = {}
        self.pending_ingest_faults: queue.SimpleQueue[tuple[str, int]] = queue.SimpleQueue()
        self.fault_event = threading.Event()
        self.receiver: ForwardReceiver | None = None
        self.ingest_client: IngestClient | None = None
        self.receiver_thread: threading.Thread | None = None
        self.delivery_lock = threading.Lock()
        self.delivery_progress: dict[str, dict[str, Any]] = {}
        self.access_cache: dict[str, tuple[float, dict[str, Any]]] = {}
        self.access_pending: dict[str, tuple[threading.Thread, dict[str, Any]]] = {}
        self.access_lock = threading.Lock()
        self.stop_event = threading.Event()
        self.started_monotonic = time.monotonic()
        self.fluent_root = state_dir / "fluent"
        private_directory(self.fluent_root)
        if self.windows:
            from .windows_security import ensure_restricted_sid
            self.child_identity = ensure_restricted_sid(state_dir, self.fluent_root)
        self.shared_key = ensure_local_identity(state_dir / "receiver",
                                                self.fluent_root / "receiver-ca.pem")
        self.identity_name = identity_generation(state_dir / "receiver")
        self.identity_ca_hash = hashlib.sha256(
            (self.fluent_root / "receiver-ca.pem").read_bytes()).digest()
        self._fluent_permissions()
        version = subprocess.run([str(fluent_bin), "--version"], capture_output=True,
                                 text=True, timeout=10, check=True).stdout
        if "5.2.1" not in version:
            raise RuntimeError("bundled Fluent Bit is not version 5.2.1")

    def _source_dir(self, source_id: str) -> Path:
        return self.fluent_root / UUID(source_id).hex

    def _fluent_permissions(self) -> None:
        if not self.fluent_user or self.windows:
            return
        import pwd
        account = pwd.getpwnam(self.fluent_user)
        if os.geteuid() != 0:
            raise RuntimeError("separate Fluent Bit user requires root service supervisor")
        os.chown(self.state_dir, 0, account.pw_gid)
        self.state_dir.chmod(0o710)
        os.chown(self.fluent_root, 0, account.pw_gid)
        self.fluent_root.chmod(0o750)
        ca = self.fluent_root / "receiver-ca.pem"
        os.chown(ca, 0, account.pw_gid)
        ca.chmod(0o640)

    def _share_source_directory(self, path: Path) -> None:
        if not self.fluent_user or self.windows:
            private_directory(path)
            return
        import pwd
        account = pwd.getpwnam(self.fluent_user)
        path.mkdir(parents=True, exist_ok=True)
        # The supervisor keeps ownership, while Fluent Bit can create its
        # cursor and filesystem chunks through the dedicated group.
        parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            entry = os.stat(path.name, dir_fd=parent, follow_symlinks=False)
            if not stat.S_ISDIR(entry.st_mode):
                raise ValueError("unexpected Fluent Bit source directory")
            # A previous package may have left this directory owned by the
            # child. Change ownership through the accessible parent first.
            os.chown(path.name, 0, account.pw_gid, dir_fd=parent,
                     follow_symlinks=False)
            descriptor = os.open(path.name, os.O_RDONLY | os.O_DIRECTORY |
                                 os.O_NOFOLLOW, dir_fd=parent)
            try:
                os.fchmod(descriptor, 0o770)
            finally:
                os.close(descriptor)
        finally:
            os.close(parent)

    def _restore_fluent_state_owner(self, directory: Path) -> None:
        """Restore child-owned cursor and queue files from earlier packages.

        Earlier StateDirectory units recursively chowned existing child state
        back to root. Walk only this source's state with directory descriptors
        and never follow a symlink inside the group-writable directory.
        """
        if not self.fluent_user or self.windows:
            return
        import pwd
        account = pwd.getpwnam(self.fluent_user)
        uid, gid = account.pw_uid, account.pw_gid
        storage = directory / "storage"
        def fail(error: OSError) -> None:
            raise error

        for _path, subdirs, files, descriptor in os.fwalk(
                storage, topdown=True, follow_symlinks=False, onerror=fail):
            for name in subdirs:
                entry = os.stat(name, dir_fd=descriptor, follow_symlinks=False)
                if not stat.S_ISDIR(entry.st_mode):
                    raise ValueError("unexpected Fluent Bit storage entry")
                # The child may own a directory with mode 0770. Reclaim it
                # through its accessible parent before fwalk descends.
                os.chown(name, 0, gid, dir_fd=descriptor, follow_symlinks=False)
                child = os.open(name, os.O_RDONLY | os.O_DIRECTORY |
                                os.O_NOFOLLOW, dir_fd=descriptor)
                try:
                    os.fchmod(child, 0o770)
                finally:
                    os.close(child)
            for name in files:
                entry = os.stat(name, dir_fd=descriptor, follow_symlinks=False)
                if not stat.S_ISREG(entry.st_mode):
                    raise ValueError("unexpected Fluent Bit storage entry")
                os.chown(name, uid, gid, dir_fd=descriptor, follow_symlinks=False)
            # Keep directories owned by the supervisor so it can reopen them
            # on the next restart without CAP_DAC_OVERRIDE.
            os.fchown(descriptor, 0, gid)
            os.fchmod(descriptor, 0o770)
        descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            for name in ("cursor.db", "cursor.db-wal", "cursor.db-shm",
                         "drain.db", "drain.db-wal", "drain.db-shm"):
                try:
                    entry = os.stat(name, dir_fd=descriptor, follow_symlinks=False)
                except FileNotFoundError:
                    continue
                if not stat.S_ISREG(entry.st_mode):
                    raise ValueError("unexpected Fluent Bit cursor entry")
                os.chown(name, uid, gid, dir_fd=descriptor, follow_symlinks=False)
        finally:
            os.close(descriptor)

    def _fluent_identity(self, *, journal_access: bool = False) -> dict[str, Any]:
        if not self.fluent_user or self.windows:
            return {}
        import pwd
        account = pwd.getpwnam(self.fluent_user)
        groups = set(os.getgrouplist(self.fluent_user, account.pw_gid))
        if journal_access:
            import grp
            try:
                groups.add(grp.getgrnam("systemd-journal").gr_gid)
            except KeyError as exc:
                raise ValueError("systemd-journal group is unavailable") from exc
        return {"user": account.pw_uid, "group": account.pw_gid,
                "extra_groups": sorted(groups)}

    def _source_for_tag(self, tag: str) -> str | None:
        for spec, status, _ in self.state.sources():
            if spec.tag == tag and status in {"active", "draining", "starting"}:
                return spec.source_id
        return None

    def _on_confirmed(self, tag: str, records: list[dict[str, Any]]) -> None:
        with self.delivery_lock:
            old = self.delivery_progress.get(tag, {})
            files = dict(old.get("files", {}))
            for record in records:
                path, offset = record.get("origin_path"), record.get("origin_offset")
                if isinstance(path, str) and type(offset) is int and (
                        path in files or len(files) < 64):
                    files[path] = max(files.get(path, 0), offset)
            self.delivery_progress[tag] = {
                "confirmed_records_since_start":
                    int(old.get("confirmed_records_since_start", 0)) + len(records),
                "last_delivery_at": _utc(),
                "files": files,
            }

    def _start_receiver(self) -> None:
        if self.receiver is not None:
            return
        if (not self.state.get("agent_id") or not self.state.get("server")
                or not (self.state_dir / "ingest.secret").is_file()):
            return
        ingest = IngestClient(self.state, self.state_dir / "ingest.secret")
        self.ingest_client = ingest
        directory = self.state_dir / "receiver"
        self.receiver = ForwardReceiver(host="127.0.0.1", port=self.receiver_port,
                                        cert=directory / "receiver.pem",
                                        key=directory / "receiver.key",
                                        shared_key=self.shared_key.encode("ascii"),
                                        source_for_tag=self._source_for_tag,
                                        deliver=lambda input_id, records:
                                            ingest.send(self.state.bound_source_id(input_id),
                                                        "work", records, input_id=input_id),
                                        on_confirmed=self._on_confirmed,
                                        on_rejected=self._on_ingest_rejected)
        self.receiver_thread = threading.Thread(target=self.receiver.serve, daemon=True)
        self.receiver_thread.start()
        if not self.receiver.ready.wait(timeout=5) or self.receiver.startup_error is not None:
            self._stop_receiver()
            raise RuntimeError("local receiver failed to listen")

    def _stop_receiver(self) -> None:
        if self.receiver is not None:
            self.receiver.stop()
            if self.receiver_thread is not None:
                self.receiver_thread.join(timeout=5)
                if self.receiver_thread.is_alive():
                    raise RuntimeError("local receiver listener did not stop")
            self.receiver = None
            self.receiver_thread = None
            self.ingest_client = None

    def _on_ingest_rejected(self, source_id: str, status: int) -> None:
        # Called in a Forward handler. Stopping Fluent Bit here could wait for
        # the very handler whose result is being rejected.
        self.pending_ingest_faults.put((source_id, status))
        self.fault_event.set()

    def _process_ingest_faults(self) -> None:
        while True:
            try:
                source_id, status = self.pending_ingest_faults.get_nowait()
            except queue.Empty:
                return
            source = self.state.source(source_id)
            if source is None or source[1] not in {"active", "draining", "starting", "faulted"}:
                continue
            try:
                self._stop_source_process(source_id)
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                LOG.warning("Stopping rejected source delayed: %s", type(exc).__name__)
                self.pending_ingest_faults.put((source_id, status))
                self.fault_event.set()
                return
            if source[1] != "faulted":
                self._mark_source_faulted(source[0],
                                          f"HTTPS ingest rejected: HTTP {status}")

    def _renew_local_identity(self) -> None:
        directory = self.state_dir / "receiver"
        if not local_identity_expiring(directory):
            return
        shared = ensure_local_identity(directory, self.fluent_root / "receiver-ca.pem")
        current = identity_generation(directory)
        if current == self.identity_name:
            return
        ca_hash = hashlib.sha256((self.fluent_root / "receiver-ca.pem").read_bytes()).digest()
        ca_changed = ca_hash != self.identity_ca_hash or shared != self.shared_key
        active = [(spec, status) for spec, status, _ in self.state.sources()
                  if status in {"active", "draining"}]
        self._stop_receiver()
        if ca_changed:
            for spec, _ in active:
                self._stop_source_process(spec.source_id)
        self.shared_key = shared
        self.identity_name = current
        self.identity_ca_hash = ca_hash
        self._start_receiver()
        if ca_changed:
            for spec, status in active:
                try:
                    self._start_source(spec, drain=status == "draining")
                except (OSError, RuntimeError, ValueError) as exc:
                    self._mark_source_faulted(
                        spec, f"identity renewal restart failed ({type(exc).__name__})")

    def _render_source(self, spec: SourceSpec, *, drain: bool = False) -> Path:
        directory = self._source_dir(spec.source_id)
        self._share_source_directory(directory)
        if self.fluent_user and not self.windows:
            self._share_source_directory(directory / "storage")
            self._restore_fluent_state_owner(directory)
        if self.windows:
            from .windows_security import secure_source_directory
            assert self.child_identity is not None
            secure_source_directory(directory, self.child_identity.sid)
        if drain:
            absent = directory / "__no_input_while_draining__"
            placeholder = SourceSpec(spec.source_id, "file", str(absent), spec.topic)
            content = render(placeholder, state_dir=directory,
                             ca_file=self.fluent_root / "receiver-ca.pem",
                             shared_key=self.shared_key, receiver_port=self.receiver_port,
                             windows=self.windows)
            content = content.replace(f"DB {directory.as_posix()}/cursor.db",
                                      f"DB {directory.as_posix()}/drain.db", 1)
            path = directory / "drain.conf"
        else:
            content = render(spec, state_dir=directory,
                             ca_file=self.fluent_root / "receiver-ca.pem",
                             shared_key=self.shared_key, receiver_port=self.receiver_port,
                             windows=self.windows)
            path = directory / "fluent-bit.conf"
        private_file(path, content.encode("utf-8"),
                     prepare_parent=not (self.fluent_user and not self.windows))
        if self.fluent_user and not self.windows:
            import pwd
            account = pwd.getpwnam(self.fluent_user)
            os.chown(path, 0, account.pw_gid)
            path.chmod(0o640)
        return path

    def _start_source(self, spec: SourceSpec, *, drain: bool = False) -> None:
        existing = self.processes.get(spec.source_id)
        if existing is not None:
            if existing.poll() is None:
                return
            self._stop_source_process(spec.source_id)
        if self.receiver is None:
            raise RuntimeError("HTTPS receiver is not configured")
        history_key = f"initial_history:{spec.source_id}"
        first_attempt = not drain and self.state.get(f"first_started:{spec.source_id}") is None
        captured_now = first_attempt and self.state.get(history_key) is None
        if captured_now:
            self.state.set(history_key, json.dumps(initial_files(spec), ensure_ascii=False))
        config = self._render_source(spec, drain=drain)
        log_path = self._source_dir(spec.source_id) / "fluent-bit.log"
        handle = log_path.open("ab", buffering=0)
        log_offset = log_path.stat().st_size
        kwargs = self._fluent_identity(journal_access=spec.kind == "journald" and
                                       not drain)
        try:
            if self.windows:
                from .windows_security import start_restricted
                assert self.child_identity is not None
                process = start_restricted([str(self.fluent_bin), "-c", str(config)],
                                           self.child_identity, handle)
            else:
                process = subprocess.Popen([str(self.fluent_bin), "-c", str(config)],
                                           stdin=subprocess.DEVNULL, stdout=handle,
                                           stderr=subprocess.STDOUT, **kwargs)
        except Exception:
            handle.close()
            raise
        self.process_logs[spec.source_id] = handle
        self.processes[spec.source_id] = process
        self.process_started_monotonic[spec.source_id] = time.monotonic()
        offset_key = f"tail_diag_offset:{spec.source_id}"
        saved_offset = self.state.get(offset_key)
        if saved_offset is None:
            # Existing logs may contain diagnostics from the old faulting
            # configuration. Start this scanner before the new child runs.
            self.state.set(offset_key, str(log_offset))
            saved_offset = str(log_offset)
        self.process_log_offsets[spec.source_id] = int(saved_offset)
        try:
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                code = process.poll()
                if code is not None:
                    raise SourceStartError(f"Fluent Bit exited during startup ({code})")
                with log_path.open("rb") as reader:
                    reader.seek(log_offset)
                    if b"[sp] stream processor started" in reader.read(65536):
                        time.sleep(0.25)
                        code = process.poll()
                        if code is not None:
                            raise SourceStartError(
                                f"Fluent Bit exited during startup ({code})")
                        if captured_now:
                            saved = json.loads(self.state.get(history_key) or "{}")
                            if saved.get("state") == "prepared":
                                saved["state"] = "captured"
                                self.state.set(history_key, json.dumps(saved, ensure_ascii=False))
                        return
                time.sleep(0.1)
            raise SourceStartError("Fluent Bit startup not confirmed")
        except Exception:
            self._stop_source_process(spec.source_id)
            raise

    def _mark_source_faulted(self, spec: SourceSpec, reason: str) -> None:
        self.state.set_source_status(spec.source_id, "faulted")
        self.state.set(f"source_failure:{spec.source_id}", reason)
        if self.state.get("agent_id") is not None:
            self._report(None, "observation", {"source_id": spec.source_id,
                                               "reason": reason, "at": _utc()})

    def _scan_tail_warning(self, spec: SourceSpec) -> bool:
        """Persist unread child diagnostics, including for a stopped source."""
        if spec.kind not in {"file", "glob"}:
            return True
        source_id = spec.source_id
        offset_key = f"tail_diag_offset:{source_id}"
        unavailable_key = f"tail_diag_unavailable:{source_id}"
        source = self.state.source(source_id)
        log_path = self._source_dir(source_id) / "fluent-bit.log"
        if (source is not None and source[1] == "prepared"
                and source_id not in self.processes
                and self.state.get(offset_key) is None and not log_path.exists()):
            # A prepared source has never had a Tail child or diagnostic log.
            return True
        offset = self.process_log_offsets.get(source_id)
        if offset is None:
            offset = int(self.state.get(offset_key, "0") or "0")
        while True:
            skipped, next_offset = _tail_skip_diagnostic(
                self._source_dir(source_id), offset)
            if skipped is None:
                if self.state.get(unavailable_key) != "1":
                    self.state.set(unavailable_key, "1")
                return self.state.get(f"tail_skip_warning:{source_id}") is not None
            warning_key = f"tail_skip_warning:{source_id}"
            if skipped and self.state.get(warning_key) is None:
                self.state.set(warning_key, TAIL_SKIP_WARNING)
                if self.state.get("agent_id") is not None:
                    self._report(None, "observation", {"source_id": source_id,
                                                       "reason": TAIL_SKIP_WARNING,
                                                       "at": _utc()})
            if next_offset == offset:
                # A missing/unreadable segment cannot be proved empty merely
                # because a later read succeeds. A positive warning is enough
                # to satisfy this source-scoped MVP diagnostic.
                return (self.state.get(unavailable_key) != "1"
                        or self.state.get(warning_key) is not None)
            self.state.set(offset_key, str(next_offset))
            self.process_log_offsets[source_id] = next_offset
            offset = next_offset

    def _check_source_processes(self) -> None:
        for spec, status, _ in self.state.sources():
            if spec.kind in {"file", "glob"} and status in {
                    "active", "draining", "starting", "paused", "faulted"}:
                self._scan_tail_warning(spec)
            if status not in {"active", "draining", "starting"}:
                continue
            process = self.processes.get(spec.source_id)
            if process is not None and process.poll() is not None:
                code = process.poll()
                self._stop_source_process(spec.source_id)
                self._mark_source_faulted(spec, f"Fluent Bit exited ({code})")

    def _stop_source_process(self, source_id: str) -> bool:
        source = self.state.source(source_id)
        if source is not None:
            self._scan_tail_warning(source[0])
        process = self.processes.get(source_id)
        if process is not None and process.poll() is None:
            if self.windows or not self.fluent_user:
                process.terminate()
            else:
                self._signal_fluent(process, "-TERM")
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                if self.windows or not self.fluent_user:
                    process.kill()
                else:
                    self._signal_fluent(process, "-KILL")
                process.wait(timeout=5)
        if process is not None and self.windows:
            process.close()
        self.processes.pop(source_id, None)
        self.process_started_monotonic.pop(source_id, None)
        self.process_log_offsets.pop(source_id, None)
        handle = self.process_logs.pop(source_id, None)
        if handle is not None:
            handle.close()
        return self._scan_tail_warning(source[0]) if source is not None else True

    def _signal_fluent(self, process: subprocess.Popen[Any], signal_name: str) -> None:
        """Signal a Fluent Bit child as its own UID without CAP_KILL."""
        import pwd
        account = pwd.getpwnam(self.fluent_user)
        # POSIX sh supplies kill even on minimal Debian images without procps.
        # The target PID and signal are separate arguments, never shell text.
        result = subprocess.run(["/bin/sh", "-c", 'kill "$1" "$2"',
                                 "fluent-signal", signal_name, str(process.pid)],
                                user=account.pw_uid, group=account.pw_gid,
                                extra_groups=[account.pw_gid],
                                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL, timeout=5, check=False,
                                env=system_command_env())
        if result.returncode != 0 and process.poll() is None:
            raise RuntimeError("could not signal Fluent Bit child")

    def _drain(self, spec: SourceSpec, *, timeout: float = 15) -> dict[str, Any]:
        self.state.set_source_status(spec.source_id, "draining")
        self._stop_source_process(spec.source_id)
        try:
            self._start_source(spec, drain=True)
        except (OSError, RuntimeError, ValueError) as exc:
            reason = exc.reason if isinstance(exc, SourceStartError) else (
                f"drain startup failed ({type(exc).__name__})")
            self._mark_source_faulted(spec, reason)
            raise
        directory = self._source_dir(spec.source_id)
        deadline = time.monotonic() + timeout
        empty_seen = 0
        while time.monotonic() < deadline:
            process = self.processes[spec.source_id]
            if process.poll() is not None:
                return {"status": "waiting", "reason": "drain process exited"}
            if _queue_bytes(directory) == 0:
                empty_seen += 1
                if empty_seen >= 3:
                    boundary = _file_cursor(directory) if spec.kind in {"file", "glob"} \
                        else {"status": "unknown", "reason": "journal cursor not exported"}
                    if not self._stop_source_process(spec.source_id):
                        return {"status": "waiting", "reason": "Tail diagnostic unavailable",
                                "at": _utc()}
                    self.state.set_source_status(spec.source_id, "paused")
                    return {"status": "applied", "boundary": boundary,
                            "queue_bytes": 0, "at": _utc()}
            else:
                empty_seen = 0
            time.sleep(0.3)
        return {"status": "waiting", "reason": "HTTPS delivery not confirmed",
                "queue_bytes": _queue_bytes(directory)}

    def _stop_with_boundary(self, spec: SourceSpec, status: str) -> dict[str, Any]:
        """Keep the source bound until its stored records have a proven drain."""
        try:
            if status in {"prepared", "paused"} and spec.source_id not in self.processes:
                queued = _queue_bytes(self._source_dir(spec.source_id))
                if queued == 0:
                    if status == "paused" and not self._scan_tail_warning(spec):
                        return {"status": "waiting", "reason":
                                "Tail diagnostic unavailable", "at": _utc()}
                    return {"status": "applied", "queue_bytes": 0, "at": _utc()}
            return self._drain(spec)
        except (OSError, RuntimeError, ValueError) as exc:
            reason = exc.reason if isinstance(exc, SourceStartError) else (
                f"delivery boundary unavailable ({type(exc).__name__})")
            return {"status": "waiting", "reason": reason, "at": _utc()}

    def _prepare(self, command: dict[str, Any], revision: int) -> dict[str, Any]:
        source_id = str(UUID(command["source_id"]))
        settings = command["settings"]
        if "topic" in settings:
            raise ValueError("agent source cannot select a Kafka topic")
        spec = SourceSpec(
            source_id, settings["kind"], settings["selector"], "",
            settings.get("read_from_head", True),
            settings.get("refresh_interval", 1),
            settings.get("rotate_wait", 5),
            settings.get("interval_sec", 1),
        )
        spec.validate(windows=self.windows)
        # A file or glob can be absent while the input is a draft. The
        # installed Tail checks actual matches in the isolated sample probe.
        if spec.kind == "journald" and not self.windows:
            check = subprocess.run(["journalctl", "--no-pager", "-n", "1",
                                    "-u", spec.selector], capture_output=True,
                                   timeout=10, check=False,
                                   env=system_command_env(),
                                   **self._fluent_identity(journal_access=True))
            if (check.returncode != 0 or
                    b"insufficient permissions" in check.stderr.lower()):
                raise ValueError("system journal not readable by agent service")
        elif spec.kind == "winevtlog" and self.windows:
            from .windows_security import secure_source_directory, start_restricted
            assert self.child_identity is not None
            directory = self._source_dir(source_id)
            private_directory(directory)
            secure_source_directory(directory, self.child_identity.sid)
            with open(os.devnull, "wb") as output:
                wevtutil = Path(os.environ.get("SystemRoot", "C:/Windows")) / \
                    "System32" / "wevtutil.exe"
                child = start_restricted([str(wevtutil), "qe", spec.selector,
                                          "/c:1"], self.child_identity, output)
                try:
                    if child.wait(timeout=10) != 0:
                        raise ValueError("Windows Event Log channel not readable")
                finally:
                    if child.poll() is None:
                        child.kill()
                    child.close()
        current = self.state.source(source_id)
        if (self.state.get(f"first_started:{source_id}")
                or current and current[1] in {"active", "starting", "draining", "paused"}):
            raise ValueError("source input is immutable after first start")
        self.state.put_source(spec, "prepared", revision)
        return {"status": "applied", "at": _utc()}

    def _sample(self, command: dict[str, Any]) -> dict[str, Any]:
        source_id = str(UUID(command["source_id"]))
        source = self.state.source(source_id)
        if source is None:
            raise ValueError("unknown source")
        spec = source[0]
        if self.ingest_client is None:
            raise RuntimeError("HTTPS ingest is not configured")
        executable = ([sys.executable] if getattr(sys, "frozen", False)
                      else [sys.executable, "-m", "managed_agent"])
        read_command = [*executable, "sample-reader", "--source-id", source_id,
                        "--kind", spec.kind, "--selector", spec.selector,
                        "--fluent-bin", str(self.fluent_bin),
                        "--read-from-head", "true" if spec.read_from_head else "false",
                        "--refresh-interval", str(spec.refresh_interval),
                        "--rotate-wait", str(spec.rotate_wait),
                        "--interval-sec", str(spec.interval_sec)]
        kwargs = self._fluent_identity(journal_access=spec.kind == "journald")
        sample_tmp = self._source_dir(source_id) / "sample-tmp"
        self._share_source_directory(sample_tmp)
        read_command.extend(["--probe-dir", str(sample_tmp), "--ca-file",
                             str(self.fluent_root / "receiver-ca.pem")])
        environment = {**os.environ, "TMPDIR": str(sample_tmp), "TMP": str(sample_tmp),
                       "TEMP": str(sample_tmp), "PYINSTALLER_RESET_ENVIRONMENT": "1"}
        if self.windows:
            from .windows_security import start_restricted
            assert self.child_identity is not None
            output_path = sample_tmp / "sample-result.json"
            output_path.unlink(missing_ok=True)
            from .windows_security import secure_source_directory
            secure_source_directory(self._source_dir(source_id),
                                    self.child_identity.sid)
            with (sample_tmp / "sample-reader.log").open("ab") as output:
                child = start_restricted([*read_command, "--output-file",
                                          str(output_path)], self.child_identity, output)
                try:
                    finished = child.wait(timeout=MAX_READ_SECONDS + 15)
                finally:
                    if child.poll() is None:
                        child.kill()
                    child.close()
            try:
                if finished != 0 or output_path.stat().st_size > 2 * 1024 * 1024:
                    raise RuntimeError("sample source unavailable")
                result = json.loads(output_path.read_text(encoding="utf-8"))
            finally:
                output_path.unlink(missing_ok=True)
        else:
            read = subprocess.run(read_command, env=environment, capture_output=True,
                                  timeout=MAX_READ_SECONDS + 15, check=False, **kwargs)
            if read.returncode != 0 or len(read.stdout) > 2 * 1024 * 1024:
                raise RuntimeError("sample source unavailable")
            result = json.loads(read.stdout)
        outcome = publish_records(spec, result["records"], result["content_bytes"],
                                  result["reason"], draft_id=command["draft_id"],
                                  sample_run_id=command["sample_run_id"],
                                  ingest=self.ingest_client)
        return {**outcome, "matches": result.get("matches", []),
                "at": _utc(), "draft_id": command["draft_id"],
                "sample_run_id": command["sample_run_id"], "source_id": source_id}

    def apply_command(self, command: dict[str, Any]) -> dict[str, Any]:
        command_id = str(UUID(command["command_id"]))
        agent_id = self.state.get("agent_id")
        if command.get("agent_id") != agent_id:
            raise ValueError("command targets another agent")
        expected = int(command["expected_revision"])
        revision = int(command["revision"])
        current_revision = int(self.state.get("revision", "0") or "0")
        existing = self.state.command(command_id)
        if existing and existing[0] in {"applied", "failed"}:
            return existing[1] or {"status": existing[0]}
        if not existing:
            if expected != current_revision or revision != expected + 1:
                raise ValueError("stale or skipped configuration revision")
            self.state.accept_with_report(command_id, revision, command, {
                "protocol_version": PROTOCOL, "agent_id": agent_id,
                "command_id": command_id, "status": "accepted",
                "revision": current_revision, "observed_at": _utc(),
                "outcome": {"at": _utc()},
                "observations": self.observations(),
            })
            return {"status": "accepted", "at": _utc()}
        action = command.get("type")
        pending_endpoint: tuple[str, str] | None = None
        try:
            if action == "prepare_source":
                outcome = self._prepare(command, revision)
            elif action == "sample_source":
                outcome = self._sample(command)
            elif action == "activate_source":
                source_id = str(UUID(command["source_id"]))
                server_source_id = str(UUID(command.get("server_source_id", source_id)))
                source = self.state.source(source_id)
                if source is None or source[1] not in {"prepared", "paused", "active",
                                                       "faulted", "starting"}:
                    raise ValueError("source is not prepared")
                self.state.set_source_status(source_id, "starting")
                self.state.bind_source(source_id, server_source_id)
                try:
                    self._start_source(source[0])
                except (OSError, RuntimeError, ValueError) as exc:
                    reason = exc.reason if isinstance(exc, SourceStartError) else (
                        f"source startup failed ({type(exc).__name__})")
                    self._mark_source_faulted(source[0], reason)
                    raise
                self.state.set_source_status(source_id, "active")
                self.state.set(f"first_started:{source_id}", "1")
                self.state.set(f"source_failure:{source_id}", "")
                outcome = {"status": "applied", "at": _utc()}
            elif action == "stop_source":
                source_id = str(UUID(command["source_id"]))
                source = self.state.source(source_id)
                if source is None:
                    raise ValueError("unknown source")
                outcome = self._stop_with_boundary(source[0], source[1])
            elif action == "resume_source":
                source_id = str(UUID(command["source_id"]))
                source = self.state.source(source_id)
                if source is None or source[1] not in {"paused", "active", "faulted",
                                                       "starting"}:
                    raise ValueError("source is not paused")
                self.state.set_source_status(source_id, "starting")
                try:
                    self._start_source(source[0])
                except (OSError, RuntimeError, ValueError) as exc:
                    reason = exc.reason if isinstance(exc, SourceStartError) else (
                        f"source startup failed ({type(exc).__name__})")
                    self._mark_source_faulted(source[0], reason)
                    raise
                self.state.set_source_status(source_id, "active")
                self.state.set(f"source_failure:{source_id}", "")
                outcome = {"status": "applied", "at": _utc()}
            elif action == "stop_all_sources":
                results = [{"source_id": spec.source_id,
                            **self._stop_with_boundary(spec, status)}
                           for spec, status, _ in self.state.sources()]
                outcome = {"status": "applied" if all(item["status"] == "applied"
                                                       for item in results) else "waiting",
                           "sources": results, "at": _utc()}
            elif action == "replace_credentials":
                credentials = command["credentials"]
                if not isinstance(credentials, dict):
                    raise ValueError("invalid HTTPS credentials")
                allowed = {"ingest_secret", "control_secret"}
                if (len(credentials) != 1 or not set(credentials).issubset(allowed)
                        or any(not isinstance(value, str) or len(value) < 32
                               for value in credentials.values())):
                    raise ValueError("invalid HTTPS credentials")
                key, name = next((key, name) for key, name in
                                 (("ingest_secret", "ingest.secret"),
                                  ("control_secret", "control.secret"))
                                 if key in credentials)
                try:
                    private_file(self.state_dir / name,
                                 credentials[key].encode("utf-8"),
                                 prepare_parent=False)
                except OSError:
                    # A failed atomic replace can have an unknown outcome.
                    # Keep the command pending and replay the same one-file
                    # transition after recovery.
                    outcome = {"status": "waiting",
                               "reason": "credential replacement unavailable",
                               "at": _utc()}
                else:
                    outcome = {"status": "applied", "at": _utc()}
                if outcome["status"] == "applied" and key == "ingest_secret" \
                        and self.receiver is None:
                    try:
                        self._start_receiver()
                    except (OSError, RuntimeError):
                        # The single file is durable, but receiver startup is
                        # still unconfirmed. Replaying this command is safe.
                        outcome = {"status": "waiting",
                                   "reason": "local receiver unavailable", "at": _utc()}
            elif action == "update_endpoint":
                server = command["server"]
                ca_pem = command.get("ca_pem")
                fingerprint = command.get("ca_sha256")
                if not isinstance(server, str) or not isinstance(ca_pem, (str, type(None))):
                    raise ValueError("invalid HTTPS endpoint")
                ca_path = ""
                if ca_pem is not None:
                    certificate = x509.load_pem_x509_certificate(ca_pem.encode("ascii"))
                    actual = certificate.fingerprint(hashes.SHA256()).hex()
                    if actual != fingerprint:
                        raise ValueError("HTTPS CA fingerprint mismatch")
                    ca_file = self.state_dir / f"endpoint-ca-{actual}.pem"
                    private_file(ca_file, ca_pem.encode("ascii"), prepare_parent=False)
                    ca_path = str(ca_file)
                elif fingerprint is not None:
                    raise ValueError("invalid HTTPS CA fingerprint")
                secret = (self.state_dir / "control.secret").read_text(encoding="utf-8").strip()
                with _client(server, Path(ca_path) if ca_path else None, timeout=5) as probe:
                    response = probe.post("/api/v1/agent-control/poll", json={
                        "protocol_version": PROTOCOL,
                        "agent_id": agent_id,
                        "revision": int(self.state.get("revision", "0") or "0"),
                    }, headers={"Authorization": f"Bearer {secret}",
                                "X-Agent-ID": agent_id})
                if response.status_code != 200 or response.json().get("protocol_version") != PROTOCOL:
                    raise ValueError("new HTTPS control channel unconfirmed")
                pending_endpoint = (server, ca_path)
                outcome = {"status": "applied", "at": _utc(),
                           "ca_sha256": fingerprint}
            elif action == "remove_source":
                source_id = str(UUID(command["source_id"]))
                source = self.state.source(source_id)
                if source is None:
                    outcome = {"status": "applied", "at": _utc()}
                else:
                    outcome = self._stop_with_boundary(source[0], source[1])
                    if outcome["status"] == "applied":
                        if self._scan_tail_warning(source[0]):
                            self.state.delete_source(source_id)
                        else:
                            outcome = {"status": "waiting", "reason":
                                       "Tail diagnostic unavailable", "at": _utc()}
            else:
                raise ValueError("unknown command type")
        except (ValueError, KeyError, OSError, RuntimeError, httpx.HTTPError) as exc:
            safe_reasons = {"invalid HTTPS credentials",
                            "agent source cannot select a Kafka topic"}
            reason = exc.reason if isinstance(exc, SourceStartError) else (
                str(exc) if str(exc) in safe_reasons else type(exc).__name__)
            LOG.warning("Command failed: %s", reason)
            outcome = {"status": "failed", "reason": reason, "at": _utc()}
        status = outcome["status"]
        self.state.finish_command(command_id, status, outcome, revision, {
            "protocol_version": PROTOCOL, "agent_id": agent_id,
            "command_id": command_id, "status": status,
            "observed_at": _utc(), "outcome": outcome,
            "observations": self.observations(),
        }, pending_endpoint=pending_endpoint)
        return outcome

    def _report(self, command_id: str | None, status: str,
                outcome: dict[str, Any]) -> None:
        self.state.queue_report({"protocol_version": PROTOCOL,
                                 "agent_id": self.state.get("agent_id"),
                                 "command_id": command_id, "status": status,
                                 "revision": int(self.state.get("revision", "0") or "0"),
                                 "observed_at": _utc(), "outcome": outcome,
                                 "observations": self.observations()})

    def _source_access(self, spec: SourceSpec) -> dict[str, Any]:
        if spec.kind not in {"file", "glob"}:
            return {"status": "unknown", "reason": "not a file input"}
        with self.access_lock:
            cached = self.access_cache.get(spec.source_id)
            if cached and time.monotonic() - cached[0] < 5:
                return cached[1]
            pending = self.access_pending.get(spec.source_id)
            if pending is None:
                for source_id, (old_thread, _) in list(self.access_pending.items()):
                    if not old_thread.is_alive():
                        self.access_pending.pop(source_id, None)
                if len(self.access_pending) >= 32:
                    return {"status": "unknown",
                            "reason": "source access check capacity reached"}
                outcome: dict[str, Any] = {}

                def check() -> None:
                    try:
                        outcome["result"] = self._source_access_check(spec)
                    except (OSError, RuntimeError, TypeError, ValueError) as exc:
                        LOG.warning("Source access check unavailable: %s",
                                    type(exc).__name__)
                        outcome["result"] = {"status": "unknown",
                                             "reason": "source access check unavailable"}

                thread = threading.Thread(target=check, daemon=True)
                self.access_pending[spec.source_id] = (thread, outcome)
                thread.start()
            else:
                thread, outcome = pending
                if thread.is_alive():
                    return {"status": "unknown",
                            "reason": "source access check timed out"}
        thread.join(timeout=2)
        if thread.is_alive():
            return {"status": "unknown", "reason": "source access check timed out"}
        result = outcome.get("result", {"status": "unknown",
                                        "reason": "source access check unavailable"})
        with self.access_lock:
            self.access_pending.pop(spec.source_id, None)
            self.access_cache[spec.source_id] = (time.monotonic(), result)
        return result

    def _source_access_check(self, spec: SourceSpec) -> dict[str, Any]:
        deadline = time.monotonic() + 2
        try:
            paths = ([spec.selector] if spec.kind == "file" else list(
                itertools.islice(glob.iglob(spec.selector), 33)))
            if len(paths) > 32:
                result = {"status": "unknown", "reason": "too many glob matches to inspect"}
            elif not paths or not all(Path(path).is_file() for path in paths):
                result = {"status": "unavailable", "reason": (
                    "no matching files" if spec.kind == "glob" else "source file absent"),
                    "matched_count": len(paths)}
            else:
                checked = list(paths)
                if spec.kind == "glob":
                    checked.extend(sorted({str(Path(path).parent) for path in paths}))
                readable = True
                for path in checked:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError
                    if self.windows:
                        from .windows_security import start_restricted
                        assert self.child_identity is not None
                        executable = ([sys.executable] if getattr(sys, "frozen", False)
                                      else [sys.executable, "-m", "managed_agent"])
                        with open(os.devnull, "wb") as output:
                            child = start_restricted([*executable, "check-read",
                                                      "--selector", path],
                                                     self.child_identity, output)
                            try:
                                readable = child.wait(timeout=remaining) == 0
                            finally:
                                if child.poll() is None:
                                    child.kill()
                                child.close()
                    elif self.fluent_user:
                        readable = subprocess.run(
                            ["/usr/bin/test", "-r", path], env=system_command_env(),
                            timeout=remaining, check=False,
                            **self._fluent_identity()).returncode == 0
                        if readable and Path(path).is_dir():
                            readable = subprocess.run(
                                ["/usr/bin/test", "-x", path], env=system_command_env(),
                                timeout=remaining, check=False,
                                **self._fluent_identity()).returncode == 0
                    else:
                        readable = os.access(path, os.R_OK)
                    if not readable:
                        break
                result = ({"status": "known", "readable": True,
                           "matched_count": len(paths)} if readable else
                          {"status": "unavailable", "reason": "source access denied",
                           "matched_count": len(paths)})
        except (OSError, TimeoutError, subprocess.TimeoutExpired):
            result = {"status": "unknown", "reason": "source access check unavailable"}
        return result

    def observations(self) -> dict[str, Any]:
        rows: list[dict[str, Any]] = []
        for spec, status, revision in self.state.sources():
            directory = self._source_dir(spec.source_id)
            process = self.processes.get(spec.source_id)
            access = self._source_access(spec)
            if spec.kind == "file":
                if access.get("reason") == "source file absent":
                    file_present: bool | dict[str, Any] = False
                elif access["status"] == "known" or access.get("reason") == \
                        "source access denied":
                    file_present = True
                else:
                    file_present = {"status": "unknown",
                                    "reason": "file presence not confirmed"}
            else:
                file_present = access
            if status == "paused":
                read_state = {"status": "stopped", "reason": "operator stop"}
            elif status == "faulted":
                read_state = {"status": "failed", "reason": self.state.get(
                    f"source_failure:{spec.source_id}") or "source process faulted"}
            elif process is None or process.poll() is not None:
                read_state = {"status": "unknown", "reason": "source process absent"}
            else:
                read_state = _read_state(directory, spec.kind)
                if access["status"] == "unavailable":
                    read_state = {"status": "unavailable", "reason": access["reason"]}
            with self.delivery_lock:
                delivery = self.delivery_progress.get(spec.tag)
            history = json.loads(self.state.get(f"initial_history:{spec.source_id}") or "null")
            rows.append({"source_id": spec.source_id, "kind": spec.kind,
                         "selector": spec.selector,
                         "status": status, "revision": revision,
                         "source_failure": self.state.get(
                             f"source_failure:{spec.source_id}") or None,
                         "tail_warning": ({"reason": TAIL_SKIP_WARNING}
                                          if self.state.get(
                                              f"tail_skip_warning:{spec.source_id}")
                                          else {"status": "unknown", "reason":
                                                "Tail diagnostic unavailable"}
                                          if self.state.get(
                                              f"tail_diag_unavailable:{spec.source_id}") == "1"
                                          else None),
                         "source_file_present": file_present,
                         "source_access": access,
                         "process_running": bool(process and process.poll() is None),
                         "process_uptime_seconds": int(
                             time.monotonic() - self.process_started_monotonic[spec.source_id])
                         if process and process.poll() is None and
                            spec.source_id in self.process_started_monotonic else None,
                         "read_state": read_state,
                         "rotation_risk": ((read_state["status"] == "paused" or
                                            status in {"paused", "draining"} or
                                            access["status"] == "unavailable") and
                                           spec.kind in {"file", "glob"}),
                         "queue_bytes": _queue_bytes(directory),
                         "read_boundary": (_file_cursor(directory)
                                           if spec.kind in {"file", "glob"}
                                           else {"status": "unknown",
                                                 "reason": "cursor observation unavailable"}),
                         "initial_history": history,
                         "initial_files_status": verify_initial_files(history)
                         if isinstance(history, dict) and history.get("state") == "captured"
                         else {"state": "unknown", "reason": "initial_snapshot_unconfirmed"},
                         "https_kafka_boundary": ({"status": "known",
                                             "confirmed_records_since_start":
                                             delivery["confirmed_records_since_start"],
                                             "last_progress_at": delivery["last_delivery_at"],
                                             "files": delivery["files"],
                                             "note": "HTTPS 200 confirms Kafka, not ECS"}
                                            if delivery else {"status": "unknown",
                                                              "reason": "no callback since start"}),
                         "delivery_progress": delivery if delivery else {
                             "status": "unknown", "reason": "no confirmed packets since start"}})
        return {"service": "running", "receiver": "running" if self.receiver else "unconfigured",
                "observed_at": _utc(),
                "uptime_seconds": int(time.monotonic() - self.started_monotonic),
                "sources": rows}

    def serve(self, *, poll_interval: float = 5) -> None:
        self._start_receiver()
        for spec, status, _ in self.state.sources():
            if status in {"active", "draining", "starting"} and self.receiver is None:
                self._mark_source_faulted(spec, "HTTPS receiver is not configured")
            elif status in {"active", "draining", "starting"}:
                try:
                    self._start_source(spec, drain=status == "draining")
                    if status == "starting":
                        self.state.set_source_status(spec.source_id, "active")
                    self.state.set(f"source_failure:{spec.source_id}", "")
                except (OSError, RuntimeError, ValueError) as exc:
                    reason = exc.reason if isinstance(exc, SourceStartError) else (
                        f"source startup failed ({type(exc).__name__})")
                    self._mark_source_faulted(spec, reason)
        client: ControlClient | None = None
        last_identity_check = time.monotonic()
        while not self.stop_event.is_set():
            self._process_ingest_faults()
            if self.receiver is None and (self.state_dir / "ingest.secret").is_file():
                try:
                    self._start_receiver()
                except (OSError, RuntimeError, ValueError) as exc:
                    LOG.warning("HTTPS receiver unavailable: %s", type(exc).__name__)
            self._check_source_processes()
            if time.monotonic() - last_identity_check >= 3600:
                try:
                    self._renew_local_identity()
                except (OSError, RuntimeError, ValueError) as exc:
                    LOG.warning("Local identity renewal unavailable: %s",
                                type(exc).__name__)
                last_identity_check = time.monotonic()
            try:
                if client is None:
                    if self.state.get("agent_id") is None:
                        self.stop_event.wait(poll_interval)
                        continue
                    client = ControlClient(self.state, self.state_dir / "control.secret")
                while client.send_next_report():
                    pass
                pending = self.state.pending_commands()
                command = None
                if pending:
                    self.apply_command(pending[0])
                else:
                    command = client.poll()
                    if command:
                        self.apply_command(command)
                if not pending and not command:
                    self._report(None, "observation", {"at": _utc()})
            except (ControlError, httpx.HTTPError, OSError, RuntimeError,
                    ValueError, KeyError) as exc:
                LOG.warning("Control channel unavailable: %s", type(exc).__name__)
            self.fault_event.wait(poll_interval)
            self.fault_event.clear()

    def close(self) -> None:
        self.stop_event.set()
        self.fault_event.set()
        try:
            for source_id in list(self.processes):
                self._stop_source_process(source_id)
            self._stop_receiver()
        finally:
            try:
                if self.child_identity is not None:
                    self.child_identity.close()
            finally:
                self.state.close()
