"""Durable local control state; raw log records remain in Fluent Bit only."""

from __future__ import annotations

import json
import os
import secrets
import sqlite3
import stat
import threading
from pathlib import Path
from typing import Any

from .fluent_config import SourceSpec


def private_directory(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    if os.name != "nt":
        path.chmod(0o700)


def private_file(path: Path, data: bytes, *, prepare_parent: bool = True) -> None:
    """Atomically replace a service-private file without exposing old content."""
    if prepare_parent:
        private_directory(path.parent)
    temporary = path.with_name(path.name + "." + secrets.token_hex(8) + ".new")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    fd = os.open(temporary, flags, 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


class State:
    def __init__(self, path: Path):
        if not path.parent.exists():
            private_directory(path.parent)
        elif os.name != "nt":
            # The running supervisor deliberately grants its Fluent Bit group
            # traverse-only access to this parent. A read-only status command
            # must not revoke that access while sources are active.
            mode = stat.S_IMODE(path.parent.stat().st_mode)
            if mode not in (0o700, 0o710):
                raise PermissionError("control state directory has unsafe mode")
        self.path = path
        self.lock = threading.RLock()
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS sources (
                source_id TEXT PRIMARY KEY, kind TEXT NOT NULL, selector TEXT NOT NULL,
                topic TEXT NOT NULL, status TEXT NOT NULL, revision INTEGER NOT NULL,
                server_source_id TEXT, settings_json TEXT NOT NULL DEFAULT '{}');
            CREATE TABLE IF NOT EXISTS commands (
                command_id TEXT PRIMARY KEY, revision INTEGER NOT NULL,
                payload TEXT NOT NULL, status TEXT NOT NULL, outcome TEXT);
            CREATE TABLE IF NOT EXISTS reports (
                seq INTEGER PRIMARY KEY, body TEXT NOT NULL, acknowledged INTEGER NOT NULL DEFAULT 0);
        """)
        columns = {row[1] for row in self.db.execute("PRAGMA table_info(sources)")}
        if "server_source_id" not in columns:
            self.db.execute("ALTER TABLE sources ADD COLUMN server_source_id TEXT")
        if "settings_json" not in columns:
            self.db.execute("ALTER TABLE sources ADD COLUMN settings_json TEXT NOT NULL DEFAULT '{}'")
        self.db.commit()
        if os.name != "nt":
            path.chmod(0o600)

    def close(self) -> None:
        with self.lock:
            self.db.close()

    def get(self, key: str, default: str | None = None) -> str | None:
        with self.lock:
            row = self.db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
            return row[0] if row else default

    def set(self, key: str, value: str) -> None:
        with self.lock:
            self.db.execute("INSERT INTO meta(key,value) VALUES (?,?) "
                            "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, value))
            self.db.commit()

    def _set_registration_field(self, key: str, value: str) -> None:
        self.db.execute("INSERT INTO meta(key,value) VALUES (?,?) "
                        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        (key, value))

    def save_registration(self, agent_id: str, server: str, ca_path: str) -> None:
        """Publish the complete registration metadata in one SQLite commit."""
        with self.lock:
            try:
                self.db.execute("BEGIN IMMEDIATE")
                for key, value in (("agent_id", agent_id), ("revision", "0"),
                                   ("server", server), ("ca_path", ca_path),
                                   ("registration_status", "complete")):
                    self._set_registration_field(key, value)
                self.db.commit()
            except BaseException:
                self.db.rollback()
                raise

    def sources(self) -> list[tuple[SourceSpec, str, int]]:
        with self.lock:
            rows = self.db.execute("SELECT source_id,kind,selector,topic,status,revision,settings_json "
                                   "FROM sources ORDER BY source_id").fetchall()
        return [(SourceSpec(*row[:4], **json.loads(row[6])), row[4], row[5]) for row in rows]

    def source(self, source_id: str) -> tuple[SourceSpec, str, int] | None:
        with self.lock:
            row = self.db.execute("SELECT source_id,kind,selector,topic,status,revision,settings_json "
                                  "FROM sources WHERE source_id=?", (source_id,)).fetchone()
        return (SourceSpec(*row[:4], **json.loads(row[6])), row[4], row[5]) if row else None

    def put_source(self, spec: SourceSpec, status: str, revision: int) -> None:
        with self.lock:
            settings = {"read_from_head": spec.read_from_head,
                        "refresh_interval": spec.refresh_interval,
                        "rotate_wait": spec.rotate_wait, "interval_sec": spec.interval_sec}
            self.db.execute("INSERT INTO sources(source_id,kind,selector,topic,status,revision,settings_json) "
                            "VALUES (?,?,?,?,?,?,?) ON CONFLICT(source_id) "
                            "DO UPDATE SET kind=excluded.kind,selector=excluded.selector,"
                            "topic=excluded.topic,status=excluded.status,revision=excluded.revision,"
                            "settings_json=excluded.settings_json",
                            (spec.source_id, spec.kind, spec.selector, spec.topic, status, revision,
                             json.dumps(settings, sort_keys=True)))
            self.db.commit()

    def bind_source(self, input_id: str, source_id: str) -> None:
        with self.lock:
            self.db.execute("UPDATE sources SET server_source_id=? WHERE source_id=?",
                            (source_id, input_id))
            self.db.commit()

    def bound_source_id(self, input_id: str) -> str | None:
        with self.lock:
            row = self.db.execute("SELECT server_source_id FROM sources WHERE source_id=?",
                                  (input_id,)).fetchone()
        return row[0] if row else None

    def set_source_status(self, source_id: str, status: str) -> None:
        with self.lock:
            self.db.execute("UPDATE sources SET status=? WHERE source_id=?", (status, source_id))
            self.db.commit()

    def delete_source(self, source_id: str) -> None:
        with self.lock:
            self.db.execute("DELETE FROM sources WHERE source_id=?", (source_id,))
            self.db.execute("DELETE FROM meta WHERE key IN (?,?,?)",
                            (f"tail_skip_warning:{source_id}",
                             f"tail_diag_offset:{source_id}",
                             f"tail_diag_unavailable:{source_id}"))
            self.db.commit()

    def command(self, command_id: str) -> tuple[str, dict[str, Any] | None] | None:
        with self.lock:
            row = self.db.execute("SELECT status,outcome FROM commands WHERE command_id=?",
                                  (command_id,)).fetchone()
        return (row[0], json.loads(row[1]) if row[1] else None) if row else None

    def accept_command(self, command_id: str, revision: int, payload: dict[str, Any]) -> None:
        with self.lock:
            self.db.execute("INSERT OR IGNORE INTO commands VALUES (?,?,?,?,NULL)",
                            (command_id, revision, json.dumps(payload, sort_keys=True), "accepted"))
            self.db.commit()

    def accept_with_report(self, command_id: str, revision: int,
                           payload: dict[str, Any], report: dict[str, Any]) -> int:
        """Persist command and its accepted report before any side effect."""
        with self.lock:
            try:
                self.db.execute("BEGIN IMMEDIATE")
                self.db.execute("INSERT INTO commands VALUES (?,?,?,?,NULL)",
                                (command_id, revision, json.dumps(payload, sort_keys=True),
                                 "accepted"))
                seq = int(self.get("report_seq", "0") or "0") + 1
                self.db.execute("INSERT INTO reports(seq,body) VALUES (?,?)",
                                (seq, json.dumps({**report, "report_seq": seq},
                                                 sort_keys=True)))
                self.db.execute("INSERT INTO meta(key,value) VALUES ('report_seq',?) "
                                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                                (str(seq),))
                self.db.commit()
                return seq
            except Exception:
                self.db.rollback()
                raise

    def pending_commands(self) -> list[dict[str, Any]]:
        with self.lock:
            rows = self.db.execute("SELECT payload FROM commands WHERE status IN ('accepted','waiting') "
                                   "ORDER BY revision").fetchall()
        return [json.loads(row[0]) for row in rows]

    def complete_command(self, command_id: str, status: str,
                         outcome: dict[str, Any]) -> None:
        if status not in {"applied", "failed", "waiting"}:
            raise ValueError("invalid command status")
        with self.lock:
            self.db.execute("UPDATE commands SET status=?,outcome=? WHERE command_id=?",
                            (status, json.dumps(outcome, sort_keys=True), command_id))
            self.db.commit()

    def finish_command(self, command_id: str, status: str,
                       outcome: dict[str, Any], revision: int,
                       report: dict[str, Any],
                       pending_endpoint: tuple[str, str] | None = None) -> int:
        """Commit command outcome, revision and report as one durable transition."""
        if status not in {"applied", "failed", "waiting"}:
            raise ValueError("invalid command status")
        with self.lock:
            try:
                self.db.execute("BEGIN IMMEDIATE")
                self.db.execute("UPDATE commands SET status=?,outcome=? WHERE command_id=?",
                                (status, json.dumps(outcome, sort_keys=True), command_id))
                if status != "waiting":
                    self.db.execute("INSERT INTO meta(key,value) VALUES ('revision',?) "
                                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                                    (str(revision),))
                    self.db.execute("INSERT INTO meta(key,value) VALUES ('last_command_id',?) "
                                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                                    (command_id,))
                seq = int(self.get("report_seq", "0") or "0") + 1
                report = {**report, "report_seq": seq, "revision":
                          revision if status != "waiting" else revision - 1}
                self.db.execute("INSERT INTO reports(seq,body) VALUES (?,?)",
                                (seq, json.dumps(report, sort_keys=True)))
                if pending_endpoint is not None and status == "applied":
                    for key, value in (("endpoint_pending_seq", str(seq)),
                                       ("endpoint_pending_server", pending_endpoint[0]),
                                       ("endpoint_pending_ca", pending_endpoint[1])):
                        self._set_registration_field(key, value)
                self.db.execute("INSERT INTO meta(key,value) VALUES ('report_seq',?) "
                                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                                (str(seq),))
                self.db.commit()
                return seq
            except Exception:
                self.db.rollback()
                raise

    def queue_report(self, body: dict[str, Any]) -> int:
        with self.lock:
            seq = int(self.get("report_seq", "0") or "0") + 1
            body = {**body, "report_seq": seq}
            self.db.execute("INSERT INTO reports(seq,body) VALUES (?,?)",
                            (seq, json.dumps(body, sort_keys=True)))
            self.db.execute("INSERT INTO meta(key,value) VALUES ('report_seq',?) "
                            "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (str(seq),))
            self.db.commit()
            return seq

    def next_report(self) -> tuple[int, dict[str, Any]] | None:
        with self.lock:
            row = self.db.execute("SELECT seq,body FROM reports WHERE acknowledged=0 "
                                  "ORDER BY seq LIMIT 1").fetchone()
        return (row[0], json.loads(row[1])) if row else None

    def acknowledge_report(self, seq: int) -> None:
        with self.lock:
            try:
                self.db.execute("BEGIN IMMEDIATE")
                self.db.execute("DELETE FROM reports WHERE seq=?", (seq,))
                if self.get("endpoint_pending_seq") == str(seq):
                    server = self.get("endpoint_pending_server")
                    ca_path = self.get("endpoint_pending_ca")
                    if server is None or ca_path is None:
                        raise RuntimeError("pending endpoint is incomplete")
                    self._set_registration_field("server", server)
                    self._set_registration_field("ca_path", ca_path)
                    self.db.execute("DELETE FROM meta WHERE key IN (?,?,?)",
                                    ("endpoint_pending_seq", "endpoint_pending_server",
                                     "endpoint_pending_ca"))
                self.db.commit()
            except BaseException:
                self.db.rollback()
                raise
