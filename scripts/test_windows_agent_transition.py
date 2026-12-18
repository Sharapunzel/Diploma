"""Synthetic, offline state handoff. No SCM, registration or live journals."""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import stat
import subprocess
import threading
import time
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from managed_agent.fluent_config import SourceSpec, render
from managed_agent.state import State
from scripts import windows_agent_transition as handoff

AGENT, FILE, SECURITY = uuid4(), uuid4(), uuid4()
SECOND, GLOB = uuid4(), uuid4()


def _blank(install: Path) -> None:
    root = install / "state"
    (root / "fluent").mkdir(parents=True)
    State(root / "control.db").close()


def _bookmark(directory, number):
    with closing(sqlite3.connect(directory / "cursor.db")) as db:
        db.execute("UPDATE in_winevtlog_channels SET bookmark_xml="
                   "\"<BookmarkList><Bookmark Channel='\" || name || \"' RecordId='\" || ? || "
                   "\"' IsCurrent='true'/></BookmarkList>\"", (number,))
        db.commit()


def _positions(root, spec, number):
    directory = root / "fluent" / UUID(spec.source_id).hex
    (directory / "storage").mkdir(parents=True)
    for drain, name in ((False, "fluent-bit.conf"), (True, "drain.conf")):
        (directory / name).write_text(render(
            spec, state_dir=directory, ca_file=root / "fluent/receiver-ca.pem",
            shared_key="a" * 64, receiver_port=24224, windows=True, drain=drain), encoding="utf-8")
    with closing(sqlite3.connect(directory / "cursor.db")) as db:
        if spec.kind == "winevtlog":
            db.execute("CREATE TABLE in_winevtlog_channels(name TEXT PRIMARY KEY, "
                       "bookmark_xml TEXT, time_updated INTEGER, created INTEGER)")
            db.execute("INSERT INTO in_winevtlog_channels VALUES (?, '', 1, 1)", (spec.selector,))
        else:
            db.execute("CREATE TABLE in_tail_files(id INTEGER PRIMARY KEY, name TEXT NOT NULL, "
                       "offset INTEGER, inode INTEGER, created INTEGER, rotated INTEGER DEFAULT 0, "
                       "offset_marker INTEGER DEFAULT 0, offset_marker_size INTEGER DEFAULT 0)")
            count = 70 if spec.kind == "glob" else 1
            db.executemany("INSERT INTO in_tail_files(name,offset,inode,created) VALUES (?,?,?,1)",
                           [(spec.selector.replace("*", str(i)), i + number, i + 1)
                            for i in range(count)])
        db.commit()
    if spec.kind == "winevtlog":
        _bookmark(directory, number)
    for suffix in ("-wal", "-shm"):
        (directory / ("cursor.db" + suffix)).touch()


def _known(value):
    return {"state": "known", "value": value}


def _export(entries, revision):
    card = {"agent_id": str(AGENT), "os_kind": "windows", "desired_revision": revision,
            "applied_revision": revision}
    last = max((i["command"] for i in entries), key=lambda x: x["revision"], default=None)
    pages = []
    ordered = sorted(entries, key=lambda x: x["input_id"])
    for offset in range(0, max(1, len(entries)), 50):
        sources = []
        for item in ordered[offset:offset + 50]:
            if item["source_id"] is None:
                continue
            sources.append({
                "agent_id": str(AGENT), "source_id": item["source_id"], "input_state": item["state"],
                "desired_agent_revision": revision, "applied_agent_revision": revision,
                "desired_input_revision": item["desired_revision"],
                "applied_input_revision": item["applied_revision"],
                "drain_warning": None, "input_warning": None, "pending": _known(0),
                "command": item["command"], "agent": _known({
                    "input_state": _known(item["state"]), "queue_bytes": _known(0),
                    "process_running": _known(False)})})
        pages.append(dict(card, total_inputs=len(entries), limit=50, offset=offset,
                          sources=sources[::-1], service=_known("running"), command=last))
    card.update(registered=True, revoked=False, deleted=False, revoke_pending=False,
                terminal_revision=revision, endpoint={"command": None}, access_rotation=None)
    return json.loads(json.dumps({"before": dict(card, inputs=entries),
                                  "after": dict(card, inputs=entries[::-1]), "pages": pages}))


def _seed(root, specs):
    entries = []
    revision = 0
    with closing(State(root / "control.db")) as state:
        state.save_registration(str(AGENT), "https://synthetic.invalid", str(root / "server-ca.pem"))
        state.queue_report({"synthetic": True})

        def command(key, action, **payload):
            nonlocal revision
            revision += 1
            token = str(uuid4())
            state.accept_command(token, revision, dict(
                type=action, source_id=key, revision=revision,
                agent_id=str(AGENT), command_id=token, **payload))
            state.complete_command(token, "applied", {"status": "applied", "queue_bytes": 0})
            return {"kind": action, "revision": revision, "state": "applied"}

        for index, (spec, mode) in enumerate(specs, 1):
            key = spec.source_id
            settings = {"kind": spec.kind, "selector": spec.selector,
                        "read_from_head": spec.read_from_head}
            if spec.kind == "winevtlog":
                settings.update(interval_sec=spec.interval_sec)
            else:
                settings.update(refresh_interval=spec.refresh_interval, rotate_wait=spec.rotate_wait)
            last = command(key, "prepare_source", settings=settings)
            source = None
            started = mode == "paused"
            state.put_source(spec, "paused" if started else "prepared", revision)
            if started:
                source = str(uuid4())
                command(key, "activate_source", server_source_id=source)
                state.bind_source(key, source)
                state.set(f"first_started:{key}", "1")
                last = command(key, "stop_source")
                _positions(root, spec, index)
            if mode != "local":
                entries.append({
                    "agent_id": str(AGENT), "input_id": key, "source_id": source,
                    "frozen": started, "desired_revision": 1, "applied_revision": 1,
                    "desired_settings": settings, "applied_settings": settings, "state": mode,
                    "command": last, "warning": None, "drain_warning": None,
                    "uncertain_delivery_risk_accepted_at": None})
        state.set("revision", str(revision))
    (root.parent.parent / "server.json").write_text(json.dumps(_export(entries, revision)))


def _specs(folder, count):
    if count == 1:
        return [(SourceSpec(str(FILE), "glob", str(folder / "service *.log")), "paused")]
    items = [(SourceSpec(str(FILE), "file", str(folder / "BGL-full.jsonl"),
                         refresh_interval=2), "paused"),
             (SourceSpec(str(SECURITY), "winevtlog", "Security", interval_sec=3), "paused"),
             (SourceSpec(str(SECOND), "winevtlog", "Security"), "paused"),
             (SourceSpec(str(GLOB), "glob", str(folder / "x*.jsonl")), "paused")]
    for index in range(4, count):
        kind = ("prepared", "cancelled", "local")[index - 4] if index <= 6 else "paused"
        items.append((SourceSpec(str(uuid4()), "winevtlog", "System"), kind))
    return items[:count]


@pytest.fixture
def install(tmp_path_factory, monkeypatch, request):
    # Replace the OS and network boundaries only. The filesystem, SQLite,
    # inventory, handoff and recovery checks run on isolated synthetic data.
    tmp_path = tmp_path_factory.mktemp("w")
    directory = tmp_path / "Agent"
    _blank(directory)
    monkeypatch.setattr(handoff, "_private", lambda path: None)
    monkeypatch.setattr(handoff, "_new_vault", lambda path: path.mkdir())
    monkeypatch.setattr(handoff, "_protect_scratch", lambda path: None)
    monkeypatch.setattr(handoff, "_check_packages", lambda *_args: None)

    def machine(path, expected, *, live=False):
        assert path == directory
        if (path / "version").read_text() != expected:
            raise handoff.UnsafeTransition("Unexpected package")

    monkeypatch.setattr(handoff, "_check_machine", machine)
    (directory / "version").write_text(handoff.OLD)
    root = directory / "state"
    (root / "control.secret").write_bytes(b"synthetic-control")
    (root / "ingest.secret").write_bytes(b"synthetic-ingest")
    (root / "receiver").mkdir()
    (root / "receiver" / "shared.key").write_bytes(b"synthetic-forward")
    (root / "server-ca.pem").write_bytes(b"synthetic-ca")
    _seed(root, _specs(tmp_path, getattr(request, "param", 2)))
    return directory


def _server(install):
    return json.loads((install.parent / "server.json").read_text())


def _run(install, action, *, rollback=False, agent=AGENT, recover_sha256=None,
         server=None, proof=None):
    if action in {"preflight", "save"} and server is None:
        server = _server(install)
    if action == "save" and proof is None:
        proof = _run(install, "preflight", rollback=rollback, agent=agent, server=server)
    return handoff.transition(action, install, agent, rollback=rollback,
                              packages=install.parent, server=server, preflight_sha256=proof,
                              recover_sha256=recover_sha256)


def _upgrade(install):
    _run(install, "save")
    assert not (install / "state").exists()
    (install / "version").write_text(handoff.NEW)
    _blank(install)
    _run(install, "restore")
    _run(install, "verify")


@pytest.mark.parametrize("loss", [False, True])
def test_round_trip_and_fresh_rollback(install, loss):
    root = install / "state"
    before = handoff._inventory(root)
    with closing(State(root / "control.db")) as state:
        bindings = {spec: state.bound_source_id(spec.source_id)
                    for spec, _, _ in state.sources()}
    _upgrade(install)
    assert handoff._inventory(root) == before
    with closing(State(root / "control.db")) as state:
        assert state.get("agent_id") == str(AGENT)
        assert {spec: state.bound_source_id(spec.source_id)
                for spec, _, _ in state.sources()} == bindings
        assert state.next_report()[0] == 1
        state.acknowledge_report(1)
        state.queue_report({"after": "upgrade"})
    _bookmark(root / "fluent" / SECURITY.hex, 101)
    after = handoff._inventory(root)
    with pytest.raises(handoff.UnsafeTransition, match="differs"):
        _run(install, "restore")
    assert handoff._inventory(root) == after
    digest = _run(install, "save", rollback=True)
    (install / "version").write_text(handoff.OLD)
    _blank(install)
    if loss:
        vault = install.with_name("Agent.from-0.1.11")
        (vault / "original").rename(install.parent / "unavailable")
    _run(install, "restore", rollback=True, recover_sha256=digest if loss else None)
    assert handoff._inventory(root) == after
    with closing(State(root / "control.db")) as state:
        assert state.next_report()[0] == 2


def test_denied_detach_leaves_state_in_place_without_recovery_authority(install, monkeypatch):
    root = install / "state"
    vault = install.with_name("Agent.from-0.1.10")
    before = handoff._inventory(root)
    rename = Path.rename

    def deny_detach(path, target):
        if path == root and target == vault / "original":
            raise PermissionError("state in use")
        return rename(path, target)

    monkeypatch.setattr(Path, "rename", deny_detach)
    with pytest.raises(PermissionError, match="state in use"):
        _run(install, "save")
    assert handoff._inventory(root) == before == handoff._inventory(vault / "snapshot")
    assert {p.name for p in vault.iterdir()} == {"snapshot", "inputs.json", "sealed"}
    digest = handoff._fingerprint(vault, AGENT, before)
    with pytest.raises(handoff.UnsafeTransition):
        _run(install, "abort", recover_sha256=digest)
    assert handoff._inventory(root) == before


def test_abort_and_interrupted_publish(install, monkeypatch):
    before = handoff._inventory(install / "state")
    digest = _run(install, "save")
    _blank(install)
    move = Path.rename

    def interrupt(path, destination):
        if path.name == "original":
            raise OSError("interrupted")
        return move(path, destination)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "rename", interrupt)
        with pytest.raises(OSError, match="interrupted"):
            _run(install, "abort")
    assert not (install / "state").exists()
    with pytest.raises(handoff.UnsafeTransition, match="never published"):
        _run(install, "abort", recover_sha256=digest)
    _run(install, "abort")
    assert handoff._inventory(install / "state") == before


def test_abort_after_new_unregistered_service_started(install):
    before = handoff._inventory(install / "state")
    _run(install, "save")
    (install / "version").write_text(handoff.NEW)
    _blank(install)
    _run(install, "quarantine")
    assert not (install / "state").exists()
    (install / "version").write_text(handoff.OLD)
    _blank(install)
    _run(install, "abort")
    assert handoff._inventory(install / "state") == before


@pytest.mark.parametrize("install", [2, 7], indirect=True)
@pytest.mark.parametrize("rollback", [False, True])
@pytest.mark.parametrize("finish", ["restore", "abort"])
def test_interrupted_restore_after_clean_autostart(install, monkeypatch, rollback, finish):
    root = install / "state"
    source, target = handoff.OLD, handoff.NEW
    if rollback:
        _upgrade(install)
        source, target = target, source
        _bookmark(root / "fluent" / SECURITY.hex, 102)
        with closing(State(root / "control.db")) as db:
            db.acknowledge_report(1)
            db.queue_report({"after": "upgrade"})
    vault = install.with_name(f"Agent.from-{source}")
    with closing(State(root / "control.db")) as db:
        bindings = {row: db.bound_source_id(row[0].source_id) for row in db.sources()}
        report = db.next_report()
    before = handoff._inventory(root)
    digest = _run(install, "save", rollback=rollback)
    (install / "version").write_text(target)
    _blank(install)
    (root / "service.log").write_text(target)
    clean_target = handoff._inventory(root)
    move = Path.rename

    def interrupt(path, destination):
        if path == vault / "original" and destination == root:
            raise OSError("interrupted publication")
        return move(path, destination)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "rename", interrupt)
        with pytest.raises(OSError, match="interrupted publication"):
            _run(install, "restore", rollback=rollback)
    assert not root.exists()
    assert handoff._inventory(vault / "unregistered") == clean_target
    assert handoff._inventory(vault / "original") == handoff._inventory(vault / "snapshot") == before
    assert not (vault / "pending").exists()
    assert (vault / "published").read_text() == digest
    with pytest.raises(handoff.UnsafeTransition, match="never published"):
        _run(install, "restore", rollback=rollback, recover_sha256=digest)

    if finish == "abort":
        _run(install, "quarantine", rollback=rollback)
        (install / "version").write_text(source)
        _blank(install)
        (root / "service.log").write_text(source)
        clean_source = handoff._inventory(root)
    _run(install, finish, rollback=rollback)
    if finish == "abort":
        assert handoff._inventory(vault / "unregistered-abort") == clean_source
    else:
        _run(install, "verify", rollback=rollback)
    assert handoff._inventory(vault / "unregistered") == clean_target
    assert handoff._inventory(root) == handoff._inventory(vault / "snapshot") == before
    with closing(State(root / "control.db")) as db:
        assert db.get("agent_id") == str(AGENT)
        assert {row: db.bound_source_id(row[0].source_id) for row in db.sources()} == bindings
        assert db.next_report() == report
        assert db.get("report_seq") == str(report[0])


@pytest.mark.parametrize(("action", "occupied"), [
    ("restore", "unregistered"), ("quarantine", "abandoned"), ("abort", "unregistered-abort"),
])
def test_never_replace_occupied_directory(install, action, occupied):
    _run(install, "save")
    if action != "abort":
        (install / "version").write_text(handoff.NEW)
    _blank(install)
    vault = install.with_name("Agent.from-0.1.10")
    (vault / occupied).mkdir()
    before = handoff._inventory(install.parent)
    with pytest.raises(handoff.UnsafeTransition, match="occupied"):
        _run(install, action)
    assert handoff._inventory(install.parent) == before


@pytest.mark.parametrize("action", ["restore", "abort"])
@pytest.mark.parametrize("loss", ["original", "cursor"])
def test_explicit_recovery_before_publication(install, action, loss):
    root = install / "state"
    expected = handoff._inventory(root)
    digest = _run(install, "save")
    assert len(digest) == 64
    vault = install.with_name("Agent.from-0.1.10")
    original = vault / "original"
    if action == "restore":
        (install / "version").write_text(handoff.NEW)
        _blank(install)
    if loss == "original":
        original.rename(install.parent / "unavailable")
    else:
        (original / "fluent" / SECURITY.hex / "cursor.db-wal").unlink()
    with pytest.raises((handoff.UnsafeTransition, OSError)):
        _run(install, action)
    _run(install, action, recover_sha256=digest)
    assert handoff._inventory(root) == handoff._inventory(vault / "snapshot") == expected
    assert (vault / "incomplete").exists() == (loss == "cursor")
    assert not (vault / "pending").exists()
    assert (vault / "published").exists()


@pytest.mark.parametrize("reason", [
    "no_marker", "wrong_marker", "wrong_digest", "damaged_backup", "changed_cursor",
    "new_report", "undelivered", "registered_target", "previous_publication",
])
def test_refuse_unproven_snapshot_or_freshness(install, reason):
    root = install / "state"
    vault = install.with_name("Agent.from-0.1.10")
    original = vault / "original"
    digest = _run(install, "save")
    (install / "version").write_text(handoff.NEW)
    _blank(install)
    if reason == "previous_publication":
        _run(install, "restore")
        with closing(State(root / "control.db")) as db:
            db.queue_report({"newer": True})
        root.rename(install.parent / "newer-but-unavailable")
        _blank(install)
    else:
        (original / "fluent" / FILE.hex / "cursor.db-wal").unlink()
    if reason == "no_marker":
        (vault / "pending").unlink()
    elif reason == "wrong_marker":
        (vault / "pending").write_bytes(b"partial")
    elif reason == "wrong_digest":
        digest = "0" * 64
    elif reason == "damaged_backup":
        (vault / "snapshot" / "fluent" / FILE.hex / "cursor.db-wal").write_bytes(b"corrupt")
    elif reason == "changed_cursor":
        (original / "fluent" / SECURITY.hex / "cursor.db").write_bytes(b"changed")
    elif reason == "new_report":
        with closing(State(original / "control.db")) as db:
            db.queue_report({"newer": True})
    elif reason == "undelivered":
        (original / "fluent" / FILE.hex / "storage" / "chunk").write_bytes(b"pending")
    elif reason == "registered_target":
        with closing(State(root / "control.db")) as db:
            db.set("agent_id", str(AGENT))
    before = handoff._inventory(vault), handoff._inventory(root)
    with pytest.raises(handoff.UnsafeTransition):
        _run(install, "restore", recover_sha256=digest)
    assert (handoff._inventory(vault), handoff._inventory(root)) == before


def test_only_empty_service_temp_sockets_are_transient(install, monkeypatch):
    root = install / "state"
    (root / "tmp").mkdir()
    endpoint = root / "tmp" / "endpoint.tmp"
    endpoint.touch()
    real_lstat = Path.lstat

    def endpoint_info(path):
        if path.name == "endpoint.tmp":
            return SimpleNamespace(st_mode=stat.S_IFREG, st_size=real_lstat(path).st_size,
                                   st_nlink=1, st_reparse_tag=0x80000023,
                                   st_file_attributes=stat.FILE_ATTRIBUTE_REPARSE_POINT)
        return real_lstat(path)

    monkeypatch.setattr(Path, "lstat", endpoint_info)
    _upgrade(install)
    assert endpoint.exists()
    assert not (install.with_name("Agent.from-0.1.10") / "snapshot/tmp/endpoint.tmp").exists()
    endpoint.write_bytes(b"unexpected")
    with pytest.raises(handoff.UnsafeTransition):
        handoff._inventory(root)
    endpoint.write_bytes(b"")
    endpoint.rename(root / "endpoint.tmp")
    with pytest.raises(handoff.UnsafeTransition):
        handoff._inventory(root)


def test_incomplete_backup_never_detaches_state(install, monkeypatch):
    before = handoff._inventory(install / "state")
    copy = shutil.copyfileobj

    def fail(source, backup, *args):
        if "snapshot" in Path(backup.name).parts:
            raise OSError("disk full")
        return copy(source, backup, *args)

    monkeypatch.setattr(handoff.shutil, "copyfileobj", fail)
    with pytest.raises(OSError, match="disk full"):
        _run(install, "save")
    assert handoff._inventory(install / "state") == before


@pytest.mark.parametrize("reason", [
    "wrong_version", "wrong_agent", "hardlink", "vault_exists", "pending", "running",
    "cursor_lost", "queue", "unsafe_acl", "missing_secret", "control_wal", "reparse",
])
def test_reject_unsafe_save(install, monkeypatch, reason):
    root = install / "state"
    folder = root / "fluent" / FILE.hex
    if reason == "wrong_version":
        (install / "version").write_text("0.1.9")
    elif reason == "hardlink":
        (root / "link").hardlink_to(root / "control.secret")
    elif reason == "vault_exists":
        install.with_name("Agent.from-0.1.10").mkdir()
    elif reason == "pending":
        with closing(State(root / "control.db")) as db:
            db.accept_command(str(uuid4()), 18, {})
    elif reason == "running":
        with closing(State(root / "control.db")) as db:
            db.set_source_status(str(FILE), "active")
    elif reason == "cursor_lost":
        (folder / "cursor.db").unlink()
    elif reason == "queue":
        (folder / "storage" / "chunk").write_bytes(b"unacknowledged")
    elif reason == "unsafe_acl":
        def refuse(path):
            if path.name == "cursor.db":
                raise handoff.UnsafeTransition("unsafe")
        monkeypatch.setattr(handoff, "_private", refuse)
    elif reason == "missing_secret":
        (root / "ingest.secret").unlink()
    elif reason == "control_wal":
        (root / "control.db-wal").write_bytes(b"uncheckpointed")
    elif reason == "reparse":
        original = Path.lstat

        def reparse(path):
            if path.name == "storage":
                return SimpleNamespace(st_mode=stat.S_IFDIR,
                                       st_file_attributes=stat.FILE_ATTRIBUTE_REPARSE_POINT)
            return original(path)

        monkeypatch.setattr(Path, "lstat", reparse)
    with pytest.raises((handoff.UnsafeTransition, OSError)):
        _run(install, "save", agent=uuid4() if reason == "wrong_agent" else AGENT)
    assert (root / "control.db").is_file()
    assert not (install.with_name("Agent.from-0.1.10") / "original").exists()


@pytest.mark.parametrize("reason", ["wrong_agent", "already_enrolled", "damaged_backup"])
def test_restore_never_overwrites_unsafe_state(install, reason):
    _run(install, "save")
    (install / "version").write_text(handoff.NEW)
    _blank(install)
    if reason == "already_enrolled":
        with closing(State(install / "state" / "control.db")) as db:
            db.set("agent_id", str(uuid4()))
    if reason == "damaged_backup":
        vault = install.with_name("Agent.from-0.1.10")
        (vault / "snapshot" / "control.secret").write_bytes(b"changed")
    before = handoff._inventory(install / "state")
    with pytest.raises(handoff.UnsafeTransition):
        _run(install, "restore", agent=uuid4() if reason == "wrong_agent" else AGENT)
    assert handoff._inventory(install / "state") == before


@pytest.mark.skipif(os.name != "nt", reason="Requires Windows security descriptors")
def test_state_acl_with_synthetic_descriptors(tmp_path, monkeypatch):
    security = pytest.importorskip("win32security")

    def descriptor(*_args):
        return security.ConvertStringSecurityDescriptorToSecurityDescriptor(
            rule, security.SDDL_REVISION_1)

    monkeypatch.setattr(security, "GetNamedSecurityInfo", descriptor)
    rule = "O:SYD:P(A;OICI;FA;;;BA)(A;OICI;FA;;;SY)"
    handoff._private(tmp_path)
    for rule in ("O:SYD:P(A;;FA;;;BA)(A;;FA;;;SY)(A;;FR;;;BU)",
                 "O:BUD:P(A;;FA;;;BA)(A;;FA;;;SY)",
                 "O:SYD:P(A;;FA;;;SY)"):
        with pytest.raises(handoff.UnsafeTransition):
            handoff._private(tmp_path)


@pytest.mark.skipif(os.name != "nt", reason="Requires Windows SCM constants")
def test_service_and_package_guard(tmp_path, monkeypatch):
    scm = pytest.importorskip("win32service")
    from managed_agent import windows_security

    monkeypatch.setattr(windows_security, "ensure_secure_install_path", lambda _path: None)
    monkeypatch.setattr(scm, "OpenSCManager", lambda *_args: None)
    monkeypatch.setattr(scm, "OpenService", lambda *_args: None)
    monkeypatch.setattr(scm, "CloseServiceHandle", lambda *_args: None)
    command = f'"{tmp_path / "managed-agent.exe"}" service'
    config = [scm.SERVICE_WIN32_OWN_PROCESS, scm.SERVICE_DISABLED, 0,
              command, "", 0, None, "LocalSystem"]
    status = [0, scm.SERVICE_STOPPED]
    monkeypatch.setattr(scm, "QueryServiceConfig", lambda *_args: config)
    monkeypatch.setattr(scm, "QueryServiceStatus", lambda *_args: status)
    manifest = {"agent_version": handoff.OLD, "fluent_bit_version": "5.2.1",
                "target": "Windows 11 x64"}
    for binary, field in (("managed-agent.exe", "agent_binary_sha256"),
                          ("fluent-bit/bin/fluent-bit.exe", "fluent_bit_binary_sha256"),
                          ("fluent-bit/bin/fluent-bit.dll", "fluent_bit_library_sha256")):
        path = tmp_path / binary
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"synthetic-payload")
        manifest[field] = handoff._sha(path)
    (tmp_path / "BUILD-MANIFEST.json").write_text(json.dumps(manifest))
    handoff._check_machine(tmp_path, handoff.OLD)
    with pytest.raises(handoff.UnsafeTransition):
        handoff._check_machine(tmp_path, handoff.OLD, live=True)
    with monkeypatch.context() as patch:
        def require_access(_manager, _name, rights):
            for flag in (scm.SERVICE_CHANGE_CONFIG, scm.SERVICE_START, scm.SERVICE_STOP):
                assert rights & flag
        patch.setattr(scm, "OpenService", require_access)
        config[1], status[1] = scm.SERVICE_AUTO_START, scm.SERVICE_RUNNING
        handoff._check_machine(tmp_path, handoff.OLD, live=True)
        config[1], status[1] = scm.SERVICE_DISABLED, scm.SERVICE_STOPPED
    for fields, index, changed in ((status, 1, scm.SERVICE_RUNNING),
                                   (config, 1, scm.SERVICE_AUTO_START),
                                   (config, 3, '"wrong-path" service'),
                                   (config, 7, "LocalService")):
        saved = fields[index]
        fields[index] = changed
        with pytest.raises(handoff.UnsafeTransition):
            handoff._check_machine(tmp_path, handoff.OLD)
        fields[index] = saved
    (tmp_path / "managed-agent.exe").write_bytes(b"changed")
    with pytest.raises(handoff.UnsafeTransition, match="binary"):
        handoff._check_machine(tmp_path, handoff.OLD)


@pytest.mark.parametrize("install", [0, 1, 2, 3, 7, 104], indirect=True)
def test_complete_registration_round_trip(install):
    root = install / "state"
    before = handoff._inventory(root)
    server = _server(install)
    proof = _run(install, "preflight", server=server)
    assert handoff._inventory(root) == before
    for page in server["pages"]:
        page["service"] = _known("stopped")
    _run(install, "save", proof=proof, server=server)
    vault = install.with_name("Agent.from-0.1.10")
    plan = json.loads((vault / "inputs.json").read_bytes())
    with closing(handoff._control(vault / "snapshot")) as db:
        rows = db.execute("SELECT source_id, server_source_id, revision FROM sources").fetchall()
    assert {key: (item["source"], item["revision"]) for key, item in plan["inputs"].items()} == {
        key: (source, seq) for key, source, seq in rows}
    if len(rows) == 104:
        assert len(server["pages"]) == 3 and len(plan["server"]["inputs"]) == 103
    if len(rows) >= 3:
        a, b = [plan["inputs"][str(key)] for key in (SECURITY, SECOND)]
        assert a["settings"]["selector"] == b["settings"]["selector"] == "Security"
        assert a["source"] != b["source"] and a["position"] != b["position"]
    if len(rows) >= 7:
        drafts = [item for item in plan["inputs"].values() if item["source"] is None]
        assert len(drafts) == 3 and all(item["position"] is None for item in drafts)
    _run(install, "abort")
    assert handoff._inventory(root) == before
    assert not (vault / "original").exists()


@pytest.mark.parametrize("install", [0, 1, 3, 7], indirect=True)
def test_every_input_survives_upgrade_and_newer_rollback(install):
    root = install / "state"
    before = handoff._inventory(root)
    _upgrade(install)
    assert handoff._inventory(root) == before
    with closing(State(root / "control.db")) as db:
        db.acknowledge_report(1)
        db.queue_report({"synthetic": "newer"})
    if (root / "fluent" / SECOND.hex).exists():
        _bookmark(root / "fluent" / SECOND.hex, 867)
    cursor = root / "fluent" / GLOB.hex / "cursor.db"
    if cursor.exists():
        with closing(sqlite3.connect(cursor)) as db:
            db.execute("UPDATE in_tail_files SET offset=333 WHERE id=70")
            db.commit()
    newer = handoff._inventory(root)
    assert before != newer
    digest = _run(install, "save", rollback=True)
    (install / "version").write_text(handoff.OLD)
    _blank(install)
    vault = install.with_name("Agent.from-0.1.11")
    (vault / "original").rename(install.parent / "unavailable")
    _run(install, "restore", rollback=True, recover_sha256=digest)
    _run(install, "verify", rollback=True)
    assert handoff._inventory(root) == newer


@pytest.mark.parametrize("install", [3], indirect=True)
@pytest.mark.parametrize("reason", [
    "read_failure", "unregistered", "incomplete", "all_missing", "missing_second",
    "rebound", "duplicate_input", "duplicate_source", "extra_source", "pending_command",
    "revision", "selector", "changed_after", "stale", "active", "pending_delivery",
    "unknown_queue", "nonempty_queue", "process", "rights", "no_rollback", "occupied_rollback",
])
def test_preflight_refuses_before_service_interruption(install, monkeypatch, reason):
    calls = []
    machine = handoff._check_machine

    def observe(*args, live):
        calls.append(live)
        if reason == "rights":
            raise PermissionError
        machine(*args, live=live)

    monkeypatch.setattr(handoff, "_check_machine", observe)
    server = _server(install)
    card = server["before"]
    inputs = card["inputs"]
    page = server["pages"][0]
    other = next(row for row in inputs if row["input_id"] == str(SECOND))
    source = next(row for row in page["sources"] if row["source_id"] == other["source_id"])
    if reason == "read_failure":
        server["pages"] = []
    elif reason == "unregistered":
        card["registered"] = False
    elif reason == "incomplete":
        page["sources"].remove(source)
    elif reason == "all_missing":
        server = _export([], 0)
    elif reason == "missing_second":
        inputs.remove(other)
        server = _export(inputs, card["desired_revision"])
    elif reason == "rebound":
        first = inputs[1]
        first["source_id"], other["source_id"] = other["source_id"], first["source_id"]
        server = _export(inputs, card["desired_revision"])
    elif reason == "duplicate_input":
        other["input_id"] = inputs[0]["input_id"]
        server = _export(inputs, card["desired_revision"])
    elif reason == "duplicate_source":
        other["source_id"] = inputs[0]["source_id"]
        server = _export(inputs, card["desired_revision"])
    elif reason == "extra_source":
        inputs.append({**other, "input_id": str(uuid4()), "source_id": str(uuid4())})
        server = _export(inputs, card["desired_revision"])
    elif reason == "pending_command":
        other["command"]["state"] = "waiting"
        server = _export(inputs, card["desired_revision"])
    elif reason == "revision":
        other["applied_revision"] = other["desired_revision"] = 2
        server = _export(inputs, card["desired_revision"])
    elif reason == "selector":
        for key in ("applied_settings", "desired_settings"):
            other[key]["selector"] = "System"
        server = _export(inputs, card["desired_revision"])
    elif reason == "changed_after":
        server["after"]["inputs"].pop()
    elif reason == "stale":
        page["service"]["state"] = "stale"
    elif reason == "active":
        other["state"] = "active"
        server = _export(inputs, card["desired_revision"])
    elif reason == "pending_delivery":
        source["pending"] = _known(1)
    elif reason == "unknown_queue":
        source["agent"]["value"]["queue_bytes"]["state"] = "unknown"
    elif reason == "nonempty_queue":
        source["agent"]["value"]["queue_bytes"] = _known(3)
    elif reason == "process":
        source["agent"]["value"]["process_running"] = _known(True)
    elif reason == "no_rollback":
        def denied(*args):
            raise FileNotFoundError
        monkeypatch.setattr(handoff, "_check_packages", denied)
    elif reason == "occupied_rollback":
        install.with_name("Agent.from-0.1.11").mkdir()
    before = handoff._inventory(install.parent)
    with pytest.raises((handoff.UnsafeTransition, OSError)):
        _run(install, "preflight", server=server)
    assert calls == [True] and handoff._inventory(install.parent) == before


def test_pagination_covers_empty_intermediate_page_and_last_binding():
    entries = []
    for index in range(101):
        settings = {"kind": "winevtlog", "selector": "System", "read_from_head": False,
                    "interval_sec": 1}
        started = index in {0, 100}
        entries.append({
            "agent_id": str(AGENT), "input_id": str(UUID(int=index + 1)),
            "source_id": str(uuid4()) if started else None,
            "state": "paused" if started else "prepared", "frozen": started,
            "desired_settings": settings, "applied_settings": settings,
            "desired_revision": 1, "applied_revision": 1, "warning": None,
            "drain_warning": None, "uncertain_delivery_risk_accepted_at": None,
            "command": {"kind": "stop_source" if started else "prepare_source",
                        "state": "applied", "revision": 3 + index},
        })
    data = _export(entries, 105)
    assert [len(p["sources"]) for p in data["pages"]] == [1, 0, 1]
    assert len(handoff.checked_server(data, AGENT, live=True)["inputs"]) == 101
    for index in range(3):
        data = _export(entries, 105)
        data["pages"].pop(index)
        with pytest.raises(ValueError):
            handoff.checked_server(data, AGENT, live=True)
    for field in ("total_inputs", "offset", "limit"):
        data = _export(entries, 105)
        data["pages"][-1][field] -= 1
        with pytest.raises(ValueError):
            handoff.checked_server(data, AGENT, live=True)


@pytest.mark.parametrize("install", [7], indirect=True)
@pytest.mark.parametrize("reason", [
    "unpaused", "queue", "queue_missing", "missing_position", "corrupt", "wrong_channel",
    "swap_cursors", "config", "name", "lost_glob_row", "settings", "version", "swapped_binding",
    "dropped_local", "lost_second", "lost_all", "no_proof", "drain", "server_changed",
])
def test_save_rechecks_all_local_inputs_and_never_detaches_on_drift(install, reason):
    root = install / "state"
    directory = root / "fluent" / SECOND.hex
    proof = _run(install, "preflight")
    cursor = directory / "cursor.db"
    server = _server(install)
    if reason == "unpaused":
        with closing(State(root / "control.db")) as db:
            db.set_source_status(str(SECOND), "active")
    elif reason == "queue":
        (directory / "storage/chunk").write_bytes(b"pending")
    elif reason == "queue_missing":
        (directory / "storage").rmdir()
    elif reason == "missing_position":
        cursor.unlink()
    elif reason == "corrupt":
        cursor.write_bytes(b"not a database")
    elif reason == "wrong_channel":
        with closing(sqlite3.connect(cursor)) as db:
            db.execute("UPDATE in_winevtlog_channels SET name='System'")
            db.commit()
    elif reason == "swap_cursors":
        first = root / "fluent" / SECURITY.hex / "cursor.db"
        value = first.read_bytes()
        first.write_bytes(cursor.read_bytes())
        cursor.write_bytes(value)
    elif reason == "config":
        shutil.copyfile(root / "fluent" / SECURITY.hex / "fluent-bit.conf",
                        directory / "fluent-bit.conf")
    elif reason == "name":
        directory.rename(directory.with_name(uuid4().hex))
    elif reason == "lost_glob_row":
        with closing(sqlite3.connect(root / "fluent" / GLOB.hex / "cursor.db")) as db:
            db.execute("DELETE FROM in_tail_files WHERE id=70")
            db.commit()
    elif reason == "server_changed":
        server["pages"][0]["sources"].pop()
    elif reason == "no_proof":
        proof = ""
    else:
        with closing(sqlite3.connect(root / "control.db")) as db:
            second = (str(SECOND),)
            if reason == "settings":
                db.execute("UPDATE sources SET selector='System' WHERE source_id=?", second)
            elif reason == "version":
                db.execute("UPDATE sources SET revision=revision+1 WHERE source_id=?", second)
            elif reason == "swapped_binding":
                db.execute("UPDATE sources SET server_source_id=(SELECT server_source_id "
                           "FROM sources WHERE source_id=?) WHERE source_id=?", (str(SECURITY), *second))
            elif reason == "dropped_local":
                db.execute("DELETE FROM sources WHERE server_source_id IS NULL")
            elif reason == "lost_second":
                db.execute("DELETE FROM sources WHERE source_id=?", second)
            elif reason == "lost_all":
                db.execute("DELETE FROM sources")
            elif reason == "drain":
                db.execute("UPDATE commands SET outcome=? WHERE revision=9",
                           (json.dumps({"status": "applied", "queue_bytes": 1}),))
            db.commit()
    before = handoff._inventory(install.parent)
    with pytest.raises((handoff.UnsafeTransition, OSError)):
        _run(install, "save", proof=proof, server=server)
    assert handoff._inventory(install.parent) == before


@pytest.mark.parametrize("install", [7], indirect=True)
@pytest.mark.parametrize("reason", ["plan", "removed_draft", "damaged_backup", "both_cursors"])
def test_failed_publication_preserves_all_remaining_data(install, reason):
    digest = _run(install, "save")
    vault = install.with_name("Agent.from-0.1.10")
    (install / "version").write_text(handoff.NEW)
    _blank(install)
    if reason == "plan":
        (vault / "inputs.json").write_text("{}")
    elif reason == "both_cursors":
        for tree in ("original", "snapshot"):
            _bookmark(vault / tree / "fluent" / SECOND.hex, 878)
    else:
        tree = "original" if reason == "removed_draft" else "snapshot"
        with closing(sqlite3.connect(vault / tree / "control.db")) as db:
            db.execute("DELETE FROM sources WHERE server_source_id IS NULL")
            db.commit()
    before = handoff._inventory(install.parent)
    with pytest.raises(handoff.UnsafeTransition):
        _run(install, "restore", recover_sha256=digest if reason == "damaged_backup" else None)
    assert handoff._inventory(install.parent) == before


@pytest.mark.parametrize("install", [3], indirect=True)
def test_preflight_observes_wal_without_changing_original_and_allows_heartbeat(install):
    root = install / "state"
    with closing(State(root / "control.db")) as db:
        db.queue_report({"heartbeat": 1})
        expected = handoff._inventory(root)
        assert (root / "control.db-wal").stat().st_size
        proof = _run(install, "preflight")
        assert handoff._inventory(root) == expected
        db.queue_report({"heartbeat": 2})
    latest = handoff._inventory(root)
    _run(install, "save", proof=proof)
    _run(install, "abort")
    assert handoff._inventory(root) == latest


@pytest.mark.parametrize("install", [3], indirect=True)
def test_server_position_is_checked_by_input(install):
    server = _server(install)
    item = server["before"]["inputs"][0]
    source = next(s for s in server["pages"][0]["sources"] if s["source_id"] == item["source_id"])
    pos = {"path": item["applied_settings"]["selector"], "inode": 1, "offset": 1}
    source["agent"]["value"]["read_boundary"] = _known({"status": "known", "files": [pos]})
    before = handoff._inventory(install.parent)
    _run(install, "preflight", server=server)
    pos["offset"] = 2
    with pytest.raises(handoff.UnsafeTransition):
        _run(install, "preflight", server=server)
    assert handoff._inventory(install.parent) == before


@pytest.mark.parametrize("install", [3], indirect=True)
def test_group_pause_checks_each_outcome(install):
    root = install / "state"
    server = _server(install)
    card = server["before"]
    seq = card["desired_revision"] + 1
    entries = card["inputs"]
    server = _export(entries, seq)
    group = {"kind": "stop_all_sources", "state": "applied"}
    server["pages"][0]["command"] = group
    for source in server["pages"][0]["sources"]:
        source["command"] = group
    token = str(uuid4())
    rows = [{"source_id": i["input_id"], "queue_bytes": 0, "status": "applied"} for i in entries]
    with closing(State(root / "control.db")) as db:
        db.accept_command(token, seq, {"agent_id": str(AGENT), "revision": seq,
                                      "type": "stop_all_sources"})
        db.set("revision", str(seq))
        db.complete_command(token, "applied", {"status": "applied", "sources": rows})
    _run(install, "preflight", server=server)
    rows[-1]["queue_bytes"] = 1
    with closing(State(root / "control.db")) as db:
        db.complete_command(token, "applied", {"status": "applied", "sources": rows})
    before = handoff._inventory(root)
    with pytest.raises(handoff.UnsafeTransition):
        _run(install, "preflight", server=server)
    assert handoff._inventory(root) == before


@pytest.mark.parametrize("install", [7], indirect=True)
def test_interrupted_marking_can_only_return_the_intact_original(install, monkeypatch):
    root = install / "state"
    before = handoff._inventory(root)
    rename = Path.rename

    def interrupt(path, target):
        if path.name == "sealed":
            raise OSError("marker")
        return rename(path, target)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "rename", interrupt)
        with pytest.raises(OSError, match="marker"):
            _run(install, "save")
    vault = install.with_name("Agent.from-0.1.10")
    assert not root.exists() and handoff._inventory(vault / "original") == before
    with pytest.raises(handoff.UnsafeTransition):
        _run(install, "abort", recover_sha256=(vault / "sealed").read_text())
    _run(install, "abort")
    assert handoff._inventory(root) == before


@pytest.mark.parametrize("install", [7], indirect=True)
@pytest.mark.parametrize("case", ["missing_all", "old_sequence", "missing_prepared", "old_preflight"])
def test_rollback_requires_new_and_complete_evidence(install, case):
    proof = _run(install, "preflight")
    _upgrade(install)
    root = install / "state"
    server = _server(install)
    with closing(sqlite3.connect(root / "control.db")) as db:
        if case == "missing_all":
            db.execute("DELETE FROM commands")
            db.execute("DELETE FROM sources")
            db.execute("DELETE FROM meta WHERE key LIKE 'first_started:%'")
            db.execute("UPDATE meta SET value='0' WHERE key='revision'")
            server = _export([], 0)
        elif case == "old_sequence":
            db.execute("UPDATE meta SET value='0' WHERE key='report_seq'")
        elif case == "missing_prepared":
            db.execute("DELETE FROM sources WHERE server_source_id IS NULL")
        db.commit()
    before = handoff._inventory(install.parent)
    with pytest.raises(handoff.UnsafeTransition):
        if case == "old_preflight":
            _run(install, "save", rollback=True, server=server, proof=proof)
        else:
            _run(install, "preflight", rollback=True, server=server)
    assert handoff._inventory(install.parent) == before


@pytest.mark.parametrize("install", [0], indirect=True)
@pytest.mark.parametrize("reason", ["failed", "partial", "wrong_agent", "unregistered", "pending"])
def test_empty_list_also_requires_a_complete_registered_read(install, reason):
    data = _server(install)
    if reason == "failed":
        data.clear()
    elif reason == "partial":
        data["pages"].clear()
    elif reason == "wrong_agent":
        data["pages"][0]["agent_id"] = str(uuid4())
    elif reason == "unregistered":
        data["before"]["registered"] = data["after"]["registered"] = False
    else:
        data["pages"][0]["command"] = {"kind": "stop_all_sources", "state": "waiting"}
    before = handoff._inventory(install.parent)
    with pytest.raises(handoff.UnsafeTransition):
        _run(install, "preflight", server=data)
    assert handoff._inventory(install.parent) == before


def _read(exe, install, port, expected):
    from managed_agent.forward import ForwardReceiver
    from managed_agent.identity import ensure_local_identity
    from scripts.windows_ingest_variants import render_baseline

    state = install / "state"
    with closing(State(state / "control.db")) as db:
        spec = db.source(str(FILE))[0]
    directory = state / "fluent" / FILE.hex
    identity = state / "receiver"
    ca = state / "fluent" / "receiver-ca.pem"
    shared = ensure_local_identity(identity, ca)
    received = []

    def confirm(_source, records):
        received.extend((item["origin_offset"], item["log"]) for item in records)
        return len(records)

    receiver = ForwardReceiver(host="127.0.0.1", port=port, cert=identity / "receiver.pem",
                               key=identity / "receiver.key", shared_key=shared.encode(),
                               source_for_tag=lambda tag: spec.source_id if tag == spec.tag else None,
                               deliver=confirm)
    config = directory / "fluent-bit.conf"
    if (install / "version").read_text() == handoff.OLD:
        content = render_baseline(spec, state_dir=directory, ca_file=ca, shared_key=shared,
                                  receiver_port=port)
    else:
        content = render(spec, state_dir=directory, ca_file=ca, shared_key=shared,
                         receiver_port=port, windows=True)
    config.write_text(content, encoding="utf-8")
    temporary = state / "tmp"
    temporary.mkdir(exist_ok=True)
    worker = threading.Thread(target=receiver.serve, daemon=True)
    worker.start()
    try:
        assert receiver.ready.wait(5) and receiver.startup_error is None
        with subprocess.Popen([str(exe), "-c", str(config)], cwd=directory,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                              env={**os.environ, "TEMP": str(temporary), "TMP": str(temporary),
                                   "TMPDIR": str(temporary)},
                              creationflags=subprocess.CREATE_NO_WINDOW) as child:
            try:
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    assert child.poll() is None
                    if len(received) >= len(expected) and not any(
                            p.is_file() for p in (directory / "storage").rglob("*")):
                        break
                    time.sleep(0.1)
                else:
                    pytest.fail("Timed out waiting for real Tail and drained queue")
            finally:
                child.terminate()
                child.wait(10)
    finally:
        receiver.stop()
        worker.join(timeout=5)
    assert received == expected


@pytest.mark.skipif(os.name != "nt" or not os.environ.get("DIPLOMA_WINDOWS_FLUENT_BIT"),
                    reason="Set DIPLOMA_WINDOWS_FLUENT_BIT to the isolated pinned 5.2.1 EXE")
@pytest.mark.parametrize("recover", [False, True])
def test_packaged_tail_cursor_across_handoff(install, free_tcp_port_factory, recover):
    from managed_agent.packaging.build_msi import FLUENT_DLL_SHA256, FLUENT_EXE_SHA256

    exe = Path(os.environ["DIPLOMA_WINDOWS_FLUENT_BIT"]).resolve(strict=True)
    runs = Path(__file__).resolve().parents[1] / ".test_runs" / "runs"
    assert exe.is_relative_to(runs)
    assert handoff._sha(exe) == FLUENT_EXE_SHA256
    assert handoff._sha(exe.with_suffix(".dll")) == FLUENT_DLL_SHA256
    directory = install / "state" / "fluent" / FILE.hex
    for suffix in ("", "-wal", "-shm"):
        (directory / ("cursor.db" + suffix)).unlink()
    path = install.parent / "BGL-full.jsonl"
    path.write_bytes(b"same\nsame\npartial")
    _read(exe, install, free_tcp_port_factory(), [(0, "same"), (5, "same")])
    # Inspect an isolated copy. Opening the original could checkpoint the
    # SQLite WAL before the handoff and hide a broken companion-file backup.
    for item in directory.glob("cursor.db*"):
        shutil.copyfile(item, install.parent / item.name)
    with closing(sqlite3.connect(install.parent / "cursor.db")) as cursor:
        assert cursor.execute("SELECT offset FROM in_tail_files").fetchall() == [(10,)]
    with path.open("ab") as stream:
        stream.write(b"-done\nlast\n")
    if recover:
        digest = _run(install, "save")
        vault = install.with_name("Agent.from-0.1.10")
        (vault / "original").rename(install.parent / "unavailable")
        (install / "version").write_text(handoff.NEW)
        _blank(install)
        _run(install, "restore", recover_sha256=digest)
        _run(install, "verify")
    else:
        _upgrade(install)
    _read(exe, install, free_tcp_port_factory(), [(10, "partial-done"), (23, "last")])
