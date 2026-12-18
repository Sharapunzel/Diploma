"""Checked state handoff for the approved Windows 0.1.10 installation.

Run as a module from a trusted copy. This does not start/stop a service, run
Windows Installer, contact a server or register an agent. See the runbook in
docs/windows-agent-0.1.10-transition.md before using it.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import stat
import sys
import tempfile
from contextlib import closing
from pathlib import Path
from uuid import UUID

from managed_agent.fluent_config import SourceSpec
from scripts.windows_agent_positions import checked_position
from scripts.windows_agent_preflight import checked_server, normalize_settings

OLD = "0.1.10"
NEW = "0.1.11"
SERVICE = "DiplomaManagedAgent"
PACKAGES = {
    OLD: "e6408a8b4844e84798df7ea7a5b0ce48eff1357a19456d3a032a6a759fb58528",
    NEW: "b8f64ae5a18e60f5f8da0097e91c3c0d2ba982a5912a8b058918be4c81a1da40",
}


class UnsafeTransition(RuntimeError):
    """Only fixed messages may be displayed to the operator."""


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise UnsafeTransition(message)


def _check_machine(install: Path, version: str, *, live: bool = False) -> None:
    from contextlib import ExitStack

    import win32service as scm

    from managed_agent.windows_security import ensure_secure_install_path

    _require(install.is_absolute(), "Use the absolute installation path")
    ensure_secure_install_path(install)
    with ExitStack() as stack:
        manager = scm.OpenSCManager(None, None, scm.SC_MANAGER_CONNECT)
        stack.callback(scm.CloseServiceHandle, manager)
        rights = scm.SERVICE_QUERY_CONFIG | scm.SERVICE_QUERY_STATUS
        if live:
            rights |= scm.SERVICE_CHANGE_CONFIG | scm.SERVICE_STOP | scm.SERVICE_START
        service = scm.OpenService(manager, SERVICE, rights)
        stack.callback(scm.CloseServiceHandle, service)
        config = scm.QueryServiceConfig(service)
        status = scm.QueryServiceStatus(service)[1]
        if live:
            _require(config[1] == scm.SERVICE_AUTO_START and status == scm.SERVICE_RUNNING,
                     "Check the running service before maintenance")
        else:
            _require(config[1] == scm.SERVICE_DISABLED and status == scm.SERVICE_STOPPED,
                     "Disable and stop the service before touching state")
        command = f'"{install / "managed-agent.exe"}" service'
        _require(config[0] == scm.SERVICE_WIN32_OWN_PROCESS
                 and config[7] == "LocalSystem" and config[3].casefold() == command.casefold(),
                 "Service account or executable does not match this installation")
    manifest = json.loads((install / "BUILD-MANIFEST.json").read_bytes())
    _require(manifest["agent_version"] == version
             and manifest["fluent_bit_version"] == "5.2.1"
             and manifest["target"] == "Windows 11 x64", "Unexpected package")
    for binary, field in (("managed-agent.exe", "agent_binary_sha256"),
                          ("fluent-bit/bin/fluent-bit.exe", "fluent_bit_binary_sha256"),
                          ("fluent-bit/bin/fluent-bit.dll", "fluent_bit_library_sha256")):
        _require(_sha(install / binary) == manifest[field], "Package binary mismatch")


def _private(path: Path) -> None:
    import ntsecuritycon
    import win32security as security

    from managed_agent.windows_security import ADMINISTRATORS, SYSTEM

    descriptor = security.GetNamedSecurityInfo(
        str(path), security.SE_FILE_OBJECT,
        security.OWNER_SECURITY_INFORMATION | security.DACL_SECURITY_INFORMATION)
    trusted = {SYSTEM, ADMINISTRATORS}
    owner = security.ConvertSidToStringSid(descriptor.GetSecurityDescriptorOwner())
    acl = descriptor.GetSecurityDescriptorDacl()
    _require(owner in trusted and acl is not None, "Unsafe state owner or missing DACL")
    full_access = set()
    for index in range(acl.GetAceCount()):
        (kind, flags), mask, sid = acl.GetAce(index)
        principal = security.ConvertSidToStringSid(sid)
        _require(kind == security.ACCESS_ALLOWED_ACE_TYPE and principal in trusted,
                 "Unexpected state access rule")
        if (not flags & security.INHERIT_ONLY_ACE
                and mask & ntsecuritycon.FILE_ALL_ACCESS == ntsecuritycon.FILE_ALL_ACCESS):
            full_access.add(principal)
    _require(full_access == trusted, "Missing state access for SYSTEM or Administrators")


def _new_vault(vault: Path) -> None:
    from managed_agent.windows_security import (
        ensure_secure_install_path,
        secure_state_root,
    )

    vault.mkdir()  # Never reuse, merge into or change the ACL of an existing directory.
    ensure_secure_install_path(vault)
    secure_state_root(vault)
    _private(vault)


def _sha(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _check_vault(path: Path) -> None:
    info = path.lstat()
    _require(stat.S_ISDIR(info.st_mode) and not getattr(
        info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT,
        "Unsafe recovery directory")
    _private(path)


def _inventory(root: Path) -> dict[str, str]:
    """Include empty directories, SQLite companions and every queue file."""
    inventory = {}
    pending = [root]
    while pending:
        path = pending.pop()
        info = path.lstat()
        directory = stat.S_ISDIR(info.st_mode)
        # As in windows_security.secure_source_directory, AF_UNIX is a
        # non-redirecting socket tag. Fluent Bit may leave dead endpoints in
        # the service TEMP after stop. Keep them on the original NTFS tree,
        # never open or recreate them as ordinary files in the backup.
        if (getattr(info, "st_reparse_tag", 0) == 0x80000023
                and path.parent == root / "tmp" and path.suffix == ".tmp"
                and stat.S_ISREG(info.st_mode) and info.st_size == 0 and info.st_nlink == 1):
            _private(path)
            continue
        _require(not getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
                 and (directory or stat.S_ISREG(info.st_mode) and info.st_nlink == 1),
                 "Link or unsupported entry in state")
        _private(path)
        inventory[path.relative_to(root).as_posix()] = "" if directory else _sha(path)
        if directory:
            pending.extend(path.iterdir())
    return inventory


def _control(root: Path, *, live: bool = False) -> sqlite3.Connection:
    # Live WAL readers must see the latest committed commands. Once stopped,
    # never hide a pending transaction behind immutable=1.
    if not live:
        for suffix in ("-wal", "-journal"):
            companion = root / ("control.db" + suffix)
            _require(not companion.exists() or companion.stat().st_size == 0,
                     "Control DB not cleanly closed")
    options = "?mode=ro" if live else "?immutable=1&mode=ro"
    connection = sqlite3.connect((root / "control.db").as_uri() + options, uri=True)
    connection.execute("PRAGMA trusted_schema=OFF")
    connection.execute("PRAGMA query_only=ON")
    connection.execute("BEGIN")
    return connection


def _history(db: sqlite3.Connection, agent: UUID, revision: int) -> dict:
    """Reconcile the per-input settings revision with the global prepare command."""
    history = {}
    seen = set()
    for seq, payload, status, result in db.execute(
            "SELECT revision,payload,status,outcome FROM commands ORDER BY revision"):
        _require(status in ("applied", "failed"), "Unfinished command")
        command = json.loads(payload)
        _require(0 < seq <= revision and seq not in seen and command["revision"] == seq
                 and command["agent_id"] == str(agent), "Unexpected command history")
        seen.add(seq)
        action = command["type"]
        if action == "stop_all_sources" and status == "applied":
            stopped = set()
            for item in json.loads(result)["sources"]:
                key = item["source_id"]
                _require(key in history and key not in stopped, "Ambiguous group pause")
                stopped.add(key)
                if history[key].get("started"):
                    history[key]["pause"] = item
            continue
        if action not in {"prepare_source", "activate_source", "resume_source",
                          "stop_source", "remove_source"}:
            continue
        key = command["source_id"]
        _require(str(UUID(key)) == key and command.get("input_id", key) == key,
                 "Command identifies a different input")
        record = history.setdefault(key, {"edits": 0})
        if action == "prepare_source":
            record["edits"] += 1
            if status == "applied":
                record.update(prepare=seq, settings=normalize_settings(command["settings"]),
                              applied=record["edits"])
        elif action == "activate_source":
            record["source"] = command["server_source_id"]
            if status == "applied":
                record.update(started=True, pause=None)
        elif status == "applied":
            if action == "resume_source":
                record.update(started=True, pause=None)
            elif action == "stop_source":
                record["pause"] = json.loads(result)
            elif action == "remove_source":
                record["removed"] = True
    _require(len(seen) == revision, "Incomplete control command history")
    return history


def _registration(root: Path, destination: Path, agent: UUID, server: dict,
                  scratch: Path, live: bool):
    # Even mode=ro may create WAL/SHM sidecars. Inspect a stable private
    # copy before stop, without checkpointing or changing the live tree.
    if live:
        files = [root / name for name in ("control.db", "control.db-wal", "control.db-journal")]

        def hashes():
            return {p.name: _sha(p) for p in files if p.exists()}

        before = hashes()
        for name in before:
            shutil.copyfile(root / name, scratch / name)
        _require(before == hashes() == {name: _sha(scratch / name) for name in before},
                 "Control state changed during preflight")
    with closing(_control(scratch if live else root, live=live)) as db:
        _require(db.execute("PRAGMA quick_check").fetchall() == [("ok",)], "Invalid control DB")
        meta = dict(db.execute("SELECT key,value FROM meta WHERE key IN "
                               "('agent_id','registration_status','server','ca_path',"
                               "'revision','report_seq') OR key GLOB 'first_started:*'"))
        _require(meta.get("agent_id") == str(agent)
                 and meta.get("registration_status") == "complete"
                 and meta.get("server", "").startswith("https://")
                 and "ca_path" in meta and meta.get("revision") == str(server["revision"]),
                 "Wrong agent, incomplete registration or different command revision")
        _require(not db.execute("SELECT 1 FROM meta WHERE key GLOB 'endpoint_pending_*'")
                 .fetchone(), "Unfinished endpoint change")
        history = _history(db, agent, server["revision"])
        rows = db.execute("SELECT source_id,server_source_id,kind,selector,status,"
                          "revision,settings_json,topic FROM sources").fetchall()
    for name in ("control.secret", "ingest.secret", "receiver/shared.key"):
        _require((root / name).is_file() and (root / name).stat().st_size > 0,
                 "Missing registration or Forward material")
    if meta["ca_path"]:
        ca = Path(meta["ca_path"])
        _require(ca.parent == destination and (root / ca.name).is_file(),
                 "Expected the original protected CA path")
    return meta, history, rows


def _local_inputs(root: Path, destination: Path, agent: UUID, server: dict, scratch: Path,
                  *, live: bool = False) -> dict:
    meta, history, rows = _registration(root, destination, agent, server, scratch, live)
    expected = server["inputs"]
    local = {}
    bound = set()
    for key, source, kind, selector, status, seq, raw, topic in rows:
        _require(str(UUID(key)) == key and key not in local, "Duplicate or invalid input")
        opts = json.loads(raw)
        _require(set(opts) == {"read_from_head", "refresh_interval", "rotate_wait", "interval_sec"}
                 and topic == "", "Invalid local settings")
        settings = normalize_settings({"kind": kind, "selector": selector, **opts})
        item = expected.get(key)
        command = history.get(key, {})
        started = meta.get("first_started:" + key)
        _require(seq == command.get("prepare") and command.get("settings") == settings,
                 "Input settings or prepare revision mismatch")
        if item and item["state"] not in {"cancelled", "removed"}:
            _require(item["source"] == source and item["settings"] == settings
                     and item["revision"] == command["applied"], "Input binding or settings differ")
        directory = root / "fluent" / UUID(key).hex
        position = None
        if source is not None:
            _require(item is not None and item["state"] not in {"cancelled", "removed"}
                     and source == command.get("source") and source not in bound,
                     "Unexpected source binding")
            bound.add(source)
        if item and item["started"]:
            pause = command.get("pause")
            _require(source is not None and command.get("started") and started == "1"
                     and status == "paused" and item["state"] == "paused"
                     and pause and pause["status"] == "applied"
                     and type(pause["queue_bytes"]) is int and pause["queue_bytes"] == 0,
                     "Input has no confirmed drained pause")
            _require((directory / "storage").is_dir(), "Missing input storage")
            spec = SourceSpec(key, **settings)
            position = checked_position(directory, destination / "fluent" / directory.name,
                                        spec, scratch, item.get("files"))
        else:
            _require(started is None and not command.get("started")
                     and ((status == "prepared" and source is None and not command.get("source"))
                          or (source is not None and status in {"prepared", "faulted"}))
                     and not any(directory.glob("cursor.db*")),
                     "Unconfirmed unstarted input or missing position")
        local[key] = {"source": source, "settings": settings, "status": status, "revision": seq,
                      "directory": directory.name if directory.is_dir() else None,
                      "position": position, "storage": (directory / "storage").is_dir()}
    for key, item in expected.items():
        if item["state"] not in {"cancelled", "removed"}:
            _require(key in local, "Server input is missing locally")
    for key, record in history.items():
        if record.get("removed"):
            _require(key not in local or local[key]["source"] is None,
                     "Removed input still bound")
        elif record.get("prepare") or record.get("started"):
            _require(key in local, "Previously configured input has disappeared")
    started_ids = {name.removeprefix("first_started:") for name in meta
                   if name.startswith("first_started:")}
    _require(all(key in local or history.get(key, {}).get("removed") for key in started_ids),
             "Previously started input has disappeared")
    report_seq = int(meta.get("report_seq", "0"))
    _require(report_seq >= 0, "Invalid report sequence")
    return {"inputs": local, "server": server, "report_seq": report_seq,
            "registration": hashlib.sha256(meta["server"].encode()).hexdigest()}


def _clean(root: Path) -> None:
    with closing(_control(root)) as db:
        for table in ("meta", "sources", "commands", "reports"):
            _require(not db.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchone(),
                     "Fresh installation already has control state")
    _require(not any((root / name).exists() for name in (
        "control.secret", "ingest.secret", "enrollment.nonce"))
        and not any(path.is_dir() for path in (root / "fluent").iterdir()),
        "Fresh installation already has credentials or inputs")


def _copy_verified(root: Path, snapshot: Path, original: dict[str, str]) -> None:
    snapshot.mkdir()
    _private(snapshot)
    for relative, digest in sorted(original.items()):
        if relative == ".":
            continue
        target = snapshot / relative
        if digest:
            with (root / relative).open("rb") as source, target.open("xb") as backup:
                shutil.copyfileobj(source, backup)
                backup.flush()
                os.fsync(backup.fileno())
        else:
            target.mkdir()
    _require(original == _inventory(snapshot) == _inventory(root),
             "Backup mismatch or original changed")


def _encode(data: object) -> bytes:
    return json.dumps(data, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()


def _fingerprint(vault: Path, agent: UUID, inventory: dict, plan: dict | None = None) -> str:
    data = _encode([str(vault), str(agent), inventory, plan])
    return hashlib.sha256(data).hexdigest()


def _write_private(path: Path, data: bytes) -> None:
    with path.open("xb") as stream:
        _private(path)
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def _check_packages(install: Path, packages: Path, required: int) -> None:
    import ctypes

    import win32api

    _require(ctypes.windll.shell32.IsUserAnAdmin()
             and win32api.GetVolumeInformation(install.anchor)[4] == "NTFS",
             "Elevated administrator and NTFS required")
    _require(packages.is_absolute() and packages.resolve(strict=True) == packages
             and not packages.is_relative_to(install), "Unsafe installer directory")
    for version, digest in PACKAGES.items():
        package = packages / f"diploma-managed-agent_{version}_windows11_x64.msi"
        _require(package.resolve(strict=True) == package and _sha(package) == digest,
                 "Missing or unexpected upgrade or recovery MSI")
    _require(shutil.disk_usage(install).free >= 2 * required,
             "Insufficient room for backup and rollback")


def _protect_scratch(path: Path) -> None:
    from managed_agent.windows_security import secure_state_root

    secure_state_root(path)
    _private(path)


def _plan(root: Path, destination: Path, agent: UUID, server: dict, scratch: Path,
          inventory: dict, *, live: bool = False) -> dict:
    # Check every storage tree, including remnants without an active binding.
    empty = hashlib.sha256(b"").hexdigest()
    for path, digest in inventory.items():
        parts = path.split("/")
        if len(parts) >= 3 and parts[0] == "fluent" and parts[2] == "storage":
            _require(digest in {"", empty}, "Delivery queue is not drained")
    try:
        return _local_inputs(root, destination, agent, server, scratch, live=live)
    except (ValueError, KeyError, TypeError, AttributeError, sqlite3.Error):
        raise UnsafeTransition("Invalid local input, command or position") from None


def _saved(vault: Path, root: Path, agent: UUID, *, allow_sealed: bool = False) -> tuple[dict, str]:
    """The protected input list and the complete byte inventory are one snapshot."""
    _check_vault(vault)
    snapshot = vault / "snapshot"
    inputs = vault / "inputs.json"
    _inventory(inputs)
    saved = _inventory(snapshot)
    plan = json.loads(inputs.read_bytes())
    digest = _fingerprint(vault, agent, saved, plan)
    markers = [vault / name for name in ("sealed", "pending", "published")
               if os.path.lexists(vault / name)]
    _require(len(markers) == 1 and (allow_sealed or markers[0].name != "sealed")
             and _inventory(markers[0]) == {
        ".": hashlib.sha256(digest.encode()).hexdigest()}, "Snapshot or input inventory differs")
    _require(plan == _plan(snapshot, root, agent, plan["server"], vault, saved),
             "Saved input inventory differs")
    return plan, digest


def _previous(root: Path, agent: UUID, plan: dict) -> None:
    previous = root.parent.with_name(f"{root.parent.name}.from-{OLD}")
    old, _ = _saved(previous, root, agent)
    _require(not os.path.lexists(previous / "original") and (previous / "published").exists(),
             "Incomplete previous transition")
    _require(old["registration"] == plan["registration"]
             and old["report_seq"] <= plan["report_seq"]
             and old["server"]["revision"] <= plan["server"]["revision"],
             "Registration, report sequence or revision changed unexpectedly")
    for key, entry in old["inputs"].items():
        current = plan["inputs"].get(key)
        _require(current is not None and current["source"] == entry["source"]
                 and current["revision"] >= entry["revision"]
                 and (not entry["position"] or
                      (current["position"] and current["settings"] == entry["settings"])),
                 "Lost or rebound input during rollback")


def _prepare(root: Path, vault: Path, agent: UUID, data: dict | None,
             packages: Path | None, *, live: bool, rollback: bool,
             preflight_sha256: str | None) -> str:
    _require(not os.path.lexists(vault), "Recovery directory already exists")
    if not rollback:
        _require(not os.path.lexists(root.parent.with_name(f"{root.parent.name}.from-{NEW}")),
                 "Rollback directory already exists")
    _require(packages is not None and data is not None, "Missing server or recovery evidence")
    try:
        server = checked_server(data, agent, live=live)
    except (ValueError, TypeError, KeyError, IndexError, AttributeError):
        raise UnsafeTransition("Incomplete or unsafe server inventory") from None
    original = _inventory(root)
    _check_packages(root.parent, packages, sum((root / p).stat().st_size
                                               for p, digest in original.items() if digest))
    # Exercise creation and protection next to the installation before any
    # service interruption. Only copies of cursor databases are opened.
    with tempfile.TemporaryDirectory(dir=vault.parent) as scratch:
        _protect_scratch(Path(scratch))
        plan = _plan(root, root, agent, server, Path(scratch), original, live=live)
    if rollback:
        _previous(root, agent, plan)
    # Idle heartbeats can advance until the service stops. The actual
    # sequence is sealed with the stopped snapshot, never overwritten.
    expected = _fingerprint(vault, agent, {k: v for k, v in plan.items() if k != "report_seq"})
    if live:
        return expected
    _require(preflight_sha256 == expected, "Input list or position changed since preflight")
    _new_vault(vault)
    _copy_verified(root, vault / "snapshot", original)
    _write_private(vault / "inputs.json", _encode(plan))
    digest = _fingerprint(vault, agent, original, plan)
    # If interrupted immediately after detachment, abort may use the
    # intact original. Only pending can authorize recovery from a copy.
    _write_private(vault / "sealed", digest.encode())
    _require(_inventory(root) == original == _inventory(vault / "snapshot")
             and (vault / "inputs.json").read_bytes() == _encode(plan),
             "State or input list changed during save")
    root.rename(vault / "original")
    _require(_inventory(vault / "original") == original, "Moved state differs from backup")
    (vault / "sealed").rename(vault / "pending")
    return digest


def _recover(root: Path, vault: Path, agent: UUID, recorded: str) -> None:
    snapshot = vault / "snapshot"
    original = vault / "original"
    marker = vault / "pending"
    _require(os.path.lexists(marker) and not os.path.lexists(vault / "published"),
             "Cannot prove that the registration was never published")
    saved = _inventory(snapshot)
    _, digest = _saved(vault, root, agent)
    _require(digest == recorded,
             "Snapshot or marker differs from the independently recorded fingerprint")
    if os.path.lexists(root):
        _inventory(root)
        _clean(root)
    # A missing file can be reconstructed. Changed bytes or new entries
    # might be newer positions, outstanding reports or undelivered data.
    remaining = _inventory(original) if os.path.lexists(original) else {}
    _require(remaining.items() < saved.items(),
             "Original is intact or contains changed or newer data")
    rebuilt = vault / "rebuilt"
    _copy_verified(snapshot, rebuilt, saved)
    if os.path.lexists(original):
        _require(_inventory(original) == remaining, "Original changed during recovery")
        original.rename(vault / "incomplete")
    rebuilt.rename(original)


def _publish(root: Path, vault: Path, agent: UUID, *, action: str) -> None:
    original = vault / "original"
    _require(_inventory(original) == _inventory(vault / "snapshot"),
             "Saved state differs from its backup")
    _saved(vault, root, agent, allow_sealed=action == "abort")
    if os.path.lexists(root):
        _inventory(root)
        _clean(root)
        # A failed restore can leave the target MSI's clean state in the
        # vault. Reinstalling the source MSI creates a second one on startup.
        destination = vault / {"restore": "unregistered", "quarantine": "abandoned",
                               "abort": "unregistered-abort"}[action]
        _require(not os.path.lexists(destination), "Unregistered state destination occupied")
        root.rename(destination)
    if action == "quarantine":
        return
    # Consume before exposing the registration, even before the first start.
    # Interrupted publication can still finish using the intact original.
    for name in ("sealed", "pending"):
        if os.path.lexists(vault / name):
            (vault / name).rename(vault / "published")
    original.rename(root)


def transition(action: str, install: Path, agent: UUID, *, rollback: bool,
               server: dict | None = None, packages: Path | None = None,
               preflight_sha256: str | None = None,
               recover_sha256: str | None = None) -> str | None:
    _require(recover_sha256 is None or action in {"restore", "abort"},
             "Explicit backup recovery is only available for restore or abort")
    source, target = (NEW, OLD) if rollback else (OLD, NEW)
    root = install / "state"
    vault = install.with_name(f"{install.name}.from-{source}")
    live = action == "preflight"
    _check_machine(install, source if action in {"preflight", "save", "abort"} else target,
                   live=live)
    if action in {"save", "preflight"}:
        return _prepare(root, vault, agent, server, packages, live=live, rollback=rollback,
                        preflight_sha256=preflight_sha256)
    _check_vault(vault)
    if recover_sha256 is not None:
        _recover(root, vault, agent, recover_sha256)
    if action == "quarantine":
        _publish(root, vault, agent, action=action)
        return
    if action in {"restore", "abort"} and os.path.lexists(vault / "original"):
        _publish(root, vault, agent, action=action)
    _require(os.path.lexists(root), "Missing state and original, refusing automatic recovery")
    _require(_inventory(root) == _inventory(vault / "snapshot"), "Restored state differs")
    _saved(vault, root, agent)
    _require((vault / "published").exists(), "Publication not confirmed")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("preflight", "save", "restore", "verify", "abort",
                                           "quarantine"))
    parser.add_argument("--install", type=Path, required=True)
    parser.add_argument("--agent", type=UUID, required=True)
    parser.add_argument("--rollback", action="store_true")
    parser.add_argument("--packages", type=Path, help="Protected directory containing both MSIs")
    parser.add_argument("--preflight-sha256", help="Inventory fingerprint issued before stop")
    parser.add_argument("--recover-sha256", help="Independent fingerprint recorded at save")
    args = parser.parse_args()
    if os.name != "nt":
        parser.error("This maintenance procedure is Windows-only")
    import pywintypes

    try:
        server = None
        if args.action in {"preflight", "save"}:
            server = json.loads(sys.stdin.buffer.read().decode("utf-8-sig"))
        digest = transition(args.action, args.install, args.agent, rollback=args.rollback,
                            server=server, packages=args.packages,
                            preflight_sha256=args.preflight_sha256,
                            recover_sha256=args.recover_sha256)
    except UnsafeTransition as exc:
        raise SystemExit(f"STOP: {exc}") from None
    except (OSError, sqlite3.Error, pywintypes.error, TypeError, ValueError,
            KeyError, RuntimeError) as exc:
        raise SystemExit(f"STOP: {type(exc).__name__}. Check the offline recovery procedure.") from None
    if digest:
        label = "Preflight" if args.action == "preflight" else "Snapshot"
        print(f"{label} SHA-256: {digest}")
    print(f"{args.action}: OK")


if __name__ == "__main__":
    main()
