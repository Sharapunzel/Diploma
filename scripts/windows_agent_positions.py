"""Verify a stopped Windows input's working position without opening its original DB."""

from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
from collections import Counter
from contextlib import closing
from pathlib import Path, PureWindowsPath
from tempfile import TemporaryDirectory
from uuid import UUID
from xml.etree import ElementTree

from managed_agent.fluent_config import SourceSpec


def _config(path: Path, expected: Path, spec: SourceSpec, *, drain: bool) -> None:
    # A paused 0.1.10 input keeps its old configuration through the upgrade.
    # Only the input, position and queue bindings are relevant here.
    required: dict[tuple[str, str], str | PureWindowsPath] = {
        ("service", "storage.path"): PureWindowsPath(expected, "storage"),
        ("input", "db"): PureWindowsPath(expected, "drain.db" if drain else "cursor.db"),
        ("input", "tag"): spec.tag,
    }
    if not drain and spec.kind == "winevtlog":
        required.update({
            ("input", "name"): "winevtlog",
            ("input", "channels"): spec.selector,
            ("input", "read_existing_events"): str(spec.read_from_head),
            ("input", "interval_sec"): str(spec.interval_sec),
        })
    elif not drain:
        selector = Path(spec.selector)
        required.update({
            ("input", "name"): "tail",
            ("input", "path"): str(selector) if spec.kind == "glob" else selector.as_posix(),
            ("input", "read_from_head"): "On" if spec.read_from_head else "Off",
            ("input", "refresh_interval"): str(spec.refresh_interval),
            ("input", "rotate_wait"): str(spec.rotate_wait),
        })

    section = ""
    sections = set()
    seen = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("[") and line.endswith("]"):
            section = line[1:-1].lower()
            if section in sections:
                raise ValueError
            sections.add(section)
            continue
        if not section or line.startswith("@"):
            raise ValueError
        key, value = line.split(maxsplit=1)
        field = section, key.lower()
        if field not in required:
            continue
        wanted = required[field]
        actual = PureWindowsPath(value) if isinstance(wanted, PureWindowsPath) else value
        if field in seen or actual != wanted:
            raise ValueError
        seen.add(field)
    if seen != required.keys():
        raise ValueError


def _bookmark(db: sqlite3.Connection, spec: SourceSpec) -> tuple[str, int]:
    # A single-channel input must have exactly one current bookmark.
    (channel, xml), = db.execute("SELECT name,bookmark_xml FROM in_winevtlog_channels")
    if channel != spec.selector or not isinstance(xml, str) or "<!" in xml:
        raise ValueError
    root = ElementTree.fromstring(xml)
    if root.tag != "BookmarkList" or len(root) != 1:
        raise ValueError
    bookmark = root[0]
    record = bookmark.get("RecordId", "")
    if (bookmark.tag != "Bookmark" or len(bookmark)
            or bookmark.get("Channel", "").casefold() != channel.casefold()
            or bookmark.get("IsCurrent", "").lower() != "true"
            or not record.isascii() or not record.isdecimal() or not 0 < int(record) < 2**64):
        raise ValueError
    return channel, int(record)


def _positions(db: sqlite3.Connection, spec: SourceSpec, reported: list | None) -> str:
    db.execute("PRAGMA trusted_schema=OFF")
    db.execute("PRAGMA temp_store=MEMORY")
    table = "in_winevtlog_channels" if spec.kind == "winevtlog" else "in_tail_files"
    if (db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]
            or db.execute("SELECT type FROM sqlite_schema WHERE name=?", (table,)).fetchall()
            != [("table",)]):
        raise ValueError
    if spec.kind == "winevtlog":
        return hashlib.sha256(json.dumps(_bookmark(db, spec)).encode()).hexdigest()

    # The telemetry preview has a file limit. The handoff must cover the
    # complete working table, including inode changes and rotation markers.
    selector = PureWindowsPath(spec.selector)
    remaining = Counter(tuple(row) for row in reported or [])
    digest = hashlib.sha256()
    found = False
    for row in db.execute(
        "SELECT name,inode,offset,rotated,offset_marker,offset_marker_size FROM in_tail_files "
        "ORDER BY name COLLATE BINARY,inode,offset,rotated,offset_marker,offset_marker_size"
    ):
        name, inode, offset, rotated, _, size = row
        if (not isinstance(name, str) or "\0" in name
                or any(type(value) is not int for value in row[1:])
                or inode == 0 or offset < 0 or rotated not in (0, 1) or size < 0):
            raise ValueError
        path = PureWindowsPath(name)
        matches = path == selector if spec.kind == "file" else path.match(str(selector))
        if not matches:
            raise ValueError
        if reported is not None:
            remaining[name, inode, offset] -= 1
        digest.update(json.dumps(row).encode() + b"\n")
        found = True
    if not found or any(remaining.values()):
        raise ValueError
    return digest.hexdigest()


def checked_position(directory: Path, expected_directory: Path, spec: SourceSpec,
                     scratch: Path, reported: list | None = None) -> str:
    """Return a semantic position digest inside the caller's verified ACL boundary."""
    try:
        spec.validate(windows=True)
        if directory.name != UUID(spec.source_id).hex or directory.name != expected_directory.name:
            raise ValueError
        _config(directory / "fluent-bit.conf", expected_directory, spec, drain=False)
        drain = directory / "drain.conf"
        if drain.exists():
            _config(drain, expected_directory, spec, drain=True)

        # Windows can terminate the child without checkpointing. Let SQLite
        # rebuild its shared-memory index on an isolated copy of the DB + WAL.
        # Neither the original nor the saved snapshot may be checkpointed.
        with TemporaryDirectory(dir=scratch) as temporary:
            copied = Path(temporary) / "cursor.db"
            shutil.copyfile(directory / copied.name, copied)
            for suffix in ("-wal", "-journal"):
                companion = directory / (copied.name + suffix)
                if companion.exists():
                    shutil.copyfile(companion, copied.parent / companion.name)
            with closing(sqlite3.connect(copied.as_uri() + "?mode=ro", uri=True)) as db:
                return _positions(db, spec, reported)
    except (OSError, sqlite3.Error, ElementTree.ParseError, TypeError, ValueError, LookupError):
        raise ValueError("Invalid input configuration or cursor") from None
