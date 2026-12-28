"""Run in the owned Compose archive-worker only. Measure regular service pages."""

import json
import os
import shutil
import time
from collections import defaultdict
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from uuid import UUID

import zstandard
from app.adapters.event_archive_files import ArchiveFileStore
from app.adapters.wal_bootstrap import read_setting
from app.config import settings
from app.core.errors import DomainError
from app.db import Database
from app.repositories.sqlalchemy.event_archive import SqlAlchemyEventArchiveRepository
from app.services.implementations.event_archive import (
    RELEASE_PAGE_LIMIT,
    EventArchiveServiceImpl,
)
from sqlalchemy import text
from sqlalchemy.engine import make_url

SOURCE = UUID("4cf392ca-37b7-487f-b152-90dfe10ebdd9")


def timer(original, name, timings):
    def call(*args, **kwargs):
        start = time.perf_counter()
        try:
            result = original(*args, **kwargs)
            if name == "known_paths":
                timings["queries"] += 1
                timings["paths"] += len(result)
            elif name == "cleanup_orphans":
                timings["walks"] += 1
            return result
        finally:
            timings[name] += time.perf_counter() - start

    return call


def timed(instance, name, timings):
    setattr(instance, name, timer(getattr(instance, name), name, timings))


def observe_files(files, timings):
    # This single-threaded, disposable probe forwards the actual calls. Count
    # entries in the original iterator without adding a second directory scan.
    class ObservedPath(type(Path())):
        def iterdir(self):
            entries = 0
            for entry in super().iterdir():
                entries += 1
                yield entry
            if self.parent.parent == files.root:
                timings["files"] += entries

        @contextmanager
        def open(self, mode="r", *args, **kwargs):
            with super().open(mode, *args, **kwargs) as stream:
                if mode == "xb":
                    yield SimpleNamespace(
                        write=timer(stream.write, "write", timings),
                        flush=timer(stream.flush, "write", timings),
                        fileno=stream.fileno,
                        tell=stream.tell,
                    )
                else:
                    yield stream

    files.root = ObservedPath(files.root)
    create = zstandard.ZstdCompressor
    prepare = files.prepare

    def compressor(*args, **kwargs):
        actual = create(*args, **kwargs)
        return SimpleNamespace(compress=timer(actual.compress, "compress", timings))

    def observed(*args, **kwargs):
        with patch.object(zstandard, "ZstdCompressor", compressor):
            return prepare(*args, **kwargs)

    files.prepare = observed
    started = {}

    def boundary(label):
        step, operation = label.split("_", 1)
        if step == "before":
            started[operation] = time.perf_counter()
        else:
            timings[operation] += time.perf_counter() - started.pop(operation)

    files.fault = boundary


def measure(db, operation, limit, *, interleaved=False, report=True, sums=None):
    total = 0
    if sums is None:
        sums = defaultdict(float)
    start = time.monotonic()
    updated = start
    page = 0
    series = []
    while total < limit:
        if shutil.disk_usage(settings.archive_root).free <= 8 * 1024**3:
            raise RuntimeError("archive volume reserve")
        timings = defaultdict(float)
        with db.session_factory() as session:
            repo = SqlAlchemyEventArchiveRepository(session)
            files = ArchiveFileStore(settings.archive_root)
            if operation == "copy":
                observe_files(files, timings)
            for name in (
                "known_paths",
                "uncopied_page",
                "publish",
                "release_candidates",
                "delete_hot_confirmed",
            ):
                timed(repo, name, timings)
            for name in ("cleanup_orphans", "prepare", "verify_part", "read_frame"):
                timed(files, name, timings)
            archive = EventArchiveServiceImpl(repo, files, allow_release=True)
            stamp = datetime.now(UTC)
            before = time.monotonic()
            try:
                if operation == "copy":
                    n = archive.archive_next_page(SOURCE)
                else:
                    n = archive.release_hot(SOURCE, min(RELEASE_PAGE_LIMIT, limit - total))
            except DomainError as exc:
                if exc.code not in ("archive_busy", "archive_release_blocked"):
                    raise
                n = 0
            session.rollback()
        sums[operation] += time.monotonic() - before
        for key, value in timings.items():
            sums[key] += value
        if n == 0:
            if time.monotonic() - updated > 300:
                raise RuntimeError("archive progress stopped")
            time.sleep(0.25)
            continue
        total += n
        updated = time.monotonic()
        page += 1
        if report and operation == "copy" and n == 256:
            series.append((page, updated - before, timings))
            if len(series) == 30:
                summary = defaultdict(float)
                for _, duration, costs in series:
                    summary["page"] += duration
                    for key, value in costs.items():
                        summary[key] += value
                print(
                    "pipeline archive_series",
                    json.dumps(
                        {
                            "pages": [series[0][0], page],
                            "rows": 30 * 256,
                            "catalog_before": [
                                costs["paths"] / costs["queries"] if costs["queries"] else None
                                for _, _, costs in (series[0], series[-1])
                            ],
                            "totals": summary,
                        }
                    ),
                    flush=True,
                )
                series.clear()
        if report and (page <= 30 or page % 100 == 0 or total >= limit):
            print(
                "pipeline archive_page",
                json.dumps(
                    [
                        operation,
                        page,
                        n,
                        total,
                        stamp.isoformat(),
                        datetime.now(UTC).isoformat(),
                        updated - before,
                        updated - start,
                        timings,
                    ]
                ),
                flush=True,
            )
        if interleaved:
            release = measure(db, "release", n, report=False, sums=sums)
            if release != n:
                raise RuntimeError("archive page release")
            updated = time.monotonic()
    if report:
        print(
            "pipeline archive_totals",
            json.dumps([operation, total, page, time.monotonic() - start, sums]),
            flush=True,
        )
    return total


def main():
    import sys

    url = make_url(read_setting("DATABASE_URL"))
    root = settings.archive_root
    if (
        url.host != "postgres"
        or url.database != "diploma_test"
        or not settings.archive_copy_enabled
        or str(root) != "/var/lib/diploma/archive"
        or root.is_symlink()
        or not root.is_dir()
    ):
        raise RuntimeError("isolated archive configuration")
    if os.geteuid() == 0:
        os.chown(root, 10001, 10001)
        os.setgroups([])
        os.setgid(10001)
        os.setuid(10001)
    db = Database(url.render_as_string(hide_password=False))
    try:
        with db.engine.connect() as conn:
            if not conn.scalar(
                text("""SELECT NOT is_enabled AND NOT is_archived
                AND current_database()='diploma_test' FROM app.sources WHERE id=:s"""),
                {"s": SOURCE},
            ):
                raise RuntimeError("history identity")
        if sys.argv[2] == "interleaved":
            measure(db, "copy", int(sys.argv[1]), interleaved=True)
        else:
            count = measure(db, "copy", int(sys.argv[1]))
            measure(db, "release", count if sys.argv[2] == "all" else int(sys.argv[2]))
    finally:
        db.dispose()


if __name__ == "__main__":
    main()
