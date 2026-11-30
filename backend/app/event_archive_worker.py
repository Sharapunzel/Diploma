"""Optional bounded archive copier; never acknowledges Kafka messages."""

import logging
import signal
from dataclasses import dataclass
from threading import Event
from uuid import UUID

from sqlalchemy.orm import Session

from .adapters.event_archive_files import ArchiveFileStore
from .adapters.wal_bootstrap import read_setting
from .config import settings
from .core.errors import DomainError
from .db import Database
from .repositories.sqlalchemy.event_archive import SqlAlchemyEventArchiveRepository
from .services.implementations.event_archive import EventArchiveServiceImpl
from .services.implementations.event_archive_deletion import EventArchiveDeletionServiceImpl

log = logging.getLogger(__name__)


@dataclass
class ArchiveCycleCursors:
    cleanup: UUID | None = None
    copy: UUID | None = None
    release: UUID | None = None
    index: UUID | None = None


def run_archive_cycle(session: Session, files: ArchiveFileStore,
                      cursors: ArchiveCycleCursors) -> tuple[int, int, int]:
    repository = SqlAlchemyEventArchiveRepository(session)
    deletion = EventArchiveDeletionServiceImpl(repository, files)
    try:
        deletion.finish_next()
    except DomainError as error:
        log.warning("archive_deletion_waiting reason=%s details=%s", error.code, error.details)
    archive = EventArchiveServiceImpl(repository, files, allow_release=True)
    archive.cleanup_cursor = cursors.cleanup
    archive.copy_cursor = cursors.copy
    archive.release_cursor = cursors.release
    archive.index_cursor = cursors.index
    try:
        indexed = archive.index_next_page()
    except DomainError as error:
        log.warning("archive_index_waiting source=%s reason=%s details=%s",
                    archive.index_cursor, error.code, error.details)
        indexed = 0
    finally:
        cursors.index = archive.index_cursor
    try:
        released = archive.release_next_page()
        count = archive.archive_next_page()
    finally:
        cursors.cleanup = archive.cleanup_cursor
        cursors.copy = archive.copy_cursor
        cursors.release = archive.release_cursor
    return indexed, released, count


def main() -> None:
    if not settings.archive_copy_enabled or settings.archive_root is None:
        raise RuntimeError("archive worker requires explicit ARCHIVE_COPY_ENABLED and ARCHIVE_ROOT")
    logging.basicConfig(level=settings.log_level)
    stop = Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop.set())
    database = Database(read_setting("DATABASE_URL"))
    cursors = ArchiveCycleCursors()
    try:
        with database.session_factory() as session:
            unknown = SqlAlchemyEventArchiveRepository(session).unattributable_count()
            if unknown:
                log.warning("archive_source_identity_unavailable count=%d", unknown)
        while not stop.is_set():
            try:
                with database.session_factory() as session:
                    files = ArchiveFileStore(settings.archive_root)
                    indexed, released, count = run_archive_cycle(session, files, cursors)
                    session.rollback()
                if count or released or indexed:
                    # Leave a short gap between exclusive source locks so API
                    # readers can acquire their shared archive lock under load.
                    stop.wait(0.25)
                    continue
            except Exception:
                log.exception("event archive copy failed")
            stop.wait(2.0)
    finally:
        database.dispose()


if __name__ == "__main__":
    main()
