"""Optional bounded archive copier; never acknowledges Kafka messages."""

import logging
import signal
from threading import Event

from .adapters.event_archive_files import ArchiveFileStore
from .adapters.wal_bootstrap import read_setting
from .config import settings
from .db import Database
from .repositories.sqlalchemy.event_archive import SqlAlchemyEventArchiveRepository
from .services.implementations.event_archive import EventArchiveServiceImpl

log = logging.getLogger(__name__)


def main() -> None:
    if not settings.archive_copy_enabled or settings.archive_root is None:
        raise RuntimeError("archive worker requires explicit ARCHIVE_COPY_ENABLED and ARCHIVE_ROOT")
    logging.basicConfig(level=settings.log_level)
    stop = Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop.set())
    database = Database(read_setting("DATABASE_URL"))
    cleanup_cursor = None
    copy_cursor = None
    try:
        with database.session_factory() as session:
            unknown = SqlAlchemyEventArchiveRepository(session).unattributable_count()
            if unknown:
                log.warning("archive_source_identity_unavailable count=%d", unknown)
        while not stop.is_set():
            try:
                with database.session_factory() as session:
                    archive = EventArchiveServiceImpl(
                        SqlAlchemyEventArchiveRepository(session), ArchiveFileStore(settings.archive_root)
                    )
                    archive.cleanup_cursor = cleanup_cursor
                    archive.copy_cursor = copy_cursor
                    count = archive.archive_next_page()
                    cleanup_cursor = archive.cleanup_cursor
                    copy_cursor = archive.copy_cursor
                    session.rollback()
                if count:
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
