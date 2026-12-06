"""Independent, failure-isolated materializer for managed-source telemetry."""

from __future__ import annotations

import logging
import time

from sqlalchemy import event

from .adapters.event_archive_files import ArchiveFileStore
from .config import settings
from .db import Database
from .repositories.sqlalchemy.telemetry import SqlAlchemyTelemetryRepository
from .services.implementations.ingest_telemetry import IngestTelemetryCollector

LOG = logging.getLogger("app.ingest_telemetry")


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    database = Database(settings.database_url)
    archive_files = ArchiveFileStore(settings.archive_root) if settings.archive_root else None
    executed_queries = 0

    @event.listens_for(database.engine, "before_cursor_execute")
    def count_query(_connection, _cursor, _statement, _parameters, _context, _executemany):
        nonlocal executed_queries
        executed_queries += 1

    cursor = None
    window_started = time.monotonic()
    window_queries = 0
    window_passes = 0
    max_queries = 0
    window_duration = 0.0
    while True:
        try:
            started = time.monotonic()
            before_queries = executed_queries
            with database.session_factory() as session:
                collector = IngestTelemetryCollector(SqlAlchemyTelemetryRepository(session),
                                                    archive_files)
                collector.cursor = cursor
                changed = collector.collect_one()
                cursor = collector.cursor
            if changed:
                queries = executed_queries - before_queries
                window_queries += queries
                window_passes += 1
                max_queries = max(max_queries, queries)
                window_duration += time.monotonic() - started
            if time.monotonic() - window_started >= 60:
                LOG.info("telemetry_pass_profile passes=%d queries=%d max_queries=%d "
                         "duration_ms_mean=%.1f", window_passes, window_queries,
                         max_queries, 1000 * window_duration / max(1, window_passes))
                window_started = time.monotonic()
                window_queries = window_passes = max_queries = 0
                window_duration = 0.0
            time.sleep(0.25 if changed else 2.0)
        except Exception as error:  # noqa: BLE001 -- telemetry may never stop the data path.
            LOG.warning("telemetry_collection_unavailable category=%s", type(error).__name__)
            time.sleep(5)


if __name__ == "__main__":
    main()
