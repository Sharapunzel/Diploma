"""Reuse a verified, connection-disabled seed inside one owned Compose project."""

import re
import shutil
import time

from app.adapters.wal_bootstrap import SLOT
from app.db import Database
from pipeline_feed import RESERVE, check, emit
from pipeline_history import SOURCE, N, database_bytes, verify_database
from pipeline_restore import ROOT, start_capture
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool


class Baseline:
    def __init__(self, env, data, source, size):
        self.data, self.source, self.size = data, source, size
        self.url = env["TEST_DATABASE_URL"]
        url = make_url(self.url)
        check(
            url.host == "127.0.0.1"
            and url.database == "diploma_test"
            and url.port
            and re.fullmatch("diploma_t21_[0-9a-f]{10}", env["COMPOSE_PROJECT_NAME"]),
            "owned profile",
        )
        # No pool may hold connections to either copy during a file copy.
        self.admin = create_engine(
            url.set(database="postgres"), poolclass=NullPool, isolation_level="AUTOCOMMIT"
        )
        start = time.monotonic()
        with self.admin.connect() as conn:
            self.system = conn.scalar(text("SELECT system_identifier FROM pg_control_system()"))
            self.active = self._oid(conn)
            check(
                self.active and not conn.scalar(text("SELECT EXISTS(SELECT FROM pg_replication_slots)")),
                "uncaptured origin",
            )
            length = conn.scalar(text("SELECT pg_database_size('diploma_test')"))
            check(shutil.disk_usage(ROOT).free > RESERVE + length, "template disk reserve")
            conn.exec_driver_sql(
                "CREATE DATABASE diploma_test_baseline WITH TEMPLATE diploma_test "
                "STRATEGY FILE_COPY ALLOW_CONNECTIONS false"
            )
            self.base = conn.scalar(
                text("SELECT oid FROM pg_database WHERE datname='diploma_test_baseline' AND NOT datallowconn")
            )
            check(self.base and self.base != self.active, "immutable seed")
        emit("template", [self.size, length, time.monotonic() - start])
        self._verify()

    def _oid(self, conn):
        return conn.scalar(
            text(
                "SELECT oid FROM pg_database WHERE datname='diploma_test' "
                "AND datdba=(SELECT oid FROM pg_roles WHERE rolname=current_user)"
            )
        )

    def reset(self):
        # The profile stopped every client before bringing only PostgreSQL up.
        start = time.monotonic()
        with self.admin.connect() as conn:
            check(
                self.system == conn.scalar(text("SELECT system_identifier FROM pg_control_system()"))
                and self._oid(conn) == self.active
                and conn.scalar(
                    text(
                        "SELECT oid FROM pg_database WHERE datname='diploma_test_baseline' "
                        "AND NOT datallowconn"
                    )
                )
                == self.base,
                "matrix cluster identity",
            )
            check(
                not conn.scalar(
                    text(
                        "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE "
                        "datname='diploma_test' AND backend_type='client backend')"
                    )
                ),
                "writers stopped",
            )
            slots = conn.execute(
                text("SELECT slot_name,database,plugin,active FROM pg_replication_slots")
            ).all()
            check(slots == [(SLOT, "diploma_test", "pgoutput", False)], "only the owned inactive slot")
            conn.execute(text("SELECT pg_drop_replication_slot(:slot)"), {"slot": SLOT})
            conn.exec_driver_sql("DROP DATABASE diploma_test")
            conn.exec_driver_sql(
                "CREATE DATABASE diploma_test WITH TEMPLATE diploma_test_baseline STRATEGY FILE_COPY"
            )
            self.active = self._oid(conn)
            check(self.active and self.active != self.base, "test database restored")
        emit("clone", [self.size, time.monotonic() - start])
        self._verify()

    def _verify(self):
        db = Database(self.url)
        try:
            with db.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
                check(
                    conn.scalar(
                        text("""SELECT NOT is_enabled AND NOT is_archived
                        AND NOT EXISTS(SELECT FROM logs.aggregates)
                        AND NOT EXISTS(SELECT FROM logs.detectors)
                        AND NOT EXISTS(SELECT FROM logs.aggregate_runs)
                        AND NOT EXISTS(SELECT FROM logs.aggregate_closures)
                        AND NOT EXISTS(SELECT FROM logs.aggregate_coverage)
                        AND NOT EXISTS(SELECT FROM logs.event_archive_events)
                        AND NOT EXISTS(SELECT FROM logs.detector_transitions)
                        AND NOT EXISTS(SELECT FROM logs.detector_full_states)
                        AND (SELECT count(*) FROM logs.parsed_logs WHERE source_identity=:s)=:size
                        AND (SELECT count(*) FROM logs.history_ranges
                            WHERE source_id=:s AND version=built_version)=256
                    FROM app.sources WHERE id=:s"""),
                        {"s": SOURCE, "size": self.size},
                    ),
                    "pristine seed",
                )
                conn.exec_driver_sql(
                    "ANALYZE logs.parsed_logs, logs.processed_kafka_records, "
                    "logs.agent_deliveries, logs.availability_markers"
                )
            if self.size == N:
                verify_database(db, self.data, self.source)
            emit("clone_verified", [self.size, database_bytes(db)])
            start_capture(db, self.size)
        finally:
            db.dispose()
