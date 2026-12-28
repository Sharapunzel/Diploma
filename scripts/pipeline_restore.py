"""Bootstrap a fresh disposable PG18 before Compose starts any pipeline writers."""

import sys
import time
from pathlib import Path
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

ROOT = Path(__file__).resolve().parents[1]


def _fresh(conn):
    return conn.scalar(
        text("""SELECT current_database()='diploma_test'
            AND NOT EXISTS (SELECT FROM pg_replication_slots)
            AND NOT EXISTS (SELECT FROM pg_publication)
            AND NOT EXISTS (SELECT FROM logs.replication_progress)
            AND NOT EXISTS (SELECT FROM pg_stat_activity WHERE pid<>pg_backend_pid()
                AND datname=current_database() AND backend_type='client backend'
                AND state<>'idle')""")
    )


def restore(compose, env, command, *, diagnostic):
    sys.path[:0] = [str(ROOT / "backend"), str(ROOT / "backend/tests")]
    from app.aggregate_composition import build_aggregate_service
    from app.aggregation.event_time import OperationBudget
    from app.db import Database
    from app.ecs import PackagedEcsCatalog
    from app.services.implementations.delivery_history import refresh_history
    from pipeline_history import (
        SOURCE,
        N,
        database_bytes,
        initialize,
        load_table,
        require,
        validate_history,
        verify_database,
    )

    data, source = validate_history()
    command([*compose, "up", "-d", "--wait", "postgres"], env=env)
    command([*compose, "run", "--no-deps", "--rm", "migrate"], env=env)
    database = Database(env["TEST_DATABASE_URL"])
    try:
        start = time.monotonic()
        with database.engine.connect() as conn:
            require(_fresh(conn), "new installation")
        initialize(database, source, managed=env)
        size = {
            "restore-probe": 10_000,
            "live-probe": 1_000_000,
            "joint-probe": 200_000,
            "prefix-probe": 800_000,
            "matrix-probe": 200_000,
        }.get(diagnostic, N)
        if size < N:
            from pipeline_scale import selection

            records, deliveries, markers, events, *metadata = data["copies"]
            for item, foreign in ((records, None), (deliveries, records), (markers, events), (events, None)):
                load_table(database, item, chunks=selection(item, 0, size, foreign), expected=size)
            for item in metadata:
                load_table(database, item)
        else:
            for item in data["copies"]:
                load_table(database, item)
        print("pipeline import", size, time.monotonic() - start, database_bytes(database), flush=True)
        if size == N:
            verify_database(database, data, source)
        with database.session_factory() as session:
            api = build_aggregate_service(session, PackagedEcsCatalog.load())
            start = time.monotonic()
            require(
                refresh_history(api.repository, api.uow, UUID(SOURCE), OperationBudget(720)) == 256,
                "initial delivery evidence",
            )
            with api.uow.read_snapshot():
                proof = api.repository._certified(UUID(SOURCE), OperationBudget(10))
                require(proof and proof.total == size, "range coverage")
            print("pipeline evidence", time.monotonic() - start, database_bytes(database), flush=True)
        if diagnostic in ("matrix", "matrix-probe"):
            from pipeline_matrix import Baseline

            database.dispose()
            return Baseline(env, data, source, size)
        start_capture(database, size)
    except DBAPIError as error:
        raise RuntimeError(f"Pipeline restore SQL error {error.orig.sqlstate}") from None
    finally:
        database.dispose()


def start_capture(database, size):
    from app.adapters.wal_bootstrap import SLOT
    from pipeline_history import SOURCE, require

    # This database has never captured local commits. Its imported markers
    # already have their original availability times.
    with database.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        require(
            conn.scalar(
                text("""SELECT count(*) FROM logs.availability_markers
            WHERE kind='event' AND source_identity=:s AND availability_at IS NOT NULL"""),
                {"s": SOURCE},
            )
            == size,
            "materialized marker coverage",
        )
        require(_fresh(conn), "no previous capture")
        slot = conn.execute(
            text("SELECT * FROM pg_create_logical_replication_slot(:slot,'pgoutput')"), {"slot": SLOT}
        ).one()
        require(slot[0] == SLOT and slot[1], "new local slot")


def check_barrier(database):
    with database.engine.connect() as conn:
        verified = conn.scalar(
            text("""SELECT p.availability_verified_from_at=m.availability_at
            AND m.availability_at IS NOT NULL AND m.kind='barrier' AND p.heartbeat_at IS NOT NULL
            FROM logs.replication_progress p
            JOIN logs.availability_markers m ON m.id=p.boundary_barrier_id WHERE p.id=1""")
        )
        if not verified:
            raise RuntimeError("New local capture boundary is not confirmed")
