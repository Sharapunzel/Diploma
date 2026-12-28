"""Statement timestamps for the isolated live-probe only. No event payloads."""

import time
from concurrent.futures import ThreadPoolExecutor

from sqlalchemy import text

# The source upsert attempts INSERT first. A conflict obtains its row lock
# before UPDATE, and both paths fire the AFTER ROW trigger. Remember only
# the first acquisition in a transaction, including when a second statement
# updates the same version. Local settings disappear on commit or rollback.
_CLOCKS = """
CREATE SCHEMA pipeline_probe;
CREATE UNLOGGED TABLE pipeline_probe.batches (
    marker uuid, source_id uuid, n int, started timestamptz, requested timestamptz,
    acquired timestamptz, positions timestamptz, deliveries timestamptz,
    events timestamptz, markers timestamptz
);
CREATE FUNCTION pipeline_probe.tick() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    label text := 'pipeline_probe.' || TG_ARGV[0];
BEGIN
    IF nullif(current_setting(label, true), '') IS NULL THEN
        PERFORM set_config(label, clock_timestamp()::text, true);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER probe_requested BEFORE INSERT ON logs.source_history
    FOR EACH ROW EXECUTE FUNCTION pipeline_probe.tick('requested');
CREATE TRIGGER probe_acquired AFTER INSERT OR UPDATE ON logs.source_history
    FOR EACH ROW EXECUTE FUNCTION pipeline_probe.tick('acquired');
CREATE TRIGGER probe_started BEFORE INSERT ON logs.processed_kafka_records
    FOR EACH STATEMENT EXECUTE FUNCTION pipeline_probe.tick('started');
CREATE TRIGGER zz_probe_positions AFTER INSERT ON logs.processed_kafka_records
    FOR EACH STATEMENT EXECUTE FUNCTION pipeline_probe.tick('positions');
CREATE TRIGGER zz_probe_deliveries AFTER INSERT ON logs.agent_deliveries
    FOR EACH STATEMENT EXECUTE FUNCTION pipeline_probe.tick('deliveries');
CREATE TRIGGER zz_probe_events AFTER INSERT ON logs.parsed_logs
    FOR EACH STATEMENT EXECUTE FUNCTION pipeline_probe.tick('events');
CREATE FUNCTION pipeline_probe.finish() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF nullif(current_setting('pipeline_probe.started', true), '') IS NOT NULL THEN
        INSERT INTO pipeline_probe.batches
        SELECT id, source_identity, count(*) OVER (),
            current_setting('pipeline_probe.started')::timestamptz,
            nullif(current_setting('pipeline_probe.requested', true),'')::timestamptz,
            nullif(current_setting('pipeline_probe.acquired', true),'')::timestamptz,
            nullif(current_setting('pipeline_probe.positions', true),'')::timestamptz,
            nullif(current_setting('pipeline_probe.deliveries', true),'')::timestamptz,
            nullif(current_setting('pipeline_probe.events', true),'')::timestamptz,
            clock_timestamp()
        FROM markers WHERE kind='event' LIMIT 1;
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER zz_probe_markers AFTER INSERT ON logs.availability_markers
    REFERENCING NEW TABLE AS markers FOR EACH STATEMENT EXECUTE FUNCTION pipeline_probe.finish();
"""


def install(database):
    with database.engine.begin() as conn:
        name = conn.scalar(text("SELECT current_database()"))
        if name != "diploma_test" and not name.startswith("diploma_test_migration_"):
            raise RuntimeError("Write clocks require the owned test database")
        conn.exec_driver_sql(_CLOCKS)


def index_counts(database):
    with database.engine.connect() as conn:
        return {
            name: (scans, reads, hits)
            for name, scans, reads, hits in conn.execute(
                text("""
                SELECT s.indexrelname,s.idx_scan,i.idx_blks_read,i.idx_blks_hit
                FROM pg_stat_user_indexes s JOIN pg_statio_user_indexes i USING(indexrelid)
                WHERE s.schemaname='logs' AND s.relname IN ('processed_kafka_records',
                    'agent_deliveries','parsed_logs','availability_markers','source_history')
            """)
            )
        }


def spans(database, source):
    # availability_at is the original commit time received from pgoutput,
    # not the later instant at which the decoder materializes it.
    with database.engine.connect() as conn:
        return (
            conn.execute(
                text("""
            SELECT b.n,b.started,b.requested,b.acquired,b.positions,b.deliveries,
                b.events,b.markers,m.availability_at AS committed
            FROM pipeline_probe.batches b LEFT JOIN LATERAL (
                SELECT availability_at FROM logs.availability_markers
                WHERE id=b.marker AND source_identity=b.source_id AND kind='event' LIMIT 1
            ) m ON true WHERE b.source_id=:s ORDER BY b.started
        """),
                {"s": source},
            )
            .mappings()
            .all()
        )


def test_write_clocks(isolated_migration_database):
    from test_durable_processing import _batch, _context, _service

    _, db = isolated_migration_database
    connection, source, _ = _context(db)
    install(db)
    before = index_counts(db)
    records = _batch(connection, 8)

    def submit(items):
        with db.session_factory() as session:
            results = _service(session).process_batch(source, items)
            assert all(item.outcome == "stored_complete" for item in results)

    submit(records[:4])
    with ThreadPoolExecutor(max_workers=1) as pool, db.engine.begin() as blocker:
        blocker.execute(
            text("SELECT 1 FROM logs.source_history WHERE source_id=:s FOR UPDATE"), {"s": source}
        ).one()
        pid = blocker.scalar(text("SELECT pg_backend_pid()"))
        submitted = pool.submit(submit, records[4:])
        for _ in range(100):
            with db.engine.connect() as observer:
                if observer.scalar(
                    text("""SELECT EXISTS (SELECT FROM pg_stat_activity
                        WHERE :p=ANY(pg_blocking_pids(pid)))"""),
                    {"p": pid},
                ):
                    break
            if submitted.done():
                submitted.result()
            time.sleep(0.02)
        else:
            raise AssertionError("No waiting writer")
        time.sleep(0.05)
    submitted.result()
    rows = spans(db, source)
    assert [r["n"] for r in rows] == [4, 4]
    for r in rows:
        assert r["started"] <= r["requested"] <= r["acquired"] <= r["positions"]
        assert r["positions"] <= r["events"] <= r["markers"]
        assert r["committed"] is None  # No WAL decoder in this small DB profile.
    assert (rows[1]["acquired"] - rows[1]["requested"]).total_seconds() >= 0.05
    assert index_counts(db).keys() == before.keys() and "pk_processed_kafka_records" in before
