"""Resolve processing dependencies after serialization on source history."""

from alembic import op

revision = "0059_history_links"
down_revision = "0058_detector_replay"
branch_labels = None
depends_on = None


def _affected(action):
    sides = {"insert": ["new_rows"], "delete": ["old_rows"], "update": ["old_rows", "new_rows"]}
    changes = " UNION ALL ".join(f"SELECT id, source_id FROM {side}" for side in sides[action])
    # Hot references have an immediate FK. A locator can predate even
    # the original INSERT of the processing record.
    hot = "" if action == "insert" else """
        UNION ALL
        SELECT e.source_identity, e.id FROM changed c
        JOIN logs.parsed_logs e ON e.processed_record_id=c.id"""
    return f"""
        changed AS ({changes}),
        affected AS MATERIALIZED (
            SELECT DISTINCT source, get_byte(uuid_send(event),0) AS bucket
            FROM (
                SELECT source_id AS source, NULL::uuid AS event FROM changed
                UNION ALL
                SELECT a.source_identity, a.event_id FROM changed c
                JOIN logs.event_archive_events a ON a.processed_record_id=c.id
                {hot}
            ) links WHERE source IS NOT NULL
        )"""


_VERSIONS = """
    versions AS (
        INSERT INTO logs.source_history AS h (source_id, version, initialized)
        SELECT DISTINCT source, 1, false FROM affected ORDER BY source
        ON CONFLICT (source_id) DO UPDATE SET version=h.version+1
        RETURNING source_id, version
    )"""

_INVALIDATE = """
    INSERT INTO logs.history_ranges (source_id, bucket, version)
    SELECT source, bucket, v.version FROM affected
    JOIN versions v ON v.source_id=source WHERE bucket IS NOT NULL
    ORDER BY source, bucket
    ON CONFLICT (source_id, bucket) DO UPDATE
        SET version=excluded.version, built_version=NULL"""


def _install(*, serialize):
    for action in ("insert", "update", "delete"):
        affected = _affected(action)
        if serialize:
            # Separate statements in this VOLATILE function are essential:
            # READ COMMITTED now sees links committed during the upsert wait.
            # At higher isolation a concurrent version write aborts the writer.
            # Never acquire an unexpected source out of order on the second read.
            body = f"""
                DECLARE locked uuid[]; unexpected boolean;
                BEGIN
                    WITH {affected}, {_VERSIONS}
                    SELECT coalesce(array_agg(source_id), ARRAY[]::uuid[]) INTO locked FROM versions;

                    WITH {affected}, versions AS (
                        SELECT source_id, version FROM logs.source_history
                        WHERE source_id=ANY(locked)
                    ), invalidated AS ({_INVALIDATE})
                    SELECT EXISTS(SELECT FROM affected WHERE NOT (source=ANY(locked))) INTO unexpected;
                    IF unexpected THEN
                        RAISE EXCEPTION 'processing dependencies changed' USING ERRCODE='40001';
                    END IF;"""
        else:
            body = f"""
                BEGIN
                    WITH {affected}, {_VERSIONS}
                    {_INVALIDATE};"""
        op.execute(f"""
            CREATE OR REPLACE FUNCTION logs.history_processed_kafka_records_{action}()
            RETURNS trigger LANGUAGE plpgsql VOLATILE AS $$
            {body}
                RETURN NULL;
            END $$""")

    # A falsely certified range on 0058 is indistinguishable from a clean
    # one. Fence outstanding candidates and discard only derived coverage.
    op.execute("UPDATE logs.source_history SET initialized=false, version=version+1")
    op.execute("UPDATE logs.history_ranges SET built_version=NULL, version=version+1")
    op.execute("DELETE FROM logs.aggregate_coverage")


def upgrade():
    _install(serialize=True)


def downgrade():
    _install(serialize=False)
