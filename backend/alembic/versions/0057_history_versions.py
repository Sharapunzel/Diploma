"""Invalidate exactly the affected UUID ranges in the writer's transaction."""

from alembic import op

revision = "0057_history_versions"
down_revision = "0056_pipeline_storage"
branch_labels = None
depends_on = None

_TABLES = ("parsed_logs", "event_archive_events", "processed_kafka_records",
           "source_interruptions", "source_kafka_checkpoints", "kafka_operational_events")


# Small proven hot appends may extend a clean range. Keep a dirty range
# dirty on missing provenance, overlap, prior exceptions or invalid counts.
# The upsert of source_history has already serialized writers and rebuilds.
_APPEND = """
    IF (SELECT count(*) FROM (SELECT FROM new_rows LIMIT 1025) batch) BETWEEN 1 AND 1024 THEN
        IF NOT EXISTS (SELECT FROM new_rows e JOIN logs.source_history h ON h.source_id=e.source_identity
                       WHERE h.initialized)
           OR EXISTS (SELECT FROM new_rows e JOIN logs.event_archive_events a ON a.event_id=e.id)
        THEN RETURN NULL; END IF;
        WITH incoming AS MATERIALIZED (
            SELECT e.source_identity AS source_id, get_byte(uuid_send(e.id),0) AS bucket,
                e.connection_id, e.kafka_topic AS topic, p.kafka_topic_identity IS NULL AS legacy,
                coalesce(p.kafka_topic_identity,'') AS generation, e.kafka_partition AS partition,
                e.event_time_utc AS event_time, e.backend_processed_at AS loaded,
                e.kafka_offset AS off,
                (e.source_id=e.source_identity AND p.source_id=e.source_id
                 AND p.connection_identity=e.connection_id AND p.kafka_topic=e.kafka_topic
                 AND p.kafka_partition=e.kafka_partition AND p.kafka_offset=e.kafka_offset
                 AND p.result_status IN ('complete','partial') AND e.event_time_reason IS NULL
                 AND e.event_time_utc IS NOT NULL AND e.event_time_utc BETWEEN
                     timestamp '0001-01-01' AND timestamp '9999-12-31 23:59:59.999999'
                 AND octet_length(e.kafka_topic)+octet_length(coalesce(p.kafka_topic_identity,''))<=2048
                ) IS TRUE AS valid
            FROM new_rows e
            LEFT JOIN logs.processed_kafka_records p ON p.id=e.processed_record_id
        ), targets AS MATERIALIZED (
            SELECT r.source_id,r.bucket,r.version
            FROM logs.history_ranges r JOIN logs.source_history h USING(source_id)
            JOIN (SELECT source_id,bucket FROM incoming GROUP BY source_id,bucket
                  HAVING bool_and(valid)) changed USING(source_id,bucket)
            LEFT JOIN logs.delivery_summaries g USING(source_id,bucket)
            WHERE h.initialized AND h.version=r.version AND r.built_version IS NOT NULL
              AND r.built_version<r.version AND r.exception_count=0
            GROUP BY r.source_id,r.bucket
            HAVING count(g.bucket)=r.group_count AND coalesce(sum(g.event_count),0)=r.event_count
              AND count(g.bucket) FILTER (WHERE g.version<>r.built_version)=0
        ), merged AS (
            SELECT source_id,bucket,connection_id,topic,legacy,generation,partition,t.version,
                g.first_event,g.last_event,g.load_start,g.load_end,g.first_offset,g.last_offset,g.event_count
            FROM targets t JOIN logs.delivery_summaries g USING(source_id,bucket)
            UNION ALL
            SELECT source_id,bucket,connection_id,topic,legacy,generation,partition,t.version,
                event_time,event_time,loaded,loaded,off,off,1
            FROM targets t JOIN incoming i USING(source_id,bucket)
        ), published AS (
            INSERT INTO logs.delivery_summaries
                (source_id,bucket,connection_id,topic,legacy,generation,partition,version,
                 first_event,last_event,load_start,load_end,first_offset,last_offset,event_count)
            SELECT source_id,bucket,connection_id,topic,legacy,generation,partition,version,
                min(first_event),max(last_event),min(load_start),max(load_end),
                min(first_offset),max(last_offset),sum(event_count)
            FROM merged GROUP BY source_id,bucket,connection_id,topic,legacy,generation,partition,version
            ON CONFLICT ON CONSTRAINT pk_delivery_summaries DO UPDATE SET
                version=excluded.version, first_event=excluded.first_event,last_event=excluded.last_event,
                load_start=excluded.load_start,load_end=excluded.load_end,first_offset=excluded.first_offset,
                last_offset=excluded.last_offset,event_count=excluded.event_count
            RETURNING source_id,bucket,event_count,last_event
        )
        UPDATE logs.history_ranges r SET built_version=r.version, group_count=z.groups,
            event_count=z.total, visible_from=greatest(r.visible_from,z.visible)
        FROM (SELECT source_id,bucket,count(*) AS groups,sum(event_count) AS total,
                     max(last_event) AT TIME ZONE 'UTC' AS visible
              FROM published GROUP BY source_id,bucket) z
        WHERE z.source_id=r.source_id AND z.bucket=r.bucket;
    END IF;
"""


def _affected(table, rows, action):
    # A range covers all sources of the visible UUID, including a locator
    # shadowed by a hot copy. Changes to live facts need no range rebuild.
    if table == "parsed_logs":
        return f"""
            SELECT source_identity AS source, id AS event FROM {rows}
            UNION ALL
            SELECT a.source_identity, a.event_id FROM {rows} e
            JOIN logs.event_archive_events a ON a.event_id=e.id"""
    if table == "event_archive_events":
        return f"SELECT source_identity AS source, event_id AS event FROM {rows}"
    if table == "processed_kafka_records":
        # Hot processed_record_id has an immediate FK. An archive locator
        # can, however, acquire missing provenance even on INSERT.
        query = f"""
            SELECT source_id AS source, NULL::uuid AS event FROM {rows}
            UNION ALL
            SELECT a.source_identity, a.event_id FROM {rows} r
            JOIN logs.event_archive_events a ON a.processed_record_id=r.id"""
        if action != "insert":
            query += f"""
            UNION ALL
            SELECT e.source_identity, e.id FROM {rows} r
            JOIN logs.parsed_logs e ON e.processed_record_id=r.id"""
        return query
    return f"SELECT source_identity AS source, NULL::uuid AS event FROM {rows}"


def upgrade():
    for table in _TABLES:
        for action in ("insert", "update", "delete"):
            aliases = []
            reads = []
            for side in ("old", "new"):
                if (side == "old" and action == "insert") or (side == "new" and action == "delete"):
                    continue
                aliases.append(f"{side} TABLE AS {side}_rows")
                reads.append(_affected(table, f"{side}_rows", action))
            name = f"history_{table}_{action}"
            append = table == "parsed_logs" and action == "insert"
            previous = ("CASE WHEN history_ranges.version=history_ranges.built_version "
                        "THEN history_ranges.version END") if append else "NULL"
            op.execute(f"""
                CREATE FUNCTION logs.{name}() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    WITH affected AS MATERIALIZED (
                        SELECT DISTINCT source, get_byte(uuid_send(event),0) AS bucket
                        FROM ({" UNION ALL ".join(reads)}) changed WHERE source IS NOT NULL
                    ), versions AS (
                        INSERT INTO logs.source_history AS h (source_id, version, initialized)
                        SELECT DISTINCT source, 1, false FROM affected ORDER BY source
                        ON CONFLICT (source_id) DO UPDATE SET version=h.version+1
                        RETURNING source_id, version
                    )
                    INSERT INTO logs.history_ranges (source_id, bucket, version)
                    SELECT source, bucket, v.version FROM affected
                    JOIN versions v ON v.source_id=source WHERE bucket IS NOT NULL
                    ORDER BY source, bucket
                    ON CONFLICT (source_id, bucket) DO UPDATE
                        SET version=excluded.version, built_version={previous};
                    {_APPEND if append else ""}
                    RETURN NULL;
                END $$""")
            op.execute(f"""CREATE TRIGGER {name} AFTER {action} ON logs.{table}
                REFERENCING {" ".join(aliases)} FOR EACH STATEMENT
                EXECUTE FUNCTION logs.{name}()""")
    # Old rows are not certified until the first RR rebuild. Invalidate
    # previous coverage too when re-upgrading after a period on 0056.
    op.execute("UPDATE logs.source_history SET initialized=false, version=version+1")
    op.execute("UPDATE logs.history_ranges SET built_version=NULL, version=version+1")
    op.execute("DELETE FROM logs.aggregate_coverage")
    op.execute("""CREATE FUNCTION logs.history_truncated() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            UPDATE logs.source_history SET initialized=false, version=version+1;
            UPDATE logs.history_ranges SET built_version=NULL, version=version+1;
            DELETE FROM logs.aggregate_coverage;
            RETURN NULL;
        END $$""")
    for table in _TABLES[:3]:
        op.execute(f"""CREATE TRIGGER history_truncate AFTER TRUNCATE ON logs.{table}
            FOR EACH STATEMENT EXECUTE FUNCTION logs.history_truncated()""")


def downgrade():
    for table in _TABLES[:3]:
        op.execute(f"DROP TRIGGER history_truncate ON logs.{table}")
    op.execute("DROP FUNCTION logs.history_truncated()")
    for table in _TABLES:
        for action in ("insert", "update", "delete"):
            name = f"history_{table}_{action}"
            op.execute(f"DROP TRIGGER {name} ON logs.{table}")
            op.execute(f"DROP FUNCTION logs.{name}()")
