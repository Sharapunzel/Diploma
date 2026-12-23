"""Inspect psycopg's actual server-side statement on its owning connection."""

import json

from psycopg import sql
from sqlalchemy import text


def plan_summary(result):
    document = (json.loads(result) if isinstance(result, str) else result)[0]
    nodes = []

    def visit(node):
        nodes.append({key: node[key] for key in (
            "Node Type", "Index Name", "Index Cond", "Actual Rows", "Actual Loops",
            "Rows Removed by Filter", "Rows Removed by Index Recheck",
            "Shared Hit Blocks", "Shared Read Blocks",
        ) if key in node})
        for child in node.get("Plans", []):
            visit(child)

    visit(document["Plan"])
    return {"execution_ms": document["Execution Time"], "nodes": nodes}


def history_plan(connection, source_id, identity):
    statements = connection.execute(text("""
        SELECT name, parameter_types::text[], generic_plans, custom_plans, pg_backend_pid()
        FROM pg_prepared_statements
        WHERE statement LIKE 'SELECT %logs.processed_kafka_records.kafka_topic_identity%'
          AND statement LIKE '%ORDER BY logs.processed_kafka_records.kafka_topic_identity DESC%'
          AND statement NOT LIKE '%pg_prepared_statements%'
    """)).all()
    if not statements:
        return None
    (name, types, generic, custom, pid), = statements
    assert set(types) <= {"uuid", "character varying", "text"} and "uuid" in types
    arguments = [sql.Literal(source_id if kind == "uuid" else identity) for kind in types]
    driver = connection.connection.driver_connection
    command = sql.SQL("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE {} ({})").format(
        sql.Identifier(name), sql.SQL(", ").join(arguments)
    )
    with driver.cursor() as cursor:
        cursor.execute(command)
        plan = plan_summary(cursor.fetchone()[0])
    nodes = plan["nodes"]
    pages = nodes[0]["Shared Hit Blocks"] + nodes[0]["Shared Read Blocks"]
    rows = sum((node.get("Actual Rows", 0) + node.get("Rows Removed by Filter", 0)
                + node.get("Rows Removed by Index Recheck", 0)) * node["Actual Loops"]
               for node in nodes)
    # Include cached pages and rejected tuples. A full walk of even a
    # deduplicated B-tree may return zero rows and still touch many pages.
    assert rows < 100 and pages < 100, plan
    return dict(plan, pages=pages, rows=rows, generic=generic, custom=custom, pid=pid)
