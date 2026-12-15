"""Opt-in PostgreSQL aggregate plan load on one deterministic ECS projection."""

import os
import time
import tracemalloc

from sqlalchemy import DateTime, Integer, column, create_engine, select, table, text
from sqlalchemy.dialects.postgresql import JSONB

from app.aggregation.results import interpret_result
from app.aggregation.rules import AggregateRule, compile_rule
from app.ecs import PackagedEcsCatalog
from app.repositories.sqlalchemy.aggregate_compiler import aggregate_statement, read_statistics


def test_single_window_spilling(capsys):
    engine = create_engine(os.environ["TEST_DATABASE_URL"])
    assert engine.url.database == "diploma_test" or engine.url.database.startswith("diploma_test_review_")
    try:
        with engine.connect() as db:
            db.execute(text("""
                CREATE TEMPORARY TABLE window_projection ON COMMIT PRESERVE ROWS AS
                SELECT i, timestamp '2026-01-01' + (i % 300) * interval '1 second' AS event_time,
                       jsonb_build_object('network', jsonb_build_object('bytes', i % 100)) AS ecs_data,
                       to_jsonb(i / 100 % 10) AS entity_value
                FROM generate_series(0, 4999999) AS g(i)
            """))
            db.execute(text("SET work_mem='16MB'"))
            db.execute(text("SET temp_file_limit='4GB'"))
            db.execute(text("SET max_parallel_workers_per_gather=0"))
            db.execute(text("SET jit=off"))
            db.execute(text("SET statement_timeout='240s'"))
            relation = table("window_projection", column("i", Integer),
                             column("event_time", DateTime), column("ecs_data", JSONB),
                             column("entity_value", JSONB))
            catalog = PackagedEcsCatalog.load()
            for rows, groups in ((100_000, 10), (1_000_000, 1), (5_000_000, 1)):
                per_group = rows // groups
                expected = {"sum": per_group * 99 // 2, "distinct_count": 100}
                if rows < 5_000_000:
                    expected.update(median=49.5, percentile=74.25, mode_count=per_group // 100,
                                    mode_share=.01)
                features = [{"key": op, "name": op, "op": op, "field": "network.bytes",
                             **({"percentile": .75} if op == "percentile" else {})} for op in expected]
                compiled = compile_rule(AggregateRule.model_validate({"features": features}), catalog)
                base = select(relation).where(relation.c.i < rows).subquery()
                stmt = aggregate_statement(base, compiled, group_column="entity_value" if groups > 1 else None,
                                           spilling=True)

                def temp_bytes():
                    db.execute(text("SELECT pg_stat_force_next_flush()"))
                    db.commit()
                    return db.scalar(text("SELECT temp_bytes FROM pg_stat_database WHERE datname=current_database()"))

                before = temp_bytes()
                began = time.perf_counter()
                tracemalloc.start()
                try:
                    output = [interpret_result(read_statistics(row, compiled, spilling=True), compiled, 300)
                              for row in db.execute(stmt).mappings()]
                    _, peak = tracemalloc.get_traced_memory()
                finally:
                    tracemalloc.stop()
                elapsed = time.perf_counter() - began
                assert len(output) == groups
                for item in output:
                    assert item["event_count"] == per_group
                    assert {v["key"]: v["value"] for v in item["features"]} == expected
                with capsys.disabled():
                    print(f"rows={rows} groups={groups} seconds={elapsed:.3f} python_peak={peak} "
                          f"temp_bytes={temp_bytes() - before} expected={expected}", flush=True)
    finally:
        engine.dispose()
