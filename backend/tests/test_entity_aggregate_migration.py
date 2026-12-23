"""The entity upgrade is reversible only before durable entity history exists."""

import os
import subprocess
import sys
from datetime import UTC, datetime
from uuid import uuid4

from sqlalchemy import text


def _migration(url, action, revision):
    environment = {**os.environ, "DATABASE_URL": url}
    environment.pop("DATABASE_URL_FILE", None)
    return subprocess.run([sys.executable, "-B", "-m", "alembic", action, revision],
        env=environment, capture_output=True, text=True, check=False)


def test_entity_migration_empty_cycle_and_nonempty_downgrade_guard(isolated_migration_database):
    url, database = isolated_migration_database
    assert _migration(url, "downgrade", "0048_managed_sample_order").returncode == 0
    assert _migration(url, "upgrade", "head").returncode == 0

    aggregate_id, schedule_id, source_id = uuid4(), uuid4(), uuid4()
    now = datetime.now(UTC)
    aggregate_insert = text("INSERT INTO logs.aggregates "
        "(id, schedule_id, name, source_identity, source_name, source_type, rule, rule_hash, "
        "original_boundary, timezone, created_at, created_by, request_key, request_hash, "
        "semantic_basis, execution_mode, kind, entity_field) VALUES "
        "(:id, :schedule, 'migration sentinel', :source, 'source', 'kafka', "
        "'{}'::jsonb, 'hash', '2026-01-01T00:00:00Z', 'UTC', :now, :actor, :request, "
        "'hash', 'event_time', 'current', :kind, :field)")
    def insert_aggregate(session, kind, field):
        session.execute(aggregate_insert, {"id": aggregate_id, "schedule": schedule_id,
            "source": source_id, "now": now, "actor": uuid4(), "request": str(uuid4()),
            "kind": kind, "field": field})
    with database.session_factory.begin() as session:
        session.execute(text("INSERT INTO logs.aggregate_schedules "
            "(id, source_identity, anchor_utc, duration_seconds, semantic_basis) "
            "VALUES (:schedule, :source, :now, 300, 'event_time')"),
            {"schedule": schedule_id, "source": source_id, "now": now})
        insert_aggregate(session, "entity", "user.name")
    rejected = _migration(url, "downgrade", "0048_managed_sample_order")
    assert rejected.returncode != 0
    assert "entity_aggregate_downgrade_requires_empty_history" in rejected.stderr
    with database.session_factory.begin() as session:
        assert session.scalar(text("SELECT version_num FROM alembic_version")) == "0055_processed_topic_history"
        assert session.scalar(text("SELECT count(*) FROM logs.aggregates WHERE id=:id"),
            {"id": aggregate_id}) == 1
        session.execute(text("DELETE FROM logs.aggregates WHERE id=:id"), {"id": aggregate_id})
        insert_aggregate(session, "general", None)
        session.execute(text("INSERT INTO logs.aggregate_entities "
            "(aggregate_id, entity_key, value_type, value_json) "
            "VALUES (:id, :key, 'string', :value)"),
            {"id": aggregate_id, "key": "a" * 64, "value": '"durable"'})
    rejected = _migration(url, "downgrade", "0048_managed_sample_order")
    assert rejected.returncode != 0
    assert "entity_aggregate_downgrade_requires_empty_history" in rejected.stderr
    with database.session_factory.begin() as session:
        assert session.scalar(text("SELECT count(*) FROM logs.aggregate_entities WHERE aggregate_id=:id"),
            {"id": aggregate_id}) == 1
        session.execute(text("DELETE FROM logs.aggregate_entities WHERE aggregate_id=:id"),
            {"id": aggregate_id})
        session.execute(text("DELETE FROM logs.aggregates WHERE id=:id"), {"id": aggregate_id})
        session.execute(text("DELETE FROM logs.aggregate_schedules WHERE id=:id"),
            {"id": schedule_id})
    assert _migration(url, "downgrade", "0048_managed_sample_order").returncode == 0
    assert _migration(url, "upgrade", "head").returncode == 0
