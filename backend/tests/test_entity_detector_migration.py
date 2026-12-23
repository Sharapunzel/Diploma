"""Entity detector persistence is reversible only before durable state exists."""

import os
import subprocess
import sys
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError


def migration(url, action, revision):
    environment = {**os.environ, "DATABASE_URL": url}
    environment.pop("DATABASE_URL_FILE", None)
    return subprocess.run([sys.executable, "-B", "-m", "alembic", action, revision],
        env=environment, capture_output=True, text=True, check=False)


def test_entity_detector_empty_cycle_and_durable_downgrade_guard(isolated_migration_database):
    url, database = isolated_migration_database
    assert migration(url, "downgrade", "0049_entity_aggregates").returncode == 0
    assert migration(url, "upgrade", "head").returncode == 0
    schedule_id, aggregate_id, detector_id, source_id = [uuid4() for _ in range(4)]
    now = datetime.now(UTC)
    with database.session_factory.begin() as session:
        session.execute(text("INSERT INTO logs.aggregate_schedules "
            "(id, source_identity, anchor_utc, duration_seconds, semantic_basis) "
            "VALUES (:id, :source, :now, 300, 'event_time')"),
            {"id": schedule_id, "source": source_id, "now": now})
        session.execute(text("INSERT INTO logs.aggregates "
            "(id, schedule_id, name, source_identity, source_name, source_type, rule, rule_hash, "
            "original_boundary, timezone, created_at, created_by, request_key, request_hash, "
            "semantic_basis, execution_mode, kind, entity_field) VALUES "
            "(:id, :schedule, 'entity migration', :source, 'source', 'kafka', "
            "'{}'::jsonb, 'hash', '2026-01-01T00:00:00Z', 'UTC', :now, :actor, :request, "
            "'hash', 'event_time', 'current', 'entity', 'user.name')"),
            {"id": aggregate_id, "schedule": schedule_id, "source": source_id,
             "now": now, "actor": uuid4(), "request": str(uuid4())})
        session.execute(text("INSERT INTO logs.detectors "
            "(id, aggregate_id, name, created_by, created_at, config, config_hash, "
            "feature_keys, feature_names, rule_hash, state, revision, accelerated, "
            "accelerated_used, step_seconds, "
            "updated_at, kind, history_k, include_time_of_day, time_encoding_version) VALUES "
            "(:id, :aggregate, 'entity detector', :actor, :now, "
            "'{\"dimensions\": 2}', 'hash', '[\"n.current\",\"n.initial\"]'::jsonb, "
            "'[\"Current\",\"Initial\"]'::jsonb, 'hash', 'waiting', 0, false, false, 300, :now, "
            "'entity', 3, false, NULL)"),
            {"id": detector_id, "aggregate": aggregate_id, "actor": uuid4(), "now": now})
        session.execute(text("INSERT INTO logs.detector_entity_states "
            "(detector_id, entity_key, state, updated_at) VALUES "
            "(:id, :key, CAST(:state AS jsonb), :now)"),
            {"id": detector_id, "key": "a" * 64, "now": now,
             "state": '{"version":1,"recent":[]}'})
        for change in ("history_k=NULL",
                       "include_time_of_day=true, time_encoding_version=NULL",
                       f"consumed_entity_key='{'a' * 64}'"):
            with pytest.raises(IntegrityError), session.begin_nested():
                session.execute(text(f"UPDATE logs.detectors SET {change} WHERE id=:id"),
                    {"id": detector_id})
    rejected = migration(url, "downgrade", "0049_entity_aggregates")
    assert rejected.returncode != 0
    assert "entity_detector_downgrade_requires_empty_history" in rejected.stderr
    with database.session_factory.begin() as session:
        assert session.scalar(text("SELECT version_num FROM alembic_version")) == "0055_processed_topic_history"
        assert session.scalar(text("SELECT count(*) FROM logs.detector_entity_states "
            "WHERE detector_id=:id"), {"id": detector_id}) == 1
        session.execute(text("DELETE FROM logs.detector_entity_states WHERE detector_id=:id"),
            {"id": detector_id})
        session.execute(text("DELETE FROM logs.detectors WHERE id=:id"), {"id": detector_id})
    assert migration(url, "downgrade", "0049_entity_aggregates").returncode == 0
    assert migration(url, "upgrade", "head").returncode == 0
