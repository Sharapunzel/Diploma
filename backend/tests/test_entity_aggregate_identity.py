"""Typed entity identity and grouped SQL remain stable across value forms."""

from uuid import UUID

from sqlalchemy import column, select
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects.postgresql import JSONB

from app.aggregation.entities import entity_key
from app.aggregation.rules import AggregateRule, compile_rule
from app.ecs import PackagedEcsCatalog
from app.repositories.sqlalchemy.aggregate_compiler import aggregate_statement
from app.schemas.aggregates import ValidateRequest

SOURCE = UUID("00000000-0000-0000-0000-000000000001")
OTHER = UUID("00000000-0000-0000-0000-000000000002")


def test_typed_identity_preserves_large_decimal_and_source_scope():
    number = "123456789012345678901234567890.000000000000000001"
    key = entity_key(SOURCE, "user.id", "number", number)
    assert key != entity_key(SOURCE, "user.id", "number", "123456789012345678901234567890")
    assert entity_key(SOURCE, "user.id", "number", "1.0") == entity_key(SOURCE, "user.id", "number", "1")
    assert entity_key(SOURCE, "user.id", "number", "1") != entity_key(SOURCE, "user.id", "string", '"1"')
    assert entity_key(SOURCE, "user.id", "number", "1") != entity_key(SOURCE, "user.id", "boolean", "true")
    assert key != entity_key(OTHER, "user.id", "number", number)
    assert key != entity_key(SOURCE, "host.id", "number", number)


def test_grouped_compiler_keeps_one_group_column_through_shared_plan():
    rule = AggregateRule.model_validate({"features": [{"key": "events", "name": "Events", "op": "count"}]})
    compiled = compile_rule(rule, PackagedEcsCatalog.load())
    base = select(column("ecs_data", JSONB), column("entity_value", JSONB)).subquery()
    statement = aggregate_statement(base, compiled, group_column="entity_value")
    sql = str(statement.compile(dialect=postgresql.dialect()))
    assert "GROUP BY" in sql
    assert "entity_value_json" in sql
    assert "entity_value_type" in sql


def test_entity_field_required_only_for_entity_kind():
    body = {"source_id": str(SOURCE), "schedule": {"boundary": "2026-01-01T00:00:00Z",
        "timezone": "UTC", "duration_seconds": 300},
        "aggregate_rule": {"features": [{"key": "events", "name": "Events", "op": "count"}]}}
    assert ValidateRequest.model_validate(body).kind == "general"
    try:
        ValidateRequest.model_validate({**body, "kind": "entity"})
    except ValueError:
        pass
    else:
        raise AssertionError("entity field must be required")
