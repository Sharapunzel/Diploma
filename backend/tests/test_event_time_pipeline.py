"""Real PostgreSQL event snapshots, finality, late scans and physical cleanup."""

import json
import os
import subprocess
import sys
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from threading import Event
from uuid import UUID, uuid4

import pytest
from event_time_fixtures import delete_aggregate, source_workspaces
from sqlalchemy import delete, func, select

from app.aggregate_composition import build_aggregate_service
from app.aggregation.entities import entity_key
from app.core.errors import DomainError
from app.db import Database
from app.ecs import PackagedEcsCatalog
from app.models import (
    Aggregate,
    AggregateClosure,
    AggregateLateEvent,
    AggregateMembership,
    AggregateSnapshot,
    AvailabilityMarker,
    EntityAggregateMembership,
    EntityAggregatePoint,
    KafkaConnection,
    ParsedLog,
    ProcessedKafkaRecord,
    Source,
    SourceInterruption,
)
from app.repositories.sqlalchemy.processing import SqlAlchemyProcessingRepository
from app.schemas.aggregates import AggregatePreviewRequest, CreateAggregateRequest


@pytest.fixture(scope="module", autouse=True)
def migrated():
    env = {**os.environ, "DATABASE_URL": os.environ["TEST_DATABASE_URL"]}
    env.pop("DATABASE_URL_FILE", None)
    subprocess.run([sys.executable, "-B", "-m", "alembic", "upgrade", "head"], env=env, check=True)


@pytest.fixture
def context():
    with pipeline_context(cluster_identity="event-time-test") as owned:
        yield owned


@contextmanager
def pipeline_context(*, cluster_identity):
    database = Database(os.environ["TEST_DATABASE_URL"])
    assert database.engine.url.database != "diploma_db"
    source_id, connection_id = uuid4(), uuid4()
    with database.session_factory.begin() as session:
        session.add(KafkaConnection(id=connection_id, name=str(connection_id), bootstrap_servers=["kafka:9092"], cluster_identity=cluster_identity))
        session.flush()
        session.add(Source(id=source_id, connection_id=connection_id, name=str(source_id), topic_name=str(source_id), is_enabled=True))
    try:
        with source_workspaces(database, source_id):
            yield database, PackagedEcsCatalog.load(), source_id, connection_id
    finally:
        with database.session_factory.begin() as session:
            aggregates = list(session.scalars(select(Aggregate).where(Aggregate.source_identity == source_id)))
            for aggregate in aggregates:
                delete_aggregate(session, aggregate.id)
            session.execute(delete(AvailabilityMarker).where(AvailabilityMarker.source_identity == source_id))
            session.execute(delete(ParsedLog).where(ParsedLog.source_id == source_id))
            session.execute(delete(ProcessedKafkaRecord).where(ProcessedKafkaRecord.source_id == source_id))
            session.execute(delete(SourceInterruption).where(SourceInterruption.source_identity == source_id))
            session.execute(delete(Source).where(Source.id == source_id))
            session.execute(delete(KafkaConnection).where(KafkaConnection.id == connection_id))
        database.dispose()


def write_event(context, timestamp, *, offset=0, diagnostics=None, value=2**60 + 1, event_id=None,
                generation="event-time-generation", partition=0, ecs=None):
    database, _, source_id, connection_id = context
    now = datetime.now(UTC)
    event_id = event_id or uuid4()
    with database.session_factory.begin() as session:
        record = ProcessedKafkaRecord(id=uuid4(), connection_id=connection_id,
            connection_identity=connection_id, kafka_topic_identity=generation,
            source_id=source_id, normalizer_id=None, kafka_topic=str(source_id), kafka_partition=partition,
            kafka_offset=offset, result_status="complete", backend_received_at=now, backend_processed_at=now)
        event = ParsedLog(id=event_id, source_id=source_id, connection_id=connection_id, normalizer_id=None,
            normalizer_version=1, normalizer_name="test", source_name="test", connection_name="test",
            kafka_topic=str(source_id), kafka_partition=partition, kafka_offset=offset,
            deduplication_key=str(event_id), fluent_bit_collected_at=now, backend_received_at=now,
            backend_processed_at=now, raw="synthetic", ecs_data={"@timestamp": timestamp,
                "network": {"bytes": value}, **(ecs or {})},
            normalization_status="complete", normalization_diagnostics=diagnostics or [])
        assert SqlAlchemyProcessingRepository(session).store_event(record, event)
    return event_id


def create(context, anchor, duration=300, *, auto_cleanup_enabled=False, where=None):
    database, catalog, source_id, _ = context
    body = AggregatePreviewRequest(source_id=source_id,
        aggregate_rule={"where": where, "features": [{"key": "n", "name": "Count", "op": "count"},
            {"key": "bytes", "name": "Bytes", "op": "sum", "field": "network.bytes"}]},
        schedule={"boundary": anchor, "timezone": "UTC", "duration_seconds": duration},
        window_start_utc=anchor, time_basis="event_time")
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        checked = api.validate(body)
        request = CreateAggregateRequest(**body.model_dump(), name="Event time", rule_hash=checked.rule_hash,
                                         auto_cleanup_enabled=auto_cleanup_enabled)
        api.preview(body, actor=UUID(int=1))
        card = api.create(request, UUID(int=1), str(uuid4()))
        api.aggregate_command(card.id, UUID(int=1), str(uuid4()), "start")
        return api.card(card.id), request


def turns(context, aggregate_id, count=15):
    database, catalog, _, _ = context
    for _ in range(count):
        with database.session_factory() as session:
            build_aggregate_service(session, catalog).advance(aggregate_id)


def archive(context, anchor):
    events = []
    for index in range(16):
        for second in range(1 + index % 3):
            at = anchor + timedelta(seconds=index * 10 + second)
            write_event(context, at.isoformat(), offset=len(events))
            events.append(at)
    card, _ = create(context, anchor, 10)
    turns(context, card.id, 60)
    return card, events


def test_entity_preview_and_closed_group_points_share_typed_membership(context):
    database, catalog, source_id, _ = context
    anchor = (datetime.now(UTC) - timedelta(seconds=40)).replace(microsecond=0)
    first = write_event(context, (anchor + timedelta(seconds=1)).isoformat(),
        offset=1, value=1, ecs={"user": {"name": "alice"}})
    second = write_event(context, (anchor + timedelta(seconds=2)).isoformat(),
        offset=2, value=3, ecs={"user": {"name": "alice"}})
    write_event(context, (anchor + timedelta(seconds=3)).isoformat(),
        offset=3, value=5, ecs={"user": {"name": "bob"}})
    write_event(context, (anchor + timedelta(seconds=4)).isoformat(),
        offset=4, value=0, ecs={"user": {"name": "filtered"}})
    write_event(context, (anchor + timedelta(seconds=5)).isoformat(),
        offset=5, value=7, ecs={"user": {"name": ["array"]}})
    write_event(context, (anchor + timedelta(seconds=6)).isoformat(),
        offset=6, value=7)
    rule = {"where": {"op": "gt", "field": "network.bytes", "value": 0},
        "features": [{"key": "n", "name": "Count", "op": "count"},
            {"key": "high", "name": "High", "op": "count", "where": {
                "op": "gt", "field": "network.bytes", "value": 2}}]}
    body = AggregatePreviewRequest(source_id=source_id, kind="entity", entity_field="user.name",
        aggregate_rule=rule, schedule={"boundary": anchor, "timezone": "UTC",
            "duration_seconds": 10}, window_start_utc=anchor, time_basis="event_time")
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        checked = api.validate(body)
        preview = api.preview(body)
        assert preview.entity_total == 2
        assert {item.value_json for item in preview.entities} == {'"alice"', '"bob"'}
        alice = next(item for item in preview.entities if item.value_json == '"alice"')
        selected = api.preview(body.model_copy(update={"entity_key": alice.entity_key}))
        assert selected.selected_entity.event_count == 2
        assert [f.value for f in selected.selected_entity.features] == [2, 1]
        assert selected.excluded_values.get("array") == 1
        assert selected.excluded_values.get("missing") == 1
        create_body = CreateAggregateRequest(**body.model_dump(), name="Entities",
            rule_hash=checked.rule_hash)
        api.preview(body, actor=UUID(int=1))
        card = api.create(create_body, UUID(int=1), str(uuid4()))
        api.aggregate_command(card.id, UUID(int=1), str(uuid4()), "start")
    turns(context, card.id, 12)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        values = api.entities(card.id, "", 50, 0)
        assert values["total"] == 2
        series = api.points(card.id, 50, 0, alice.entity_key)
        assert sum(item.state == "computed" for item in series["items"]) == 1
        point = api.point_at(card.id, 0, alice.entity_key)
        assert point.event_count == 2
        assert [f.value for f in point.features] == [2, 1]
        saved = session.get(EntityAggregatePoint, point.id)
        member_ids = set(session.scalars(select(EntityAggregateMembership.event_id).where(
            EntityAggregateMembership.closure_id == saved.closure_id,
            EntityAggregateMembership.entity_key == alice.entity_key)))
        assert member_ids == {first, second}


def test_entity_cleanup_counts_windows_and_clears_all_groups_together(context):
    database, catalog, source_id, _ = context
    anchor = (datetime.now(UTC) - timedelta(seconds=50)).replace(microsecond=0)
    for offset, (second, name) in enumerate(((1, "alice"), (2, "bob"),
                                              (11, "alice"), (12, "bob"),
                                              (13, "charlie")), 1):
        write_event(context, (anchor + timedelta(seconds=second)).isoformat(),
            offset=offset, value=offset, ecs={"user": {"name": name}})
    body = AggregatePreviewRequest(source_id=source_id, kind="entity", entity_field="user.name",
        aggregate_rule={"features": [{"key": "n", "name": "Count", "op": "count"}]},
        schedule={"boundary": anchor, "timezone": "UTC", "duration_seconds": 10},
        window_start_utc=anchor, time_basis="event_time")
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        digest = api.validate(body).rule_hash
        preview = api.preview(body)
        alice = next(value.entity_key for value in preview.entities if value.value_json == '"alice"')
        bob = next(value.entity_key for value in preview.entities if value.value_json == '"bob"')
        charlie = entity_key(source_id, "user.name", "string", '"charlie"')
        api.preview(body, actor=UUID(int=1))
        card = api.create(CreateAggregateRequest(**body.model_dump(), name="Cleanup groups",
            rule_hash=digest), UUID(int=1), str(uuid4()))
        api.aggregate_command(card.id, UUID(int=1), str(uuid4()), "start")
    turns(context, card.id, 20)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        assert sum(item.state == "computed" for item in api.points(card.id, 50, 0, alice)["items"]) == 2
        assert sum(item.state == "computed" for item in api.points(card.id, 50, 0, bob)["items"]) == 2
        plan = api.cleanup_preview(card.id, 1)
        assert plan.can_cleanup
        receipt = api.aggregate_command(card.id, UUID(int=1), "entity-cleanup", "cleanup", 1)
    turns(context, card.id, 12)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        assert api.cleanup_operation(card.id, receipt.cleanup_operation_id).status == "succeeded"
        charlie_series = api.points(card.id, 1, 0, charlie)
        assert charlie_series["total"] >= 2 and len(charlie_series["items"]) == 1
        assert charlie_series["items"][0].state == "computed"
        charlie_tail = api.points(card.id, 1, 1, charlie)["items"][0]
        assert charlie_tail.window_index == 0 and charlie_tail.state == "absent"
        assert charlie_tail.cleared_at and charlie_tail in api.points(
            card.id, 50, 0, charlie, hide_absent=True)["items"]
        with pytest.raises(DomainError) as absent:
            api.point_at(card.id, 0, charlie)
        assert absent.value.code == "entity_absent_in_window" and absent.value.status_code == 404
        for key in (alice, bob):
            series = api.points(card.id, 50, 0, key)
            assert [item.state for item in series["items"]].count("cleared") == 1
            assert [item.state for item in series["items"]].count("computed") == 1
            assert api.point_at(card.id, 1, key).event_count == 1
            cleared = next(item for item in series["items"] if item.state == "cleared")
            assert cleared.point_id is not None and cleared.point is None
            with pytest.raises(DomainError) as error:
                api.point_at(card.id, 0, key)
            assert error.value.code == "aggregate_point_cleared"
            assert error.value.details["point_id"] == str(cleared.point_id)
            with pytest.raises(DomainError) as by_uuid:
                api.point_by_id(card.id, cleared.point_id)
            assert by_uuid.value.details["point_id"] == str(cleared.point_id)
        rows = list(session.scalars(select(EntityAggregatePoint).where(
            EntityAggregatePoint.aggregate_id == card.id,
            EntityAggregatePoint.window_index == 0)))
        assert len(rows) == 2 and all(row.features is None for row in rows)


def test_entity_http_routes_filter_before_pagination_and_require_exact_key(context):
    from fastapi.testclient import TestClient

    from app.config import Settings
    from app.core.security import hash_password
    from app.detection.contracts import DetectionError
    from app.detector_composition import build_detector_service
    from app.main import create_app
    from app.models import User

    database, catalog, source_id, _ = context
    anchor = (datetime.now(UTC) - timedelta(seconds=30)).replace(microsecond=0)
    write_event(context, (anchor + timedelta(seconds=1)).isoformat(),
        value=1, ecs={"user": {"name": "alice"}})
    write_event(context, (anchor + timedelta(seconds=2)).isoformat(),
        offset=1, value=2, ecs={"user": {"name": "bob"}})
    body = AggregatePreviewRequest(source_id=source_id, kind="entity", entity_field="user.name",
        aggregate_rule={"features": [{"key": "n", "name": "Count", "op": "count"}]},
        schedule={"boundary": anchor, "timezone": "UTC", "duration_seconds": 10},
        window_start_utc=anchor, time_basis="event_time")
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        digest = api.validate(body).rule_hash
        api.preview(body, actor=UUID(int=1))
        card = api.create(CreateAggregateRequest(**body.model_dump(), name="HTTP entity",
            rule_hash=digest), UUID(int=1), str(uuid4()))
        api.aggregate_command(card.id, UUID(int=1), str(uuid4()), "start")
        with pytest.raises(DetectionError, match="detector_kind_mismatch"):
            build_detector_service(session, catalog).create(card.id, UUID(int=1), "Wrong kind")
    from app.services.implementations.aggregate_worker import AggregateWorker

    worker = AggregateWorker(database.session_factory, build_aggregate_service, catalog, Event())
    for _ in range(12):
        worker._advance(card.id)
    with database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(EntityAggregatePoint).where(
            EntityAggregatePoint.aggregate_id == card.id,
            EntityAggregatePoint.window_index == 0)) == 2
    username = "entity-admin-" + uuid4().hex
    with database.session_factory.begin() as session:
        session.add(User(username=username, display_name=username,
            password_hash=hash_password("synthetic-password"),
            role_id=UUID("00000000-0000-4000-8000-000000000001")))
    app = create_app(Settings(environment="test", database_url=os.environ["TEST_DATABASE_URL"]),
        database=database, ecs_catalog=catalog, start_consumers=False)
    base = f"/api/v1/aggregates/{card.id}"
    with TestClient(app) as client:
        assert client.get(base + "/entities").status_code == 401
        assert client.post("/api/v1/auth/local/login", json={"username": username,
            "password": "synthetic-password"}).status_code == 200
        csrf = {"X-CSRF-Token": client.get("/api/v1/auth/session").json()["csrf_token"]}
        assert client.get("/api/v1/aggregates?limit=1").json()["total"] == 1
        assert client.get("/api/v1/aggregates?kind=general&limit=1").json()["total"] == 0
        listing = client.get("/api/v1/aggregates?kind=entity&limit=1").json()
        assert listing["total"] == 1 and listing["items"][0]["id"] == str(card.id)
        value_page = client.get(base + "/entities?limit=1").json()
        assert value_page["total"] == 2
        keys = [value_page["items"][0]["entity_key"],
            client.get(base + "/entities?limit=1&offset=1").json()["items"][0]["entity_key"]]
        assert len(set(keys)) == 2
        assert client.get(base + "/points").status_code == 422
        assert client.get(base + "/points/by-index/0").status_code == 422
        assert client.post(base + "/historical-points", json={
            "window_start_utc": anchor.isoformat()}, headers=csrf).status_code == 422
        point_ids = set()
        for key in keys:
            series = client.get(base + "/points", params={"entity_key": key}).json()
            assert series["total"] >= 1
            point = next(item["point"] for item in series["items"] if item["state"] == "computed")
            assert point["entity_key"] == key
            point_ids.add(point["id"])
            assert client.get(base + f"/points/{point['id']}").json()["id"] == point["id"]
            assert client.get(base + "/points/by-index/0", params={"entity_key": key}).json()["id"] == point["id"]
            assert client.post(base + "/historical-points", json={
                "window_start_utc": anchor.isoformat()}, headers=csrf,
                params={"entity_key": key}).json()["id"] == point["id"]
        assert len(point_ids) == 2
        assert client.get(base + "/copy").json()["entity_field"] == "user.name"
        with database.session_factory() as session:
            build_aggregate_service(session, catalog).aggregate_command(
                card.id, UUID(int=1), "http-entity-cleanup", "cleanup", 0)
        turns(context, card.id, 12)
        for key in keys:
            cleared = next(row for row in client.get(base + "/points",
                params={"entity_key": key}).json()["items"] if row["state"] == "cleared")
            response = client.get(base + "/points/by-index/0", params={"entity_key": key})
            assert response.status_code == 410 and response.json()["details"]["point_id"] == cleared["point_id"]
            response = client.get(base + f"/points/{cleared['point_id']}")
            assert response.status_code == 410 and response.json()["details"]["point_id"] == cleared["point_id"]
        assert client.post("/api/v1/auth/logout", headers=csrf).status_code == 200


def test_entity_publish_failure_rolls_back_whole_group_set(context, monkeypatch):
    database, catalog, source_id, _ = context
    anchor = (datetime.now(UTC) - timedelta(seconds=30)).replace(microsecond=0)
    for offset, name in enumerate(("alice", "bob"), 1):
        write_event(context, (anchor + timedelta(seconds=offset)).isoformat(),
            offset=offset, value=offset, ecs={"user": {"name": name}})
    body = AggregatePreviewRequest(source_id=source_id, kind="entity", entity_field="user.name",
        aggregate_rule={"features": [{"key": "n", "name": "Count", "op": "count"}]},
        schedule={"boundary": anchor, "timezone": "UTC", "duration_seconds": 10},
        window_start_utc=anchor, time_basis="event_time")
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        digest = api.validate(body).rule_hash
        api.preview(body, actor=UUID(int=1))
        card = api.create(CreateAggregateRequest(**body.model_dump(), name="Atomic groups",
            rule_hash=digest), UUID(int=1), str(uuid4()))
        api.aggregate_command(card.id, UUID(int=1), str(uuid4()), "start")
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        original = api.repository.add_entity_points

        def fail_after_all_groups(*args):
            original(*args)
            raise RuntimeError("crash before entity commit")

        monkeypatch.setattr(api.repository, "add_entity_points", fail_after_all_groups)
        with pytest.raises(RuntimeError, match="crash before entity commit"):
            for _ in range(8):
                api.advance(card.id)
    with database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(EntityAggregatePoint).where(
            EntityAggregatePoint.aggregate_id == card.id)) == 0
        assert session.scalar(select(func.count()).select_from(AggregateClosure).where(
            AggregateClosure.aggregate_id == card.id)) == 0
    turns(context, card.id, 12)
    with database.session_factory() as session:
        rows = list(session.scalars(select(EntityAggregatePoint).where(
            EntityAggregatePoint.aggregate_id == card.id,
            EntityAggregatePoint.window_index == 0)))
        assert len(rows) == 2 and len({row.entity_key for row in rows}) == 2


def test_entity_scalar_types_and_two_aggregates_keep_distinct_points(context):
    database, catalog, source_id, _ = context
    anchor = (datetime.now(UTC) - timedelta(seconds=30)).replace(microsecond=0)
    for offset, value in enumerate(("1", 1, True), 1):
        write_event(context, (anchor + timedelta(seconds=offset)).isoformat(),
            offset=offset, value=offset, ecs={"user": {"name": value}})
    body = AggregatePreviewRequest(source_id=source_id, kind="entity", entity_field="user.name",
        aggregate_rule={"features": [{"key": "n", "name": "Count", "op": "count"}]},
        schedule={"boundary": anchor, "timezone": "UTC", "duration_seconds": 10},
        window_start_utc=anchor, time_basis="event_time")
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        digest = api.validate(body).rule_hash
        preview = api.preview(body)
        assert preview.entity_total == 3
        assert {value.value_type for value in preview.entities} == {"string", "number", "boolean"}
        keys = {value.entity_key for value in preview.entities}
        assert len(keys) == 3
        preview_page = api.preview(body, 1, 2)
        assert preview_page.entity_total == 3
        assert len(preview_page.entities) == 1
        assert preview_page.entities[0].entity_key in keys
        api.preview(body, actor=UUID(int=1))
        api.preview(body, actor=UUID(int=1))
        cards = [api.create(CreateAggregateRequest(**body.model_dump(), name=name,
            rule_hash=digest), UUID(int=1), str(uuid4())) for name in ("First", "Second")]
        for card in cards:
            api.aggregate_command(card.id, UUID(int=1), str(uuid4()), "start")
    for card in cards:
        turns(context, card.id, 12)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        point_ids = []
        for card in cards:
            values = api.entities(card.id, "", 50, 0)
            assert {row["entity_key"] for row in values["items"]} == keys
            paged_keys = {api.entities(card.id, "", 1, offset)["items"][0]["entity_key"]
                for offset in range(3)}
            assert paged_keys == keys
            current = {next(item.point.id for item in api.points(card.id, 50, 0, key)["items"]
                if item.state == "computed") for key in keys}
            assert len(current) == 3
            point_ids.append(current)
        assert point_ids[0].isdisjoint(point_ids[1])


def test_entity_long_values_close_without_btree_limit_or_truncation(context):
    database, catalog, source_id, _ = context
    anchor = (datetime.now(UTC) - timedelta(seconds=30)).replace(microsecond=0)
    values = ("x" * 8192 + "-alpha", "x" * 8192 + "-bravo")
    for offset, value in enumerate(values, 1):
        write_event(context, (anchor + timedelta(seconds=offset)).isoformat(),
            offset=offset, ecs={"user": {"name": value}})
    body = AggregatePreviewRequest(source_id=source_id, kind="entity", entity_field="user.name",
        aggregate_rule={"features": [{"key": "n", "name": "Count", "op": "count"}]},
        schedule={"boundary": anchor, "timezone": "UTC", "duration_seconds": 10},
        window_start_utc=anchor, time_basis="event_time")
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        digest = api.validate(body).rule_hash
        api.preview(body, actor=UUID(int=1))
        card = api.create(CreateAggregateRequest(**body.model_dump(), name="Long values",
            rule_hash=digest), UUID(int=1), str(uuid4()))
        api.aggregate_command(card.id, UUID(int=1), str(uuid4()), "start")
    turns(context, card.id, 12)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        found = api.entities(card.id, "", 50, 0)
        assert found["total"] == 2
        assert {row["value_json"] for row in found["items"]} == {
            json.dumps(value) for value in values}
        assert len({row["entity_key"] for row in found["items"]}) == 2
        for row in found["items"]:
            page = api.points(card.id, 10, 0, row["entity_key"])
            computed = [item for item in page["items"] if item.state == "computed"]
            assert len(computed) == 1 and computed[0].point.event_count == 1


def test_old_archive_last_window_exact_membership_and_late_smaller_uuid(context):
    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(days=3)).replace(microsecond=0)
    first = write_event(context, (anchor + timedelta(seconds=1)).isoformat(), event_id=UUID(int=100))
    write_event(context, (anchor + timedelta(seconds=601)).isoformat(), offset=1)
    card, _ = create(context, anchor)
    turns(context, card.id)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        history = [p for p in api.points(card.id, 50, 0)["items"] if p.origin == "initial_history"]
        assert [p.window_index for p in reversed(history)] == [0, 1, 2]
        assert history[-1].features[1].value == 2**60 + 1
        assert history[1].event_count == 0 and history[1].features[1].value is None
        before = history[-1].model_dump()
        closure_id = history[-1].id
        assert session.scalar(select(func.count()).select_from(AggregateMembership).where(AggregateMembership.closure_id == closure_id)) == 1
    late = write_event(context, (anchor + timedelta(seconds=2)).isoformat(), offset=2, event_id=UUID(int=1))
    turns(context, card.id, 12)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        assert api.point_at(card.id, 0).model_dump() == before
        ledger = list(session.scalars(select(AggregateLateEvent).where(AggregateLateEvent.closure_id == closure_id)))
        assert [r.event_id for r in ledger] == [late]
        assert first != late


@pytest.mark.parametrize("zone", ["UTC", "Asia/Yekaterinburg", "America/New_York"])
def test_canonical_snapshot_and_membership_ignore_database_timezone(context, zone):
    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(days=2)).replace(microsecond=0)
    event = write_event(context, (anchor + timedelta(seconds=1)).isoformat())
    with database.session_factory() as session:
        session.execute(select(func.set_config("TimeZone", zone, False)))
        session.commit()
    card, _ = create(context, anchor)
    turns(context, card.id, 6)
    with database.session_factory() as session:
        point = build_aggregate_service(session, catalog).point_at(card.id, 0)
        assert point.start_utc == anchor and point.end_utc == anchor + timedelta(seconds=300)
        assert point.event_count == 1 and point.features[1].value == 2**60 + 1
        assert session.scalar(select(AggregateMembership.event_id).where(AggregateMembership.closure_id == point.id)) == event


def test_pause_idempotent_replay_cleanup_and_no_recreation(context):
    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(days=2)).replace(microsecond=0)
    write_event(context, (anchor + timedelta(seconds=1)).isoformat())
    card, _ = create(context, anchor)
    turns(context, card.id)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        paused = api.aggregate_command(card.id, UUID(int=1), "pause", "pause")
        cursor = api.card(card.id).next_index
        api.aggregate_command(card.id, UUID(int=1), "unpause", "unpause")
        assert api.aggregate_command(card.id, UUID(int=1), "pause", "pause") == paused
        assert not api.card(card.id).paused and api.card(card.id).next_index == cursor
        plan = api.cleanup_preview(card.id, 0)
        assert plan.minimum_keep == 0 and plan.can_cleanup
        receipt = api.aggregate_command(card.id, UUID(int=1), "cleanup", "cleanup", 0)
        assert receipt.cleanup_operation_id
        assert api.aggregate_command(card.id, UUID(int=1), "cleanup", "cleanup", 0) == receipt
    turns(context, card.id, 12)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        assert api.cleanup_operation(card.id, receipt.cleanup_operation_id).status == "succeeded"
        with pytest.raises(DomainError) as error:
            api.point_at(card.id, 0)
        assert error.value.code == "aggregate_point_cleared"
        assert session.scalar(select(func.count()).select_from(AggregateMembership)) >= 1
        assert session.scalar(select(func.count()).select_from(AggregateSnapshot).where(AggregateSnapshot.closure_id.in_(
            select(AggregateClosure.origin_point_id).where(AggregateClosure.aggregate_id == card.id)))) == 0
    turns(context, card.id, 12)
    with database.session_factory() as session:
        assert not session.scalars(select(AggregateLateEvent).join(AggregateClosure,
            AggregateClosure.origin_point_id == AggregateLateEvent.closure_id).where(AggregateClosure.aggregate_id == card.id)).all()


def test_pause_fences_snapshot_computed_before_command(context, monkeypatch):
    from app.services.implementations.aggregate_snapshot import AggregateSnapshotService

    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(days=2)).replace(microsecond=0)
    write_event(context, (anchor + timedelta(seconds=1)).isoformat())
    card, _ = create(context, anchor)
    original = AggregateSnapshotService.build

    def paused_after_snapshot(*args, **kwargs):
        candidate = original(*args, **kwargs)
        with database.session_factory() as session:
            build_aggregate_service(session, catalog).aggregate_command(card.id, UUID(int=1), "race-pause", "pause")
        return candidate

    with monkeypatch.context() as patch:
        patch.setattr(AggregateSnapshotService, "build", paused_after_snapshot)
        turns(context, card.id, 2)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        assert api.card(card.id).paused
        assert api.repository.closure_at(card.schedule_id, 0) is None
        assert api.points(card.id, 50, 0)["total"] == 0
        api.aggregate_command(card.id, UUID(int=1), "race-unpause", "unpause")
    turns(context, card.id, 6)
    with database.session_factory() as session:
        assert build_aggregate_service(session, catalog).point_at(card.id, 0).event_count == 1


def test_unknown_closure_commit_keeps_one_payload_manifest_and_position(context, monkeypatch):
    from app.services.implementations.aggregate_snapshot import AggregateSnapshotService
    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(days=2)).replace(microsecond=0)
    write_event(context, (anchor + timedelta(seconds=1)).isoformat())
    card, _ = create(context, anchor)
    build, reads = AggregateSnapshotService.build, []
    def counted(*args, **kwargs):
        reads.append(1)
        return build(*args, **kwargs)
    monkeypatch.setattr(AggregateSnapshotService, "build", counted)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        commit, add = api.uow.commit, api.repository.add_event_point
        candidate = []

        def added(*args):
            add(*args)
            candidate.append(args[0].id)

        def unknown_commit():
            commit()
            if candidate:
                raise RuntimeError("synthetic acknowledgement loss")

        api.repository.add_event_point, api.uow.commit = added, unknown_commit
        api.advance(card.id)  # discovery precedes this history turn
        resolved = api.advance(card.id)
        assert resolved["state"] == "closed" and resolved["point_id"] == candidate[0]
        assert resolved["calculation_status"] == "computed" and reads == [1]
    turns(context, card.id, 12)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        points = api.points(card.id, 50, 0)
        assert points["total"] == 1 and points["items"][0].id == candidate[0]
        assert api.card(card.id).next_index == card.next_index
        assert session.scalar(select(func.count()).select_from(AggregateMembership).where(
            AggregateMembership.closure_id == candidate[0])) == 1


def test_failed_cleanup_holds_fence_and_retry_reuses_boundary(context, monkeypatch):
    from app.repositories.sqlalchemy.aggregate_cleanup import SqlAlchemyAggregateCleanupQueries

    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(days=2)).replace(microsecond=0)
    write_event(context, (anchor + timedelta(seconds=1)).isoformat())
    card, _ = create(context, anchor)
    turns(context, card.id)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        accepted = api.aggregate_command(card.id, UUID(int=1), "failed-cleanup", "cleanup", 0)
        before = api.cleanup_operation(card.id, accepted.cleanup_operation_id)

    def failure(*args):
        raise RuntimeError("synthetic physical delete failure")

    with monkeypatch.context() as patch:
        patch.setattr(SqlAlchemyAggregateCleanupQueries, "compact_point", failure)
        with pytest.raises(RuntimeError, match="synthetic physical delete failure"):
            turns(context, card.id, 1)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        failed = api.cleanup_operation(card.id, accepted.cleanup_operation_id)
        assert failed.status == "failed"
        with pytest.raises(DomainError) as error:
            api.aggregate_command(card.id, UUID(int=1), "blocked-pause", "pause")
        assert error.value.code == "cleanup_in_progress"
        assert api.aggregate_command(card.id, UUID(int=1), "failed-cleanup", "cleanup", 0) == accepted
        retry = api.aggregate_command(card.id, UUID(int=1), "retry-cleanup", "cleanup_retry",
            operation_id=accepted.cleanup_operation_id)
        assert retry.cleanup_operation_id == accepted.cleanup_operation_id
        assert api.cleanup_operation(card.id, retry.cleanup_operation_id).reference_tail == before.reference_tail
    turns(context, card.id, 8)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        assert api.cleanup_operation(card.id, retry.cleanup_operation_id).status == "succeeded"
        assert api.card(card.id).active_cleanup_id is None


@pytest.mark.parametrize("action", ["pause", "cleanup"])
def test_unknown_command_commit_replays_confirmed_receipt_without_new_action(context, action):
    from psycopg import OperationalError
    from sqlalchemy.exc import DBAPIError

    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(days=2)).replace(microsecond=0)
    write_event(context, (anchor + timedelta(seconds=1)).isoformat())
    card, _ = create(context, anchor)
    turns(context, card.id)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        commit = api.uow.commit

        def unknown_commit():
            commit()
            raise DBAPIError(None, None, OperationalError("synthetic acknowledgement loss"))

        api.uow.commit = unknown_commit
        with pytest.raises(DomainError) as error:
            api.aggregate_command(card.id, UUID(int=1), "unknown", action, 0 if action == "cleanup" else None)
        assert error.value.code == "aggregate_command_unconfirmed" and error.value.status_code == 503
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        receipt = api.aggregate_command(card.id, UUID(int=1), "unknown", action, 0 if action == "cleanup" else None)
        if action == "pause":
            api.aggregate_command(card.id, UUID(int=1), "opposite", "unpause")
        else:
            turns(context, card.id, 8)
            assert api.cleanup_operation(card.id, receipt.cleanup_operation_id).status == "succeeded"
        assert api.aggregate_command(card.id, UUID(int=1), "unknown", action, 0 if action == "cleanup" else None) == receipt
        assert not api.card(card.id).paused and api.card(card.id).active_cleanup_id is None


def test_paused_prepared_start_survives_takeover_without_reauthorizing_stopped_model(context):
    from app.adapters.detector_lock import DetectorSessionLock
    from app.detector_composition import build_detector_service

    database, catalog, _, _ = context
    card, _ = archive(context, (datetime.now(UTC) - timedelta(days=1)).replace(microsecond=0))
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    try:
        pid = lock.acquire()
        assert pid is not None
        with database.session_factory() as session:
            owner = build_detector_service(session, catalog).acquire_owner(uuid4(), pid)
            service = build_detector_service(session, catalog, owner)
            identity = service.create(card.id, UUID(int=1), "Pending warmup",
                config={"sample_size": 8, "output_after": 8, "trees": 20})
            stopped = service.create(card.id, UUID(int=1), "Stopped neighbour")
            service.stop(stopped)
            service.start(identity)
            service.begin_start(identity)
            assert service.prepare_warmup(identity)["state"] == "prepared"
            before = service.state(identity)["detector"]
            aggregates = build_aggregate_service(session, catalog)
            aggregates.aggregate_command(card.id, UUID(int=1), "takeover-pause", "pause")
            successor = service.acquire_owner(uuid4(), pid)
            resumed = build_detector_service(session, catalog, successor)
            resumed.recover(identity)
            after = resumed.state(identity)["detector"]
            assert after == before and after["execution_state"] == "starting"
            future = datetime.now(UTC) + timedelta(seconds=60)
            aggregates.repository.now = lambda: future
            aggregates.aggregate_command(card.id, UUID(int=1), "takeover-unpause", "unpause")
            assert any(r["reason"] == "aggregate_resume" for r in resumed.state(identity)["recovery"])
            assert resumed.state(stopped)["detector"]["execution_state"] == "stopped"
            assert resumed.prepare_warmup(identity)["attempt_id"] == before["active_attempt_id"]
    finally:
        lock.close()


def test_http_commands_permissions_strict_keep_and_same_key_replay(context):
    from fastapi.testclient import TestClient

    from app.config import Settings
    from app.core.security import hash_password
    from app.main import create_app
    from app.models import User

    database, catalog, _, _ = context
    card, _ = create(context, datetime.now(UTC) - timedelta(days=1))
    names = [uuid4().hex, uuid4().hex]
    with database.session_factory.begin() as session:
        for username, role in zip(names, (1, 2)):
            session.add(User(username=username, display_name=username, password_hash=hash_password("synthetic-password"),
                role_id=UUID(f"00000000-0000-4000-8000-{role:012d}")))
    app = create_app(Settings(environment="test", database_url=os.environ["TEST_DATABASE_URL"]),
        database=database, ecs_catalog=catalog, start_consumers=False)
    base = f"/api/v1/aggregates/{card.id}"
    with TestClient(app) as client:
        assert client.get(base + "/points/cleanup-preview?keep_last=0").status_code == 401
        for username in names:
            assert client.post("/api/v1/auth/local/login", json={"username": username, "password": "synthetic-password"}).status_code == 200
            csrf = {"X-CSRF-Token": client.get("/api/v1/auth/session").json()["csrf_token"], "Idempotency-Key": uuid4().hex}
            if username == names[1]:
                for route in ("/points/cleanup-preview?keep_last=0", f"/points/{uuid4()}", f"/cleanup-operations/{uuid4()}"):
                    assert client.get(base + route).status_code == 403
                for route, body in (("/pause", None), ("/unpause", None), ("/points/cleanup", {"keep_last": 0}),
                                    (f"/cleanup-operations/{uuid4()}/retry", None)):
                    assert client.post(base + route, json=body, headers=csrf).status_code == 403
            else:
                assert client.post(base + "/pause", headers={"Idempotency-Key": "no-csrf"}).status_code == 403
                for invalid in ("-1", "1.0", "true", "9223372036854775808", "1e2"):
                    assert client.get(base + "/points/cleanup-preview", params={"keep_last": invalid}).status_code == 422
                for invalid in (True, False, -1, 1.0, "1", None, 9223372036854775808):
                    assert client.post(base + "/points/cleanup", json={"keep_last": invalid}, headers=csrf).status_code == 422
                assert client.get(base + "/points/cleanup-preview?keep_last=000").json()["minimum_keep"] == 0
                paused = client.post(base + "/pause", headers=csrf)
                assert paused.status_code == 200
                assert client.post(base + "/unpause", headers=csrf).status_code == 200
                assert client.post(base + "/pause", headers=csrf).json() == paused.json()
                assert client.get(base).json()["paused"] is False
                accepted = client.post(base + "/points/cleanup", json={"keep_last": 9223372036854775807}, headers=csrf)
                assert accepted.status_code == 202 and accepted.json()["cleanup_operation_id"]
                assert client.post(base + "/points/cleanup", json={"keep_last": 9223372036854775807}, headers=csrf).json() == accepted.json()
                operation_id = accepted.json()["cleanup_operation_id"]
                assert client.get(base + f"/cleanup-operations/{operation_id}").json()["planned_delete"] == 0
                assert client.post(base + "/points/cleanup", json={"keep_last": 0}, headers=csrf).status_code == 409
            assert client.post("/api/v1/auth/logout", headers=csrf).status_code == 200


@pytest.mark.parametrize("accelerated", [False, True])
def test_both_warmups_use_canonical_history_and_preserve_prepared_inputs(context, accelerated):
    from app.adapters.detector_lock import DetectorSessionLock
    from app.detector_composition import build_detector_service

    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(days=1)).replace(microsecond=0)
    card, events = archive(context, anchor)
    # This retained raw row must never appear in overlap or ordinary training.
    write_event(context, (anchor + timedelta(seconds=101)).isoformat(), offset=len(events), value=10**15)
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    try:
        pid = lock.acquire()
        assert pid is not None
        with database.session_factory() as session:
            initial = build_detector_service(session, catalog)
            owner = initial.acquire_owner(uuid4(), pid)
            service = build_detector_service(session, catalog, owner)
            detector = service.create(card.id, UUID(int=1), "Canonical",
                config={"sample_size": 8, "output_after": 8, "trees": 20},
                accelerated=accelerated, step=5 if accelerated else None)
            service.stop(detector)
            pending = build_aggregate_service(session, catalog).cleanup_preview(card.id, 0)
            assert pending.minimum_keep > 0 and not pending.can_cleanup
            assert pending.blockers[0].reason == "planned_warmup"
            service.start(detector)
            service.begin_start(detector)
            result = service.prepare_warmup(detector)
            assert result["state"] == "prepared", result
            attempt = service.repository.attempt(result["attempt_id"])
            assert len(attempt["inputs"]) == 16
            assert all(item["basis"] == "event_time" for item in attempt["inputs"])
            assert attempt["plan"]["evaluation_start_index"] == card.online_start_index
            before = attempt["inputs_hash"]
            service.stop(detector)
            api = build_aggregate_service(session, catalog)
            assert api.cleanup_preview(card.id, 0).minimum_keep == 0
            api.aggregate_command(card.id, UUID(int=1), "prepared-input-pause", "pause")
            accepted = api.aggregate_command(card.id, UUID(int=1), "prepared-input-cleanup", "cleanup", 0)
            turns(context, card.id, 40)
            assert api.cleanup_operation(card.id, accepted.cleanup_operation_id).status == "succeeded"
            assert api.points(card.id, 50, 0)["total"] == 0
            api.aggregate_command(card.id, UUID(int=1), "prepared-input-unpause", "unpause")
            service.start(detector)
            service.begin_start(detector)
            assert service.prepare_warmup(detector)["attempt_id"] == attempt["id"]
            assert service.repository.attempt(attempt["id"])["inputs_hash"] == before
    finally:
        lock.close()


@pytest.mark.parametrize("mutation", ["delete_before", "ecs_before", "diagnostics_before", "delete_during", "add_during"])
def test_overlap_verifies_exact_membership_and_reads_one_snapshot(context, mutation):
    from app.adapters.detector_lock import DetectorSessionLock
    from app.detection.history import plan_windows
    from app.detector_composition import build_detector_service

    database, catalog, source_id, _ = context
    anchor = (datetime.now(UTC) - timedelta(days=1)).replace(microsecond=0)
    card, events = archive(context, anchor)
    if mutation.endswith("before"):
        with database.session_factory.begin() as session:
            row = session.scalar(select(ParsedLog).where(ParsedLog.source_id == source_id)
                .order_by(ParsedLog.kafka_offset.desc()).limit(1))
            if mutation == "delete_before":
                session.delete(row)
            elif mutation == "ecs_before":
                row.ecs_data = {**row.ecs_data, "network": {"bytes": 2**60 + 2}}
            else:
                row.normalization_diagnostics = [{"code": "synthetic_changed_diagnostic"}]
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    try:
        pid = lock.acquire()
        assert pid is not None
        with database.session_factory() as session:
            owner = build_detector_service(session, catalog).acquire_owner(uuid4(), pid)
            service = build_detector_service(session, catalog, owner)
            detector = service.create(card.id, UUID(int=1), "Exact overlap",
                config={"sample_size": 8, "output_after": 8, "trees": 20}, accelerated=True, step=5)
            original = service.history.aggregates.overlap_statistics
            changed = []

            def mutate_after_first_read(*args):
                result = original(*args)
                if not changed:
                    if mutation == "delete_during":
                        with database.session_factory.begin() as other:
                            other.execute(delete(ParsedLog).where(ParsedLog.source_id == source_id))
                    elif mutation == "add_during":
                        write_event(context, (anchor + timedelta(seconds=101)).isoformat(), offset=len(events))
                    changed.append(True)
                return result

            service.history.aggregates.overlap_statistics = mutate_after_first_read
            service.start(detector)
            service.begin_start(detector)
            result = service.prepare_warmup(detector)
            attempt = service.repository.attempt(result["attempt_id"])
            if mutation.endswith("before"):
                assert result["state"] == "waiting" and result["reason"] == "warmup_membership_source_unavailable"
                assert attempt["inputs"] == [] and service.state(detector)["detector"]["checkpoint"] is None
            else:
                assert result["state"] == "prepared", result
                counts = [sum(left <= at < right for at in events) for left, right in plan_windows(attempt["plan"])]
                assert [i["event_count"] for i in attempt["inputs"]] == counts
                assert [i["features"][0]["value"] for i in attempt["inputs"]] == counts
                assert [i["features"][1]["value"] for i in attempt["inputs"]] == [n*(2**60+1) for n in counts]
    finally:
        lock.close()


@pytest.mark.parametrize("accelerated,num_windows", [(False, 8), (True, 15)])
def test_history_check_and_preparation_use_same_manual_archive(context, accelerated, num_windows):
    from app.adapters.detector_lock import DetectorSessionLock
    from app.detector_composition import build_detector_service
    from app.schemas.detectors import DetectorHistoryRequest

    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(days=2)).replace(microsecond=0)
    card, _ = archive(context, anchor)
    body = DetectorHistoryRequest(aggregate_id=card.id, accelerated=accelerated,
        step_seconds=5 if accelerated else None, config={"sample_size": 4, "output_after": 4},
        history_mode="manual", history_start_utc=anchor + timedelta(seconds=5),
        history_end_utc=anchor + timedelta(seconds=125), evaluation_mode="custom",
        evaluation_start_utc=anchor + timedelta(seconds=121))
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    try:
        pid = lock.acquire()
        assert pid is not None
        with database.session_factory() as session:
            owner = build_detector_service(session, catalog).acquire_owner(uuid4(), pid)
            service = build_detector_service(session, catalog, owner)
            checked = service.public_history_check(body)
            assert checked.status == "suitable" and checked.coverage_ok and checked.reason is None
            assert checked.checked.start_utc == body.history_start_utc
            assert checked.checked.end_utc == body.history_end_utc
            assert checked.planned.start_utc == anchor + timedelta(seconds=40)
            assert checked.planned.end_utc == anchor + timedelta(seconds=120)
            assert checked.first_evaluation_start_utc == anchor + timedelta(seconds=130)
            assert checked.required_windows == num_windows
            assert checked.available[0].start_utc == body.history_start_utc
            assert checked.available[0].end_utc == body.history_end_utc
            actor = uuid4()
            detector = service.command("create", actor, "create", payload={
                **body.model_dump(mode="json"), "name": "Exact archive"})["detector_id"]
            service.command("start", actor, "start", detector)
            service.begin_start(detector)
            result = service.prepare_warmup(detector)
            assert result["state"] == "prepared", result
            plan = result["plan"]
            assert plan["first_start"] == checked.planned.start_utc.isoformat()
            assert plan["cutoff"] == checked.planned.end_utc.isoformat()
            assert plan["count"] == num_windows and plan["evaluation_start_index"] == 13
            assert [closure["window_index"] for closure in plan["base_closures"]] == list(range(4, 12))
    finally:
        lock.close()


def test_history_check_distinguishes_constancy_feature_quality_and_coverage(context):
    from app.detector_composition import build_detector_service
    from app.schemas.detectors import DetectorHistoryRequest

    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(days=2)).replace(microsecond=0)
    for i in range(12):
        if i != 9:
            write_event(context, (anchor + timedelta(seconds=10 * i + 1)).isoformat(),
                offset=i, value=1 if i < 4 else "invalid" if i == 11 else i)
    card, _ = create(context, anchor, 10)
    turns(context, card.id, 60)

    def check(first, last):
        request = DetectorHistoryRequest(aggregate_id=card.id, config={"sample_size": 2, "output_after": 2},
            include_empty_windows=True,
            history_mode="manual", history_start_utc=anchor + timedelta(seconds=first),
            history_end_utc=anchor + timedelta(seconds=last))
        with database.session_factory() as session:
            return build_detector_service(session, catalog).public_history_check(request)

    result = check(0, 40)
    assert result.coverage_ok and result.reason.code == "constant_history"
    assert check(40, 80).status == "suitable"
    assert check(60, 100).status == "suitable"
    result = check(80, 120)
    assert result.coverage_ok and result.reason.code == "history_quality"
    assert result.affected_feature == "bytes" and result.affected_window.start_utc == anchor + timedelta(seconds=110)
    too_short = check(1, 40)
    assert not too_short.coverage_ok and too_short.reason.code == "warmup_period_insufficient"


@pytest.mark.parametrize("allow_empty_incomplete", [False, True])
def test_history_check_does_not_treat_filtered_out_events_as_empty_snapshot(context, allow_empty_incomplete):
    from app.detector_composition import build_detector_service
    from app.schemas.detectors import DetectorHistoryRequest

    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(days=2)).replace(microsecond=0)
    for index, value in [(0, 15), (2, 1), (3, 42)]:
        write_event(context, (anchor + timedelta(seconds=index * 10 + 1)).isoformat(),
                    offset=index, value=value)
    card, _ = create(context, anchor, 10, where={"op": "gt", "field": "network.bytes", "value": 10})
    turns(context, card.id, 25)
    body = DetectorHistoryRequest(aggregate_id=card.id, config={"sample_size": 2, "output_after": 2},
        include_empty_windows=True, allow_empty_incomplete=allow_empty_incomplete,
        history_mode="manual", history_start_utc=anchor, history_end_utc=anchor + timedelta(seconds=40))
    with database.session_factory() as session:
        aggregates = build_aggregate_service(session, catalog)
        empty, filtered = (aggregates.point_at(card.id, index) for index in (1, 2))
        assert empty.event_count == filtered.event_count == 0
        assert empty.evidence_refs["membership_count"] == 0
        assert filtered.evidence_refs["membership_count"] == 1
        assert empty.features[1].value is filtered.features[1].value is None
        result = build_detector_service(session, catalog).public_history_check(body)
        assert result.status == "suitable" and result.coverage_ok and result.zeroed_windows == 2
        excluded_empty = build_detector_service(session, catalog).public_history_check(
            body.model_copy(update={"include_empty_windows": False}))
        assert excluded_empty.reason.code == "empty_window_excluded"
        assert excluded_empty.affected_window.start_utc == empty.start_utc
        assert any(window.start_utc == filtered.start_utc for window in excluded_empty.selected)


@pytest.mark.parametrize("accelerated", [False, True])
def test_confirmed_empty_input_is_zero_only_for_detector(context, accelerated):
    from app.adapters.detector_lock import DetectorSessionLock
    from app.detection.protection import prepared_boundary
    from app.detector_composition import build_detector_service
    from app.schemas.detectors import DetectorHistoryRequest

    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(days=2)).replace(microsecond=0)
    for index in (0, 1, 2, 5, 6, 7):
        write_event(context, (anchor + timedelta(seconds=index * 10 + 1)).isoformat(),
                    offset=index, value=index + 1)
    card, _ = create(context, anchor, 10)
    turns(context, card.id, 45)
    body = DetectorHistoryRequest(aggregate_id=card.id, config={"sample_size": 4, "output_after": 4},
        include_empty_windows=True,
        accelerated=accelerated, step_seconds=5 if accelerated else None, history_mode="manual",
        history_start_utc=anchor, history_end_utc=anchor + timedelta(seconds=80))
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    try:
        pid = lock.acquire()
        assert pid is not None
        with database.session_factory() as session:
            owner = build_detector_service(session, catalog).acquire_owner(uuid4(), pid)
            detectors = build_detector_service(session, catalog, owner)
            assert detectors.public_history_check(body).status == "suitable"
            actor = uuid4()
            identity = detectors.command("create", actor, "create", payload={
                **body.model_dump(mode="json"), "name": "Confirmed empty window"})["detector_id"]
            detectors.command("start", actor, "start", identity)
            detectors.begin_start(identity)
            result = detectors.prepare_warmup(identity)
            assert result["state"] == "prepared", result
            attempt = detectors.repository.attempt(result["attempt_id"])
            empty = [item for item in attempt["inputs"] if item["evidence"]["membership_count"] == 0]
            assert empty and all(item["exact"] == [0, 0] for item in empty)
            assert all(item["features"][1]["value"] is None for item in empty)
            assert all(item["features"][1]["reason"] == "no_values" for item in empty)
            saved = detectors.repository.read_context(identity)
            assert prepared_boundary(saved["detector"], saved["schedule"], attempt, lambda: None) == 8
            point = build_aggregate_service(session, catalog).point_at(card.id, 3)
            assert point.features[1].value is None and point.features[1].reason == "no_values"
    finally:
        lock.close()


@pytest.mark.parametrize("accelerated", [False, True])
def test_gapped_history_keeps_the_preview_selection_and_exact_dependencies(context, accelerated):
    from app.adapters.detector_lock import DetectorSessionLock
    from app.detection.history import plan_windows
    from app.detection.protection import prepared_boundary
    from app.detector_composition import build_detector_service
    from app.schemas.detectors import DetectorHistoryRequest

    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(days=2)).replace(microsecond=0)
    for index in (*range(6), *range(10, 16)):
        write_event(context, (anchor + timedelta(seconds=10 * index + 5)).isoformat(),
                    offset=index, value=index + 1)
    card, _ = create(context, anchor, 10)
    turns(context, card.id, 65)
    body = DetectorHistoryRequest(aggregate_id=card.id, config={"sample_size": 4, "output_after": 4},
        accelerated=accelerated, step_seconds=5 if accelerated else None, history_mode="manual",
        history_start_utc=anchor, history_end_utc=anchor + timedelta(seconds=160))
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    try:
        pid = lock.acquire()
        assert pid is not None
        with database.session_factory() as session:
            owner = build_detector_service(session, catalog).acquire_owner(uuid4(), pid)
            service = build_detector_service(session, catalog, owner)
            strict = service.public_history_check(body)
            assert strict.status == "unsuitable" and strict.reason.code == "empty_window_excluded"

            gapped = body.model_copy(update={"allow_warmup_gaps": True})
            preview = service.public_history_check(gapped)
            assert preview.status == "suitable", preview
            assert preview.eligible_windows >= preview.required_windows == 8
            assert any(item.reason.code == "empty_window_excluded" for item in preview.exclusions)
            assert len(preview.available) == 1  # Computed empty points exist in the history.
            assert any(left.end_utc < right.start_utc for left, right in zip(preview.selected, preview.selected[1:]))
            automatic = gapped.model_copy(update={"history_mode": "automatic", "history_start_utc": None,
                                                "history_end_utc": None})
            assert service.public_history_check(automatic).selected == preview.selected
            if accelerated:
                recent = gapped.model_copy(update={"history_start_utc": anchor + timedelta(seconds=100)})
                short = service.public_history_check(recent)
                assert short.eligible_windows >= short.required_windows
                assert short.reason.code == "insufficient_actual_coverage"
                assert short.eligible_coverage_seconds == 60 < short.required_coverage_seconds == 80
                assert preview.eligible_coverage_seconds == 80 and preview.eligible_windows > 8

            actor = uuid4()
            identity = service.command("create", actor, "create-gapped", payload={
                **gapped.model_dump(mode="json"), "name": "Gapped warmup"})["detector_id"]
            service.command("start", actor, "start-gapped", identity)
            service.begin_start(identity)
            result = service.prepare_warmup(identity)
            assert result["state"] == "prepared", result
            assert list(plan_windows(result["plan"])) == [(w.start_utc, w.end_utc) for w in preview.selected]
            assert result["plan"]["evaluation_start_index"] == 16
            attempt = service.repository.attempt(result["attempt_id"])
            saved = service.repository.read_context(identity)
            assert prepared_boundary(saved["detector"], saved["schedule"], attempt, lambda: None) == 16
            assert {row["window_index"] for row in result["plan"]["base_closures"]}.isdisjoint({7, 8})
        with database.session_factory() as session:
            service = build_detector_service(session, catalog, owner)
            assert service.prepare_warmup(identity)["attempt_id"] == result["attempt_id"]
            assert service.public_card(identity).allow_warmup_gaps is True
    finally:
        lock.close()


@pytest.mark.parametrize("allow_warmup_gaps", [False, True])
def test_history_check_reserves_nothing_and_start_checks_cleaned_payload_again(context, allow_warmup_gaps):
    from app.adapters.detector_lock import DetectorSessionLock
    from app.detector_composition import build_detector_service
    from app.schemas.detectors import DetectorHistoryRequest

    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(days=2)).replace(microsecond=0)
    card, _ = archive(context, anchor)
    actor = uuid4()
    body = DetectorHistoryRequest(aggregate_id=card.id, config={"sample_size": 4, "output_after": 4},
        history_mode="manual", history_start_utc=anchor, history_end_utc=anchor + timedelta(seconds=80),
        allow_warmup_gaps=allow_warmup_gaps)
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    try:
        pid = lock.acquire()
        assert pid is not None
        with database.session_factory() as session:
            owner = build_detector_service(session, catalog).acquire_owner(uuid4(), pid)
            detectors = build_detector_service(session, catalog, owner)
            assert detectors.public_history_check(body).status == "suitable"
            aggregates = build_aggregate_service(session, catalog)
            aggregates.aggregate_command(card.id, actor, "pause", "pause")
            cleanup = aggregates.aggregate_command(card.id, actor, "cleanup", "cleanup", 0)
            turns(context, card.id, 40)
            assert aggregates.cleanup_operation(card.id, cleanup.cleanup_operation_id).status == "succeeded"
            aggregates.aggregate_command(card.id, actor, "unpause", "unpause")
            detector = detectors.command("create", actor, "create", payload={
                **body.model_dump(mode="json"), "name": "Cleaned archive"})["detector_id"]
            detectors.command("start", actor, "start", detector)
            detectors.begin_start(detector)
            reason = "insufficient_history" if allow_warmup_gaps else "warmup_history_cleaned"
            assert detectors.prepare_warmup(detector)["reason"] == reason
            state = detectors.public_card(detector)
            assert state.execution_state == "failed"
            assert state.reason.code == ("history_insufficient" if allow_warmup_gaps else reason)
            assert state.history_start_utc == body.history_start_utc and state.warmup is None
            checked = detectors.public_history_check(body)
            assert checked.reason.code == state.reason.code
            assert not checked.coverage_ok and checked.available == []
            assert checked.selected == []
            assert checked.exclusions and checked.exclusions[0].reason.code == "warmup_history_cleaned"
    finally:
        lock.close()


def test_gapped_start_waits_for_unfinished_history_and_preserves_the_start_request(context):
    from app.adapters.detector_lock import DetectorSessionLock
    from app.detector_composition import build_detector_service
    from app.schemas.detectors import DetectorHistoryRequest

    database, catalog, _, _ = context
    now = datetime.now(UTC).replace(microsecond=0)
    anchor = now - timedelta(days=2)
    card, _ = archive(context, anchor)
    body = DetectorHistoryRequest(aggregate_id=card.id, config={"sample_size": 4, "output_after": 4},
        history_mode="manual", history_start_utc=anchor, history_end_utc=now + timedelta(minutes=1),
        allow_warmup_gaps=True)
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    try:
        pid = lock.acquire()
        assert pid is not None
        with database.session_factory() as session:
            owner = build_detector_service(session, catalog).acquire_owner(uuid4(), pid)
            service = build_detector_service(session, catalog, owner)
            checked = service.public_history_check(body)
            assert checked.reason.code == "warmup_history_pending" and checked.affected_window
            actor = uuid4()
            identity = service.command("create", actor, "create-wait", payload={
                **body.model_dump(mode="json"), "name": "Waiting for a running calculation"})["detector_id"]
            start = service.command("start", actor, "start-wait", identity)
            service.begin_start(identity)
            assert service.prepare_warmup(identity) == {"state": "waiting", "reason": "warmup_history_pending"}
            waiting = service.public_card(identity)
            assert waiting.execution_state == "starting" and waiting.model_state == "waiting"
            assert waiting.start_request_id == start["start_request_id"]
            assert waiting.reason.code == checked.reason.code
            assert service.prepare_warmup(identity)["state"] == "waiting"
            assert service.public_card(identity).revision == waiting.revision
    finally:
        lock.close()


def test_automatic_history_growth_preserves_incompatible_custom_evaluation_time(context):
    from app.adapters.detector_lock import DetectorSessionLock
    from app.detector_composition import build_detector_service
    from app.schemas.detectors import DetectorHistoryRequest

    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(days=2)).replace(microsecond=0)
    duration = 600

    def add_windows(indices):
        for index in indices:
            event_time = anchor + timedelta(seconds=duration * index + 1)
            write_event(context, event_time.isoformat(), offset=index, value=index + 1)

    add_windows(range(8))
    card, _ = create(context, anchor, duration)
    turns(context, card.id, 40)
    chosen = anchor + timedelta(seconds=duration * 8)
    body = DetectorHistoryRequest(aggregate_id=card.id, config={"sample_size": 4, "output_after": 4},
        evaluation_mode="custom", evaluation_start_utc=chosen)
    actor = uuid4()
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    try:
        pid = lock.acquire()
        assert pid is not None
        with database.session_factory() as session:
            owner = build_detector_service(session, catalog).acquire_owner(uuid4(), pid)
            api = build_detector_service(session, catalog, owner)
            original = api.public_history_check(body)
            assert original.status == "suitable" and original.evaluation_reason is None
            assert original.first_evaluation_start_utc == chosen
            detector = api.command("create", actor, "create", payload={
                **body.model_dump(mode="json"), "name": "Custom date"})["detector_id"]

            add_windows(range(8, 16))
            turns(context, card.id, 60)
            changed = api.public_history_check(body)
            assert changed.status == "suitable"
            assert changed.planned.end_utc == anchor + timedelta(seconds=duration * 16)
            assert changed.evaluation_reason.code == "evaluation_before_warmup"
            assert changed.first_evaluation_start_utc is None

            api.command("start", actor, "start", detector)
            api.begin_start(detector)
            assert api.prepare_warmup(detector)["reason"] == "evaluation_before_warmup"
            current = api.public_card(detector)
            assert current.evaluation_start_utc == chosen
            assert current.first_evaluation_start_utc is None
            assert current.reason.code == "evaluation_before_warmup"
    finally:
        lock.close()


@pytest.mark.parametrize("factor", ["MAX_EVENTS", "MAX_SNAPSHOT_BYTES"])
@pytest.mark.parametrize("entity", [False, True])
def test_overlap_retains_its_own_input_limits(context, monkeypatch, factor, entity):
    from app.aggregation.event_time import EventTimeBudgetError, OperationBudget
    from app.aggregation.rules import AggregateRule, compile_rule
    from app.repositories.sqlalchemy import aggregate_overlap

    database, catalog, source_id, _ = context
    start = datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=5)
    for i in range(2):
        write_event(context, (start + timedelta(seconds=i)).isoformat(), offset=i,
                    ecs={"user": {"name": "sample"}})
    body = AggregatePreviewRequest(source_id=source_id,
        kind="entity" if entity else "general", entity_field="user.name" if entity else None,
        aggregate_rule={"features": [{"key": "n", "name": "Events", "op": "count"}]},
        schedule={"boundary": start, "timezone": "UTC", "duration_seconds": 10},
        window_start_utc=start, time_basis="event_time")
    with database.session_factory() as session:
        service = build_aggregate_service(session, catalog)
        request = CreateAggregateRequest(**body.model_dump(), name="Warmup",
                                         rule_hash=service.validate(body).rule_hash)
        service.preview(body, actor=UUID(int=1))
        card = service.create(request, UUID(int=1), str(uuid4()))
        service.aggregate_command(card.id, UUID(int=1), str(uuid4()), "start")
    turns(context, card.id, 10)
    write_event(context, start.isoformat(), offset=2, ecs={"user": {"name": "late"}})
    assert aggregate_overlap.MAX_EVENTS == 100_000
    assert aggregate_overlap.MAX_SNAPSHOT_BYTES == 64 * 1024**2
    with database.session_factory() as session:
        service = build_aggregate_service(session, catalog)
        compiled = compile_rule(AggregateRule.model_validate(body.aggregate_rule), catalog,
                                service.budget_limits)
        args = (card.schedule_id, start, start + timedelta(seconds=10), [0], compiled)
        if entity:
            query = service.repository.entity_overlap_inputs
            args += ("user.name",)
        else:
            query = service.repository.overlap_statistics
        with service.uow.read_snapshot():
            monkeypatch.setattr(aggregate_overlap, "MAX_EVENTS", 2)
            query(*args, OperationBudget(10))
            monkeypatch.setattr(aggregate_overlap, factor, 1)
            with pytest.raises(EventTimeBudgetError) as error:
                query(*args, OperationBudget(10))
            assert error.value.factor == "overlap_input_bytes"
