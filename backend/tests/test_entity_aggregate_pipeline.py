"""Causal PostgreSQL regressions for the grouped event-time path."""

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from event_time_fixtures import delete_aggregate, source_workspaces
from sqlalchemy import delete, func, select
from test_event_time_pipeline import context, migrated, turns, write_event

from app.aggregate_composition import build_aggregate_service
from app.models import (
    AggregateLateEvent,
    EntityAggregateMembership,
    EntityAggregatePoint,
    KafkaOperationalEvent,
    ParsedLog,
    ProcessedKafkaRecord,
    Source,
)
from app.schemas.aggregates import AggregatePreviewRequest, CreateAggregateRequest

__all__ = ["context", "migrated"]


def create_entity(context, anchor, *, name="Grouped regression"):
    database, catalog, source_id, _ = context
    body = AggregatePreviewRequest(source_id=source_id, kind="entity", entity_field="user.name",
        aggregate_rule={"features": [{"key": "n", "name": "Count", "op": "count"}]},
        schedule={"boundary": anchor, "timezone": "UTC", "duration_seconds": 10},
        window_start_utc=anchor, time_basis="event_time")
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        digest = api.validate(body).rule_hash
        api.preview(body, actor=UUID(int=1))
        card = api.create(CreateAggregateRequest(**body.model_dump(), name=name,
            rule_hash=digest), UUID(int=1), str(uuid4()))
        api.aggregate_command(card.id, UUID(int=1), str(uuid4()), "start")
        return api.card(card.id)


@pytest.mark.parametrize("kind", ["general", "entity"])
def test_explicit_start_survives_restart_and_pause(context, kind, monkeypatch):
    database, catalog, source, _ = context
    anchor = (datetime.now(UTC) - timedelta(minutes=3)).replace(microsecond=0)
    actor = UUID(int=1)
    for i in range(3):
        write_event(context, (anchor + timedelta(seconds=i * 10 + 1)).isoformat(),
                    offset=i, ecs={"user": {"name": "alice"}})
    body = AggregatePreviewRequest(source_id=source, kind=kind,
        entity_field="user.name" if kind == "entity" else None,
        aggregate_rule={"features": [{"key": "n", "name": "Count", "op": "count"}]},
        schedule={"boundary": anchor, "timezone": "UTC", "duration_seconds": 10},
        window_start_utc=anchor, time_basis="event_time")
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        digest = api.validate(body).rule_hash
        api.preview(body, actor=actor)
        card = api.create(CreateAggregateRequest(**body.model_dump(), name="Start",
            rule_hash=digest), actor, uuid4().hex)
        assert not card.started and not card.paused and card.id not in api.due()
        assert api.advance(card.id)["state"] == "not_started"
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        assert card.id not in api.due()
        assert api.advance(card.id)["state"] == "not_started"
        assert api.card(card.id).next_index == card.next_index
        assert api.repository.closure_at(card.schedule_id, 0) is None
        receipt = api.aggregate_command(card.id, actor, uuid4().hex, "cleanup", 0)
        original = api.repository.schedule
        reached = []

        def barrier(identity, lock=False):
            if lock and not reached:
                reached.append(identity)
                with database.session_factory() as other:
                    concurrent = build_aggregate_service(other, catalog)
                    assert concurrent.advance(card.id)["state"] == "succeeded"
            return original(identity, lock)

        with monkeypatch.context() as patch:
            patch.setattr(api.repository, "schedule", barrier)
            assert api.advance(card.id)["state"] == "not_started"
        assert reached == [card.schedule_id]
        assert api.cleanup_operation(card.id, receipt.cleanup_operation_id).status == "succeeded"
        from types import SimpleNamespace

        from app.services.implementations.aggregate_attempts import AggregateAttemptService
        from app.services.implementations.aggregate_execution import execution_allowed

        blocked = api.card(card.id)
        definition = api.repository.get(card.id)
        schedule = original(card.schedule_id)
        assert not execution_allowed(definition, schedule)
        attempt = SimpleNamespace(hard_budget_seconds=blocked.execution_policy.hard_budget_seconds,
            execution_generation=schedule.execution_generation, origin="online",
            window_index=schedule.next_index)
        assert not AggregateAttemptService(api.repository, api.uow, None).matches(
            definition, schedule, attempt, None)
        assert not blocked.started and blocked.current_attempt is None
        assert blocked.next_index == card.next_index and card.id not in api.due()
        assert api.repository.closure_at(card.schedule_id, 0) is None
        key = uuid4().hex
        receipt = api.aggregate_command(card.id, actor, key, "start")
        assert api.aggregate_command(card.id, actor, key, "start") == receipt
        assert card.id in api.due()
        api.aggregate_command(card.id, actor, uuid4().hex, "pause")
        assert card.id not in api.due()
        # A paused schedule may scan for late records, but never publishes a window.
        api.advance(card.id)
        assert api.card(card.id).paused and api.card(card.id).next_index == card.next_index
        assert api.repository.closure_at(card.schedule_id, 0) is None
        api.aggregate_command(card.id, actor, uuid4().hex, "unpause")
    turns(context, card.id, 24)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        closures = [api.repository.closure_at(card.schedule_id, i) for i in range(3)]
        assert len({point.origin_point_id for point in closures}) == 3


def value_key(context, aggregate_id, value):
    database, catalog, _, _ = context
    with database.session_factory() as session:
        values = build_aggregate_service(session, catalog).entities(aggregate_id, value, 50, 0)
        return next(row["entity_key"] for row in values["items"] if row["value_json"] == f'"{value}"')


def test_late_event_and_empty_window_leave_entity_point_and_membership_unchanged(context):
    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(seconds=50)).replace(microsecond=0)
    first = write_event(context, (anchor + timedelta(seconds=1)).isoformat(),
        offset=0, ecs={"user": {"name": "alice"}})
    write_event(context, (anchor + timedelta(seconds=21)).isoformat(),
        offset=1, ecs={"user": {"name": "bob"}})
    card = create_entity(context, anchor)
    turns(context, card.id, 20)
    alice = value_key(context, card.id, "alice")
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        before = api.point_at(card.id, 0, alice).model_dump()
        series = api.points(card.id, 10, 0, alice)
        assert series["total"] >= 3
        assert next(row for row in series["items"] if row.window_index == 1).state == "absent"
        point = session.get(EntityAggregatePoint, before["id"])
        assert {row.event_id for row in session.scalars(select(EntityAggregateMembership).where(
            EntityAggregateMembership.closure_id == point.closure_id,
            EntityAggregateMembership.entity_key == alice))} == {first}
    late = write_event(context, (anchor + timedelta(seconds=2)).isoformat(),
        offset=2, ecs={"user": {"name": "alice"}})
    turns(context, card.id, 12)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        assert api.point_at(card.id, 0, alice).model_dump() == before
        assert session.scalar(select(func.count()).select_from(EntityAggregateMembership).where(
            EntityAggregateMembership.entity_key == alice)) == 1
        assert late in set(session.scalars(select(AggregateLateEvent.event_id).where(
            AggregateLateEvent.closure_id == point.closure_id)))


def test_pause_restart_and_unknown_commit_publish_each_group_once(context):
    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(seconds=35)).replace(microsecond=0)
    events = {write_event(context, (anchor + timedelta(seconds=index)).isoformat(),
        offset=index, ecs={"user": {"name": name}})
        for index, name in ((1, "alice"), (2, "bob"))}
    card = create_entity(context, anchor)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        api.aggregate_command(card.id, UUID(int=1), "pause-groups", "pause")
    turns(context, card.id, 6)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        assert api.card(card.id).paused
        assert api.points(card.id, 10, 0, "missing")["total"] == 0
        api.aggregate_command(card.id, UUID(int=1), "resume-groups", "unpause")
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        commit, add = api.uow.commit, api.repository.add_entity_points
        published = []

        def capture(*args):
            published.append({point.entity_key for point in args[0]})
            return add(*args)

        def unknown_commit():
            commit()
            if published:
                raise RuntimeError("synthetic commit acknowledgement loss")

        api.repository.add_entity_points = capture
        api.uow.commit = unknown_commit
        for _ in range(12):
            result = api.advance(card.id)
            if published:
                break
        else:
            raise AssertionError("the grouped window was not published")
        assert result["state"] == "closed" and result["calculation_status"] == "computed"
        assert len(published) == 1 and len(published[0]) == 2
    turns(context, card.id, 10)  # New service sessions simulate worker restart.
    with database.session_factory() as session:
        points = list(session.scalars(select(EntityAggregatePoint).where(
            EntityAggregatePoint.aggregate_id == card.id,
            EntityAggregatePoint.window_index == 0)))
        assert len(points) == 2 and len({point.entity_key for point in points}) == 2
        members = list(session.scalars(select(EntityAggregateMembership).where(
            EntityAggregateMembership.closure_id == points[0].closure_id)))
        assert {row.event_id for row in members} == events
        assert len(members) == 2
        assert {point.event_count for point in points} == {1}


def test_more_than_one_value_page_is_source_scoped(context):
    database, catalog, _, connection_id = context
    anchor = (datetime.now(UTC) - timedelta(seconds=30)).replace(microsecond=0)
    other_source = uuid4()
    with database.session_factory.begin() as session:
        session.add(Source(id=other_source, connection_id=connection_id,
            name=str(other_source), topic_name=str(other_source), is_enabled=True))
    second = (database, catalog, other_source, connection_id)
    other_card = None
    try:
        for offset in range(53):
            write_event(context, (anchor + timedelta(seconds=1)).isoformat(),
                offset=offset, ecs={"user": {"name": f"value-{offset:02}"}})
        write_event(second, (anchor + timedelta(seconds=1)).isoformat(),
            offset=0, generation="other-source-generation",
            ecs={"user": {"name": "value-00"}})
        first_card = create_entity(context, anchor, name="First source")
        with source_workspaces(database, other_source):
            other_card = create_entity(second, anchor, name="Other source")
            turns(context, first_card.id, 12)
            turns(second, other_card.id, 12)
        with database.session_factory() as session:
            api = build_aggregate_service(session, catalog)
            pages = [api.entities(first_card.id, "", 20, offset) for offset in (0, 20, 40)]
            assert [len(page["items"]) for page in pages] == [20, 20, 13]
            assert all(page["total"] == 53 for page in pages)
            keys = {row["entity_key"] for page in pages for row in page["items"]}
            assert len(keys) == 53
            other = api.entities(other_card.id, "", 20, 0)
            assert other["total"] == 1 and other["items"][0]["value_json"] == '"value-00"'
            assert other["items"][0]["entity_key"] not in keys
            assert len([row for row in api.points(first_card.id, 10, 0,
                next(iter(keys)))["items"] if row.state == "computed"]) == 1
    finally:
        with database.session_factory.begin() as session:
            if other_card is not None:
                delete_aggregate(session, other_card.id)
            session.execute(delete(ParsedLog).where(ParsedLog.source_id == other_source))
            session.execute(delete(ProcessedKafkaRecord).where(
                ProcessedKafkaRecord.source_id == other_source))
            session.execute(delete(Source).where(Source.id == other_source))


def test_incomplete_empty_window_is_an_absent_group_with_quality(context):
    database, catalog, source_id, connection_id = context
    anchor = (datetime.now(UTC) - timedelta(seconds=40)).replace(microsecond=0)
    write_event(context, (anchor + timedelta(seconds=1)).isoformat(),
        offset=0, ecs={"user": {"name": "alice"}})
    write_event(context, (anchor + timedelta(seconds=21)).isoformat(),
        offset=5, ecs={"user": {"name": "bob"}})
    gap_id = uuid4()
    try:
        with database.session_factory.begin() as session:
            session.add(KafkaOperationalEvent(id=gap_id, kind="retention_gap",
                reason_code="retention_gap", source_id=source_id, source_identity=source_id,
                source_name="test", connection_id=connection_id,
                connection_identity=connection_id, connection_name="test",
                cluster_identity="event-time-test", topic_name=str(source_id),
                old_topic_identity="event-time-generation", kafka_partition=0,
                offset_start=1, offset_end=4, detected_at=datetime.now(UTC)))
        card = create_entity(context, anchor)
        turns(context, card.id, 20)
        alice = value_key(context, card.id, "alice")
        with database.session_factory() as session:
            api = build_aggregate_service(session, catalog)
            row = next(item for item in api.points(card.id, 10, 0, alice)["items"]
                if item.window_index == 1)
            assert row.state == "absent" and row.completeness == "unknown"
            assert row in api.points(card.id, 10, 0, alice, hide_absent=True)["items"]
            assert row.completeness_reason is not None
            assert api.point_at(card.id, 0, alice).event_count == 1
    finally:
        with database.session_factory.begin() as session:
            session.execute(delete(KafkaOperationalEvent).where(KafkaOperationalEvent.id == gap_id))


def test_budget_expiry_closes_one_whole_uncomputed_entity_window(context, monkeypatch):
    from test_aggregate_execution_budget import controlled_budget

    from app.services.implementations.aggregate_snapshot import AggregateSnapshotService

    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(seconds=35)).replace(microsecond=0)
    for offset, name in enumerate(("alice", "bob")):
        write_event(context, (anchor + timedelta(seconds=offset + 1)).isoformat(),
            offset=offset, ecs={"user": {"name": name}})
    card = create_entity(context, anchor)
    clock = controlled_budget(monkeypatch)
    build = AggregateSnapshotService.build
    observed = []

    def expire(*args, **kwargs):
        candidate = build(*args, **kwargs)
        observed.append(candidate)
        clock[0] += 30.01
        args[-1].check()
        return candidate

    monkeypatch.setattr(AggregateSnapshotService, "build", expire)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        reference = datetime.now(UTC)
        api.repository.execution_now = lambda: reference + timedelta(seconds=clock[0] - 100)
        for _ in range(10):
            result = api.advance(card.id)
            if result.get("calculation_status") == "uncomputed":
                break
        else:
            raise AssertionError("the grouped window did not reach the deadline")
    assert len(observed) == 1 and len(observed[0]["entities"]) == 2
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        assert session.scalar(select(func.count()).select_from(EntityAggregatePoint).where(
            EntityAggregatePoint.aggregate_id == card.id)) == 0
        row = next(item for item in api.points(card.id, 10, 0, "selected-key")["items"]
            if item.window_index == 0)
        assert row.state == "uncomputed" and row.point_id is None
        assert row in api.points(card.id, 10, 0, "selected-key", hide_absent=True)["items"]
        assert row.calculation_reason == "execution_budget_exceeded"
