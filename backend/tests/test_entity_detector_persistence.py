"""Atomic per-entity cursor and result persistence on real canonical windows."""

from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import func, select, update
from test_entity_aggregate_pipeline import context, create_entity, migrated, turns, write_event

from app.aggregate_composition import build_aggregate_service
from app.aggregation.event_time import OperationBudget
from app.aggregation.rules import AggregateRule, compile_rule
from app.detection.contracts import AdaptedModelConfig, digest
from app.detection.entity import EntityState
from app.detection.execution import ExecutionOwner
from app.detection.replay import CheckpointRef
from app.models import Aggregate, AggregateClosure, Detector
from app.repositories.sqlalchemy.detectors import SqlAlchemyDetectorRepository

__all__ = ["context", "migrated"]


def create_detector(database, aggregate_id, at, *, mode="fixed", body=None):
    config = asdict(AdaptedModelConfig(dimensions=2, trees=10,
        sample_size=16, output_after=16, adaptation_mode=mode))
    body = body or {}
    detector_id = uuid4()
    with database.session_factory.begin() as session:
        aggregate = session.get(Aggregate, aggregate_id)
        session.add(Detector(id=detector_id, aggregate_id=aggregate_id, name="entity persistence",
            created_by=UUID(int=1), created_at=at, updated_at=at,
            config=config, config_hash=digest(config), feature_keys=["n.current", "n.initial"],
            feature_names=["Count current", "Count initial"], rule_hash=aggregate.rule_hash,
            state="ready", revision=0, accelerated=False, accelerated_used=False,
            step_seconds=10, evaluation_mode="after_warmup", evaluation_start_index=0,
            execution_state="running", kind="entity", history_k=3,
            checkpoint={"body": body, "sha256": digest(body)}, include_time_of_day=False))
        session.flush()
        SqlAlchemyDetectorRepository(session)._initialize_replay(session.get(Detector, detector_id))
    return detector_id


def test_working_context_preserves_identity_without_reading_forest(context):
    database = context[0]
    anchor = (datetime.now(UTC) - timedelta(seconds=55)).replace(microsecond=0)
    write_event(context, (anchor + timedelta(seconds=1)).isoformat(),
                offset=0, ecs={"user": {"name": "alice"}})
    aggregate = create_entity(context, anchor)
    body = {"runtime": {"format": 1}, "affine": {"scale": ["1.0", "0.5"]}, "mapper": {"forest": [1]}}
    for mode in ("adaptive", "fixed"):
        identity = create_detector(database, aggregate.id, anchor, mode=mode, body=body)
        with database.session_factory() as session:
            repository = SqlAlchemyDetectorRepository(session)
            expected = repository.read_context(identity)
            if mode == "adaptive":
                del expected["detector"]["last_consumed_projection"]
                del expected["detector"]["last_evaluated_projection"]
                expected["detector"]["checkpoint"] = CheckpointRef(digest(body), body["runtime"], body["affine"])
            for operation in (repository.read_context, repository.lock_context):
                current = operation(identity, working=True)
                assert current.pop("now") >= expected["now"]
                assert current == {key: value for key, value in expected.items() if key != "now"}
            if mode == "adaptive":
                # Direct writes to the projection cannot override the envelope.
                session.execute(update(Detector).where(Detector.id == identity)
                    .values(checkpoint_header={"checksum": "stale"}, revision=Detector.revision + 1))
                assert repository.read_context(identity, working=True)["detector"] == {
                    **expected["detector"], "revision": expected["detector"]["revision"] + 1}
                revised = {**body, "affine": {"scale": ["1.0", "0.75"]}}
                session.execute(update(Detector).where(Detector.id == identity)
                    .values(checkpoint={"body": revised, "sha256": digest(revised)}, revision=Detector.revision + 1))
                changed = repository.read_context(identity, working=True)["detector"]["checkpoint"]
                assert changed == CheckpointRef(digest(revised), body["runtime"], revised["affine"])
                session.rollback()
                assert repository.read_context(identity, working=True)["detector"] == expected["detector"]


def transition(database, detector_id, aggregate_id, index, point, *, complete):
    with database.session_factory.begin() as session:
        repository = SqlAlchemyDetectorRepository(session)
        repository.check_owner = lambda _owner: None
        current = repository.read_context(detector_id)
        current["replay_checksum"] = repository.replay_head(detector_id).checksum
        current["ownership"] = ExecutionOwner(UUID(int=5), 1, 1)
        current["replay_input"] = ["0", "0"]
        window = repository.entity_window(current["schedule"]["id"], index)
        assert window is not None
        outcome = None
        state = None
        if point is not None:
            state = EntityState(point["entity_key"]).to_dict()
            outcome = {"kind": "evaluated", "reason": None,
                "data": {"start": window["start_utc"].isoformat(),
                         "end": window["end_utc"].isoformat(),
                         "actual_started_at": window["end_utc"].isoformat(),
                         "actual_completed_at": window["end_utc"].isoformat(),
                         "features": point["features"], "result": {"grade": 0}}}
        else:
            window["skip_reason"] = "entity_absent"
        repository.save_entity_transition(current, window, point, None, state,
                                          outcome, None, complete_window=complete)
        return (repository.last_result(detector_id, index),
                repository.public_result(detector_id, index))


def test_entity_cursor_state_and_empty_window_survive_restart(context):
    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(seconds=55)).replace(microsecond=0)
    write_event(context, (anchor + timedelta(seconds=1)).isoformat(),
                offset=0, ecs={"user": {"name": "alice"}})
    write_event(context, (anchor + timedelta(seconds=2)).isoformat(),
                offset=1, ecs={"user": {"name": "bob"}})
    # A later canonical member makes the intervening window a real empty
    # closure in initial history instead of an intentional archive gap.
    write_event(context, (anchor + timedelta(seconds=21)).isoformat(),
                offset=2, ecs={"user": {"name": "alice"}})
    aggregate = create_entity(context, anchor)
    turns(context, aggregate.id, 25)
    detector_id = create_detector(database, aggregate.id, anchor)

    with database.session_factory() as session:
        repository = SqlAlchemyDetectorRepository(session)
        schedule_id = session.get(Aggregate, aggregate.id).schedule_id
        window = repository.entity_window(schedule_id, 0)
        assert window["point_kind"] == "entity_window"
        assert window["id"] == window["origin_point_id"]
        assert window["evidence_refs"] is not None
        points = repository.entity_points(aggregate.id, 0)
        assert len(points) == 2
        assert points == repository.entity_points_range(aggregate.id, 0, 0)
        assert repository.entity_points(aggregate.id, 0, points[0]["entity_key"]) == points[1:]
        assert len(repository.entity_windows(schedule_id, 0, 1)) == 2
        cleanup = build_aggregate_service(session, catalog).repository
        eligible = session.scalar(select(func.count()).select_from(AggregateClosure).where(
            AggregateClosure.aggregate_id == aggregate.id,
            AggregateClosure.payload_state == "present",
            AggregateClosure.calculation_status == "computed"))
        assert cleanup.cleanup_count(aggregate.id) == eligible
        empty_closure = session.scalar(select(AggregateClosure).where(
            AggregateClosure.aggregate_id == aggregate.id,
            AggregateClosure.window_index == 1))
        assert empty_closure is not None
        batch = cleanup.cleanup_batch(aggregate.id, {
            "start_utc": empty_closure.start_utc.isoformat(),
            "origin_point_id": str(empty_closure.origin_point_id)}, OperationBudget(1000))
        assert empty_closure.origin_point_id in {row.origin_point_id for row in batch}

    first, second = points
    result, public = transition(database, detector_id, aggregate.id, 0, first, complete=False)
    assert result["point"]["entity_key"] == first["entity_key"]
    assert "evidence_refs" not in result["window"]
    assert public["index"] == 0 and public["kind"] == "evaluated"
    with database.session_factory() as session:
        repository = SqlAlchemyDetectorRepository(session)
        state = repository.entity_state(detector_id, first["entity_key"])
        assert state["state"]["entity_key"] == first["entity_key"]
        assert state["last_outcome"]["point"]["id"] == str(first["id"])
        current = repository.read_context(detector_id)["detector"]
        assert current["consumed_index"] == 0
        assert current["consumed_entity_key"] == first["entity_key"]

    transition(database, detector_id, aggregate.id, 0, second, complete=True)
    with database.session_factory() as session:
        repository = SqlAlchemyDetectorRepository(session)
        current = repository.read_context(detector_id)["detector"]
        assert current["consumed_index"] == 0 and current["consumed_entity_key"] is None
        assert repository.public_result(detector_id, 0, evaluated=True)["kind"] == "evaluated"
        items, total = repository.entity_states_page(detector_id, limit=1, offset=0)
        assert total == 2 and len(items) == 1 and items[0]["last_outcome"]
        assert repository.entity_points(aggregate.id, 1) == []

    result, public = transition(database, detector_id, aggregate.id, 1, None, complete=True)
    assert result["outcome"]["reason"] == "entity_absent"
    assert public["kind"] == "skipped" and public["reason"] == "entity_absent"
    with database.session_factory() as session:
        current = SqlAlchemyDetectorRepository(session).read_context(detector_id)["detector"]
        assert current["consumed_index"] == 1 and current["consumed_entity_key"] is None


def test_entity_overlap_uses_only_saved_canonical_membership(context):
    database, catalog, _, _ = context
    anchor = (datetime.now(UTC) - timedelta(seconds=55)).replace(microsecond=0)
    expected = {
        write_event(context, (anchor + timedelta(seconds=6)).isoformat(),
            offset=0, ecs={"user": {"name": "alice"}}),
        write_event(context, (anchor + timedelta(seconds=11)).isoformat(),
            offset=1, ecs={"user": {"name": "alice"}}),
        write_event(context, (anchor + timedelta(seconds=12)).isoformat(),
            offset=2, ecs={"user": {"name": "bob"}}),
    }
    aggregate = create_entity(context, anchor)
    turns(context, aggregate.id, 25)
    late = write_event(context, (anchor + timedelta(seconds=7)).isoformat(),
        offset=3, ecs={"user": {"name": "alice"}})
    with database.session_factory() as session:
        service = build_aggregate_service(session, catalog)
        stored = session.get(Aggregate, aggregate.id)
        compiled = compile_rule(AggregateRule.model_validate(stored.rule), catalog)
        items, closure_ids, completeness, reasons = service.repository.entity_overlap_inputs(
            stored.schedule_id, anchor + timedelta(seconds=5),
            anchor + timedelta(seconds=15), [0, 1], compiled, "user.name",
            OperationBudget(20))
        assert len(closure_ids) == 2
        assert completeness in {"complete", "unknown", "interrupted"}
        assert isinstance(reasons, list)
        assert len(items) == 2
        assert {item["value_json"]: item["event_count"] for item in items} == {
            '"alice"': 2, '"bob"': 1}
        assert {event_id for item in items
                for event_id in item["evidence_refs"]["membership_event_ids"]} == {
                    str(event_id) for event_id in expected}
        assert all(item["evidence_refs"]["membership_count"] == item["event_count"]
                   and item["evidence_refs"]["base_closures"] == [
                       str(identity) for identity in closure_ids]
                   for item in items)
        assert str(late) not in {event_id for item in items
            for event_id in item["evidence_refs"]["membership_event_ids"]}
