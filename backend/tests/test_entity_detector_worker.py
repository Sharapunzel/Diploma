"""Entity worker resumes its saved two-phase plan and canonical cursor."""

import os
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

from sqlalchemy import select
from test_entity_aggregate_pipeline import context, migrated

from app.adapters.detector_lock import DetectorSessionLock
from app.aggregate_composition import build_aggregate_service
from app.aggregation.entities import entity_key
from app.aggregation.event_time import OperationBudget
from app.detection.contracts import digest
from app.detector_composition import build_detector_service
from app.models import (
    Aggregate,
    AggregateClosure,
    AggregateEntity,
    AggregateSchedule,
    Detector,
    DetectorOutcome,
    EntityAggregatePoint,
    Finding,
    WorkingWindowPoint,
)
from app.repositories.sqlalchemy.detectors import SqlAlchemyDetectorRepository
from app.schemas.detectors import DetectorHistoryRequest

__all__ = ["context", "migrated"]


class FixedCandidate:
    def process(self, values):
        return {"score": 4.5, "grade": 1, "confidence": 0.875,
            "ml_input": [float(value) for value in values],
            "expected": [0.0] * len(values), "expected_origin": "preceding_median",
            "attribution": [1.0 / len(values)] * len(values),
            "attribution_origin": "aws_rcf"}


class FixedModels:
    """Keep worker persistence and ordering real without starting a JVM."""

    def __init__(self):
        self.trained_rows = []
        self.restores = 0

    def warmup(self, config, keys, rule_hash, rows):
        from checkpoint_fixtures import checkpoint_body

        from app.detection.checkpoint import seal_checkpoint
        from app.detection.contracts import validate_persisted_config
        from app.detection.numeric import Affine

        self.trained_rows = [list(row) for row in rows]
        affine = Affine.fit([[Decimal(value) for value in row] for row in rows])
        body = checkpoint_body({"config": config, "feature_keys": keys, "rule_hash": rule_hash},
                               validate_persisted_config(config))
        body["affine"] = {"algorithm": "min_range_decimal_float32_v1",
            "center": [str(value) for value in affine.center],
            "scale": [str(value) for value in affine.scale]}
        body["history"] = [{"exact": body["affine"]["center"], "ml": [0.] * len(keys)}]
        return seal_checkpoint(body)

    def restore(self, _checkpoint, _config, _keys, _rule_hash):
        self.restores += 1
        return FixedCandidate()


def add_window(session, aggregate_id, schedule_id, anchor, keys, index, names,
               *, completeness="complete", duration=10, online=7, general=False):
    """Write a saved canonical window; no live event reaggregation is involved."""
    start = anchor + timedelta(seconds=index * duration)
    end = start + timedelta(seconds=duration)
    closure_id = uuid4()
    count = len(names)
    session.add(WorkingWindowPoint(id=closure_id, schedule_id=schedule_id,
        window_index=index, start_utc=start, end_utc=end, scheduled_at=end,
        actual_started_at=end, actual_completed_at=end, event_count=count,
        event_time_min=start + timedelta(seconds=1) if count else None,
        event_time_max=start + timedelta(seconds=2) if count else None,
        completeness=completeness, completeness_reason=f"synthetic_{completeness}",
        evidence_refs={"membership_count": count, "origin": "test"},
        time_basis="event_time", features=[{"key": "bytes", "value": index % 7 + 1,
            "reason": None, "valid_count": 1, "invalid_count": 0}] if general else []))
    session.add(AggregateClosure(origin_point_id=closure_id,
        aggregate_id=aggregate_id, schedule_id=schedule_id,
        source_identity=keys["source_id"], window_index=index,
        start_utc=start, end_utc=end, time_basis="event_time",
        origin="initial_history" if index < online else "online",
        snapshot_reference_at=end, closed_at=end, close_not_before_at=end,
        payload_state="present", point_kind="working" if general else "entity_window"))
    points = {}
    if general:
        return closure_id, points
    for position, name in enumerate(names):
        point_id = uuid4()
        points[name] = point_id
        session.add(EntityAggregatePoint(id=point_id, closure_id=closure_id,
            aggregate_id=aggregate_id, window_index=index, entity_key=keys[name],
            value_type="string", value_json=f'"{name}"', event_count=1,
            event_time_min=start + timedelta(seconds=1),
            event_time_max=start + timedelta(seconds=2),
            features=[{"key": "bytes", "value": (position + 1) * 10 + index,
                       "reason": None, "valid_count": 1, "invalid_count": 0}]))
    return closure_id, points


def synthetic_history(context):
    database, catalog, source_id, _ = context
    anchor = (datetime.now(UTC) - timedelta(seconds=600)).replace(microsecond=0)
    schedule_id, aggregate_id = uuid4(), uuid4()
    names = ("alice", "bob", "charlie", "dana")
    keys = {name: entity_key(source_id, "user.name", "string", f'"{name}"') for name in names}
    keys["source_id"] = source_id
    rule = {"features": [{"key": "bytes", "name": "Bytes", "op": "sum", "field": "network.bytes"}]}
    with database.session_factory.begin() as session:
        session.add(AggregateSchedule(id=schedule_id, source_identity=source_id,
            anchor_utc=anchor, duration_seconds=10, next_index=7,
            semantic_basis="event_time", bootstrap_at=anchor, online_start_index=0))
        session.flush()
        aggregate = Aggregate(id=aggregate_id, schedule_id=schedule_id,
            name="Worker entity history", source_identity=source_id,
            source_name="Synthetic ECS source", source_type="kafka", rule=rule,
            rule_hash=digest(rule), original_boundary=anchor.isoformat(), timezone="UTC",
            created_at=anchor, created_by=UUID(int=1), state="active",
            request_key=uuid4().hex, request_hash=digest({"entity": str(aggregate_id)}),
            semantic_basis="event_time", execution_mode="current", kind="entity",
            entity_field="user.name")
        session.add(aggregate)
        for name in names:
            session.add(AggregateEntity(aggregate_id=aggregate_id, entity_key=keys[name],
                value_type="string", value_json=f'"{name}"'))
        session.flush()
        build_aggregate_service(session, catalog).repository.add_retention_state(
            aggregate, anchor, enabled=False)
        for index in range(7):
            present = ("alice", "bob", "charlie", "dana") if index == 6 else ("alice", "bob")
            add_window(session, aggregate_id, schedule_id, anchor, keys, index, present)
    return anchor, aggregate_id, schedule_id, keys


def test_automatic_entity_worker_restart_gap_and_finding_survives_clear(context):
    database, catalog, _, _ = context
    anchor, aggregate_id, schedule_id, keys = synthetic_history(context)
    models = FixedModels()
    request = {"aggregate_id": str(aggregate_id), "kind": "entity", "history_k": 2,
        "config": {"trees": 4, "sample_size": 2, "output_after": 2, "seed": 42,
                   "adaptation_mode": "fixed"}}
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    pid = lock.acquire()
    assert pid is not None
    try:
        with database.session_factory.begin() as session:
            owner = SqlAlchemyDetectorRepository(session).acquire_owner(uuid4(), pid)
        with database.session_factory() as session:
            service = build_detector_service(session, catalog, owner, models=models)
            preview = service.public_history_check(DetectorHistoryRequest.model_validate({
                **request, "config": {key: value for key, value in request["config"].items()
                                      if key != "adaptation_mode"}}))
            assert preview.status == "suitable", preview
            assert preview.entity_history.selected_inputs == 4
            receipt = service.command("create", UUID(int=1), uuid4().hex,
                payload={**request, "name": "Automatic entity worker"})
            detector_id = receipt["detector_id"]
            service.start(detector_id)
            service.begin_start(detector_id)
            prepared = service.prepare_warmup(detector_id)
            assert prepared["state"] == "prepared", prepared
            assert prepared["plan"]["evaluation_start_index"] == 7
            selection = {row["entity_key"]: row for row in prepared["plan"]["entity_selection"]}
            assert selection[keys["charlie"]]["status"] == "learning"
            assert selection[keys["dana"]]["status"] == "learning"
            first_attempt = prepared["attempt_id"]
            stored = SqlAlchemyDetectorRepository(session).attempt(first_attempt)
            input_order = [(row["window_index"], row["entity_key"]) for row in stored["inputs"]]
            assert input_order == sorted(input_order)
            saved_rows = [row["exact"] for row in stored["inputs"]]

        # A new service/session must consume the exact saved cohort and order.
        with database.session_factory() as session:
            service = build_detector_service(session, catalog, owner, models=models)
            repeated = service.prepare_warmup(detector_id)
            assert repeated["attempt_id"] == first_attempt
            assert repeated["plan"]["cohort"] == prepared["plan"]["cohort"]
            assert service.warmup(detector_id) == {"state": "ready"}
            assert models.trained_rows == saved_rows
            card = service.public_card(detector_id)
            assert card.entity_history.selected_inputs == 4
            assert card.first_evaluation_start_utc == anchor + timedelta(seconds=70)
            page = service.public_entities(detector_id)
            assert {row.entity_key: row.status for row in page.items}[keys["dana"]] == "learning"

        with database.session_factory.begin() as session:
            for index in range(25):
                value = r'"00-test-C:\\Users\\Example"' if index == 0 else f'"00-test-{index}"'
                session.add(AggregateEntity(aggregate_id=aggregate_id, entity_key=entity_key(
                    context[2], "user.name", "string", value), value_type="string", value_json=value))
        with database.session_factory() as session:
            service = build_detector_service(session, catalog, owner, models=models)
            top = service.public_entities(detector_id, limit=2)
            assert top.total == 29 and all(item.share > 0 for item in top.items)
            for column in ("n", "candidates", "selected", "share"):
                high = service.public_entities(detector_id, limit=2, sort=column)
                low = service.public_entities(detector_id, limit=2, sort=column, direction="asc")
                assert getattr(high.items[0], column) > getattr(low.items[0], column)
                assert service.public_entities(detector_id, limit=1, offset=1,
                    sort=column).items[0].entity_key == high.items[1].entity_key
            assert service.public_entities(detector_id, search="00-test-").total == 25
            assert service.public_entities(detector_id, search=r"C:\Users\Example").total == 1

        # A second detector has its own checkpoint and cursor over the same
        # immutable canonical entity points.
        with database.session_factory() as session:
            service = build_detector_service(session, catalog, owner, models=models)
            other_receipt = service.command("create", UUID(int=1), uuid4().hex,
                payload={**request, "name": "Second entity worker"})
            other_id = other_receipt["detector_id"]
            service.start(other_id)
            service.begin_start(other_id)
            other_prepared = service.prepare_warmup(other_id)
            assert other_prepared["state"] == "prepared", other_prepared
            assert other_prepared["plan"]["cohort"] == prepared["plan"]["cohort"]
            assert service.warmup(other_id) == {"state": "ready"}
            assert models.trained_rows == saved_rows

        with database.session_factory.begin() as session:
            window7, points7 = add_window(session, aggregate_id, schedule_id,
                anchor, keys, 7, ("bob", "dana"))
            add_window(session, aggregate_id, schedule_id, anchor, keys, 8, ())
            add_window(session, aggregate_id, schedule_id, anchor, keys, 9,
                       ("alice", "charlie"), completeness="unknown")
            session.get(AggregateSchedule, schedule_id).next_index = 10

        with database.session_factory() as session:
            service = build_detector_service(session, catalog, owner, models=models)
            first = service.advance_one(detector_id)
            assert first["point_id"] is not None
            halfway = service.state(detector_id)["detector"]
            assert halfway["consumed_index"] == 7
            assert halfway["consumed_entity_key"] == min(keys["bob"], keys["dana"])
            assert service.state(other_id)["detector"]["consumed_index"] is None

        # Interleave the detectors: each resumes at its own keyset cursor.
        with database.session_factory() as session:
            service = build_detector_service(session, catalog, owner, models=models)
            other_first = service.advance_one(other_id)
            assert other_first["point_id"] == first["point_id"]
            assert service.state(other_id)["detector"]["consumed_entity_key"] == min(
                keys["bob"], keys["dana"])
            second = service.advance_one(detector_id)
            assert {first["point_id"], second["point_id"]} == set(points7.values())
            cursor = service.state(detector_id)["detector"]
            assert cursor["consumed_index"] == 7 and cursor["consumed_entity_key"] is None
            other_second = service.advance_one(other_id)
            assert {other_first["point_id"], other_second["point_id"]} == set(points7.values())
            other_cursor = service.state(other_id)["detector"]
            assert other_cursor["consumed_index"] == 7 and other_cursor["consumed_entity_key"] is None
            entity_page = service.public_entities(detector_id, search=keys["dana"])
            status = {row.entity_key: row.status for row in entity_page.items}
            assert status[keys["dana"]] == "ready"
            dana = next(row for row in entity_page.items if row.entity_key == keys["dana"])
            assert dana.last_outcome_reason == "personal_warmup"
            assert dana.norms[0].actual is not None and dana.norms[0].quality is None
            assert selection[keys["dana"]]["status"] == "learning"
            empty = service.advance_one(detector_id)
            assert empty["state"] == "skipped" and empty["reason"] == "no_entities"
            cursor = service.state(detector_id)["detector"]
            assert cursor["consumed_index"] == 8 and cursor["consumed_entity_key"] is None
            assert service.advance_one(detector_id)["point_id"] is not None
            assert service.advance_one(detector_id)["point_id"] is not None
            pending = service.advance_one(detector_id)
            assert pending == {"state": "waiting", "reason": "working_point_pending"}
            assert service.state(detector_id)["detector"]["consumed_index"] == 9
            for name, expected in (("bob", [8]), ("alice", [7, 8])):
                activity = service.public_activity(detector_id, anchor + timedelta(seconds=70),
                    anchor + timedelta(seconds=100), None, None, 10, entity_key=keys[name])
                assert [item.index for item in activity.items if item.empty_window] == expected
            history = build_aggregate_service(session, catalog)
            visible = history.points(aggregate_id, 1, 0, keys["bob"], hide_absent=True)
            assert visible["items"][0].window_index == 9
            assert visible["total"] < history.points(aggregate_id, 1, 0, keys["bob"])["total"]
            second_page = history.points(aggregate_id, 1, 1, keys["bob"], hide_absent=True)
            assert second_page["items"][0].point_id == points7["bob"]

        with database.session_factory.begin() as session:
            session.get(AggregateSchedule, schedule_id).next_index = 11
        with database.session_factory() as session:
            service = build_detector_service(session, catalog, owner, models=models)
            assert service.advance_one(detector_id) == {
                "state": "waiting", "reason": "working_point_gap"}
            page = service.public_entities(detector_id, search=keys["charlie"])
            charlie = next(row for row in page.items if row.entity_key == keys["charlie"])
            assert charlie.status == "learning" and charlie.n == 1

        with database.session_factory.begin() as session:
            outcomes = list(session.scalars(select(DetectorOutcome).where(
                DetectorOutcome.detector_id == detector_id)))
            assert len(outcomes) == 4
            other_outcomes = list(session.scalars(select(DetectorOutcome).where(
                DetectorOutcome.detector_id == other_id)))
            assert len(other_outcomes) == 2
            assert {row.entity_point_id for row in other_outcomes} == set(points7.values())
            assert session.get(Detector, other_id).consumed_index == 7
            assert {row.entity_point_id for row in outcomes if row.window_index == 7} == set(points7.values())
            assert all(row.window_index != 8 for row in outcomes)
            assert all(row.entity_point_id is not None for row in outcomes)
            assert len([row for row in outcomes if row.window_index == 9]) == 2
            unknown_findings = [row for row in session.scalars(select(Finding).where(
                Finding.detector_id == detector_id)) if row.data["window_index"] == 9]
            assert unknown_findings
            assert all(row.data["quality"]["completeness"] == "unknown"
                       for row in unknown_findings)
            findings = list(session.scalars(select(Finding).where(
                Finding.detector_id == detector_id, Finding.entity_point_id == points7["bob"])))
            assert len(findings) == 1
            finding_id = findings[0].id
            before = findings[0].data
            assert before["score"] == 4.5 and before["confidence"] == 0.875
            assert before["expected_model_coordinates"] and before["coordinate_attribution"]
            assert before["event_time_min"] and before["event_time_max"]
            assert before["membership_provenance"]["closure_id"] == str(window7)

            cleanup = build_aggregate_service(session, catalog).repository
            state = cleanup.retention_state(aggregate_id, lock=True)
            state.pending_closure_id = window7
            budget = OperationBudget(5)
            cleanup.retention_authorize(state, "claim", budget)
            closure = session.get(AggregateClosure, window7)
            assert cleanup.clear_payload(closure, budget, automatic=True, state=state)

        with database.session_factory() as session:
            assert session.get(WorkingWindowPoint, window7) is None
            assert session.get(AggregateClosure, window7).payload_state == "cleared"
            assert all(row.features is None and row.event_count is None
                       for row in session.scalars(select(EntityAggregatePoint).where(
                           EntityAggregatePoint.closure_id == window7)))
            durable = session.get(Finding, finding_id)
            assert durable.data == before
            assert durable.entity_point_id == points7["bob"]
            assert durable.working_point_id == window7
            from app.dependencies import get_finding_service
            from app.schemas.findings import FindingListQuery

            findings_service = get_finding_service(session)
            card = findings_service.card(finding_id)
            scope = FindingListQuery(timestamp_from=anchor, timestamp_to=anchor + timedelta(seconds=80),
                detector_id=detector_id, kind="entity", limit=1)
            timeline = findings_service.page(scope, include_contributions=False, include_live=True)
            assert timeline.total == sum(timeline.overview.counts) == 1
            assert timeline.overview.windows == 1
            track, = timeline.overview.tracks
            assert track.warmup_start < track.warmup_end <= card.window_start
            assert (card.window_start, card.window_end) in track.cleared
            assert findings_service.page(scope, include_contributions=False).overview.tracks == []
            assert card.kind == "entity" and card.entity_key == keys["bob"]
            assert card.time_basis == "event_time"
            assert card.original_features[0].actual == str(before["original_feature_values"][0])
            assert card.current_norm_before.median == before["current_norm_before"]["median"]
            assert card.initial_norm.median == before["initial_norm"]["median"]
            assert [item.actual for item in card.features] == before["prepared_input"]
            assert all(item.expected_origin == "preceding_median" and float(item.expected) == 0
                       and item.attribution > 0 for item in card.features)

        with database.session_factory() as session:
            activity = build_detector_service(session, catalog, owner, models=models).public_activity(
                detector_id, anchor + timedelta(seconds=70), anchor + timedelta(seconds=80),
                None, None, 10, entity_key=keys["bob"], include_finding_ids=True)
            assert len(activity.items) == 1
            assert activity.items[0].finding_id == finding_id
            assert activity.items[0].actual == card.features[0].actual
            assert activity.items[0].original == card.original_features[0].actual
    finally:
        lock.close()


def test_entity_card_current_norm_follows_saved_state_after_working_point(context):
    database, catalog, _, _ = context
    anchor, aggregate_id, schedule_id, keys = synthetic_history(context)
    # Keep Alice's initial and training history flat, then introduce one real
    # working point. The norm used to score it must differ from the live norm.
    with database.session_factory.begin() as session:
        for point in session.scalars(select(EntityAggregatePoint).where(
                EntityAggregatePoint.aggregate_id == aggregate_id,
                EntityAggregatePoint.entity_key == keys["alice"])):
            point.features = [{"key": "bytes", "value": 10}]

    models = FixedModels()
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    pid = lock.acquire()
    assert pid is not None
    try:
        with database.session_factory.begin() as session:
            owner = SqlAlchemyDetectorRepository(session).acquire_owner(uuid4(), pid)
        with database.session_factory() as session:
            service = build_detector_service(session, catalog, owner, models=models)
            receipt = service.command("create", UUID(int=1), uuid4().hex,
                payload={"aggregate_id": str(aggregate_id), "kind": "entity",
                    "name": "Norm time regression", "history_k": 2,
                    "config": {"trees": 4, "sample_size": 2, "output_after": 2,
                        "seed": 42, "adaptation_mode": "fixed"}})
            detector_id = receipt["detector_id"]
            service.start(detector_id)
            service.begin_start(detector_id)
            assert service.prepare_warmup(detector_id)["state"] == "prepared"
            assert service.warmup(detector_id) == {"state": "ready"}

        with database.session_factory.begin() as session:
            _, points = add_window(session, aggregate_id, schedule_id,
                anchor, keys, 7, ("alice",))
            session.get(EntityAggregatePoint, points["alice"]).features = [
                {"key": "bytes", "value": 100}]
            session.get(AggregateSchedule, schedule_id).next_index = 8

        with database.session_factory() as session:
            service = build_detector_service(session, catalog, owner, models=models)
            assert service.advance_one(detector_id)["state"] == "evaluated"
            card = service.public_card(detector_id)
            alice = next(row for row in card.entity_history.page.items
                         if row.entity_key == keys["alice"])
            norm = alice.norms[0]
            assert (norm.initial_median, norm.initial_mad, norm.initial_scale) == (
                "10", "0", "1")
            assert (norm.current_median, norm.current_mad, norm.current_scale) == (
                "55", "45", "45")
            assert (norm.evaluation_current_median, norm.evaluation_current_mad,
                    norm.evaluation_current_scale) == ("10", "0", "1")
            assert norm.actual == "100" and norm.deviation_current == "90"
            assert norm.period_start_utc == anchor + timedelta(seconds=60)
            assert norm.period_end_utc == anchor + timedelta(seconds=80)
            assert norm.evaluation_period_start_utc == anchor + timedelta(seconds=50)
            assert norm.evaluation_period_end_utc == anchor + timedelta(seconds=70)

        # A fresh service reads the same live norm from durable personal state.
        with database.session_factory() as session:
            service = build_detector_service(session, catalog, owner, models=models)
            card_again = service.public_card(detector_id)
            card_norm = next(row for row in card_again.entity_history.page.items
                             if row.entity_key == keys["alice"]).norms[0]
            assert card_norm.current_median == "55"
            assert card_norm.evaluation_current_median == "10"
            assert card_norm.initial_median == "10"
            assert card_norm.period_start_utc == anchor + timedelta(seconds=60)
            assert card_norm.period_end_utc == anchor + timedelta(seconds=80)
            assert card_norm.evaluation_period_start_utc == anchor + timedelta(seconds=50)
            assert card_norm.evaluation_period_end_utc == anchor + timedelta(seconds=70)
            again = next(row for row in service.public_entities(detector_id).items
                         if row.entity_key == keys["alice"]).norms[0]
            assert again.current_median == "55"
            assert again.evaluation_current_median == "10"
            assert again.initial_median == "10"
            outcome = session.scalar(select(DetectorOutcome).where(
                DetectorOutcome.detector_id == detector_id,
                DetectorOutcome.entity_point_id == points["alice"]))
            assert outcome.data["current_norm_before"]["median"] == ["10"]
            finding = session.scalar(select(Finding).where(
                Finding.detector_id == detector_id,
                Finding.entity_point_id == points["alice"]))
            assert finding.data["current_norm_before"]["median"] == ["10"]
            assert finding.data["current_norm_after"]["median"] == ["55"]
    finally:
        lock.close()
