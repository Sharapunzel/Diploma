"""Synthetic saved findings shared by the API and installed browser profiles."""

from datetime import UTC, datetime, timedelta
from urllib.parse import urlencode
from uuid import UUID, uuid4

from findings_fixture import browser_series

from app.aggregation.event_time import OperationBudget
from app.models import (
    Aggregate,
    AggregateClosure,
    AggregateSchedule,
    EntityAggregatePoint,
    Finding,
    WorkingWindowPoint,
)
from app.repositories.sqlalchemy.aggregates import SqlAlchemyAggregateRepository


def examples(session, actor, fixture):
    diagnostic = {"reason": "rcf_small_negative_sum", "high": -8e-13, "low": 1e-13}
    series = browser_series(session, actor, fixture["source"], missing_weight=diagnostic)
    sample = session.get(Finding, UUID(fixture["findings"]["primary"]))
    old = session.get(AggregateClosure, sample.working_point_id)
    start = old.start_utc + timedelta(minutes=50)
    end = start + timedelta(minutes=1)
    point = uuid4()
    session.add(AggregateClosure(
        origin_point_id=point, aggregate_id=old.aggregate_id, schedule_id=old.schedule_id,
        source_identity=old.source_identity, window_index=50, start_utc=start, end_utc=end,
        origin="online", time_basis="event_time", snapshot_reference_at=end, closed_at=end,
        close_not_before_at=end, payload_state="present", point_kind="working"))
    session.add(WorkingWindowPoint(
        id=point, schedule_id=old.schedule_id, window_index=50, start_utc=start, end_utc=end,
        scheduled_at=end, actual_started_at=end, actual_completed_at=end, event_count=2,
        event_time_min=start, event_time_max=start, completeness="complete",
        completeness_reason="received_event_snapshot", evidence_refs={}, time_basis="event_time",
        features=[{"key": k, "value": v} for k, v in zip(
            sample.data["feature_keys"], sample.data["exact_values"], strict=True)]))
    session.flush()
    general = Finding(
        id=uuid4(), detector_id=sample.detector_id, working_point_id=point, created_at=end,
        data=dict(sample.data, start=start.isoformat(), end=end.isoformat(), event_time_min=None,
                  event_time_max=None, attribution=[3, None, 0], ml_input=[12, 0, 3],
                  attribution_unavailable=[dict(diagnostic, key="b")]))
    session.add(general)
    session.flush()
    session.get(AggregateSchedule, old.schedule_id).paused = True
    repo = SqlAlchemyAggregateRepository(session)
    for identity in (old.aggregate_id, UUID(series["aggregate"])):
        repo.add_retention_state(session.get(Aggregate, identity), datetime.now(UTC))

    def case(name, identity):
        finding = session.get(Finding, UUID(identity))
        return {"id": identity, "example": name, "name": finding.data["detector_name"],
                "detector": str(finding.detector_id), "start": finding.data["start"],
                "stop": finding.data["end"]}

    return [case("general", str(general.id)), case("entity", series["target"]),
            case("full", fixture["findings"]["primary"]), case("legacy", fixture["findings"]["legacy"])]


def clear_points(database, cases):
    saved = {}
    with database.session_factory.begin() as session:
        repo = SqlAlchemyAggregateRepository(session)
        for case in cases[:2]:
            finding = session.get(Finding, UUID(case["id"]))
            saved[finding.id] = finding.data
            closure = session.get(AggregateClosure, finding.working_point_id)
            schedule = session.get(AggregateSchedule, closure.schedule_id, with_for_update=True)
            assert schedule.paused and schedule.started
            schedule.paused = False
            assert session.get(WorkingWindowPoint, finding.working_point_id) is not None
            if finding.entity_point_id:
                assert session.get(EntityAggregatePoint, finding.entity_point_id).features
            state = repo.retention_state(closure.aggregate_id, lock=True)
            state.pending_closure_id = closure.origin_point_id
            budget = OperationBudget(5)
            repo.retention_authorize(state, "claim", budget)
            assert repo.clear_payload(closure, budget, automatic=True, state=state)
            schedule.paused = True
    with database.session_factory() as session:
        for identity, data in saved.items():
            row = session.get(Finding, identity)
            assert row.data == data
            assert session.get(AggregateClosure, row.working_point_id).payload_state == "cleared"
            assert session.get(WorkingWindowPoint, row.working_point_id) is None
            if row.entity_point_id:
                assert session.get(EntityAggregatePoint, row.entity_point_id).features is None


def verify_api(get, cases):
    result = []
    for case in cases:
        query = urlencode({"timestamp_from": case["start"], "timestamp_to": case["stop"],
                           "detector_id": case["detector"]})
        page = get("/findings?" + query)
        item, = (r for r in page["items"] if r["id"] == case["id"])
        card = get("/findings/" + case["id"])
        features = card["features"]
        weights = [row["attribution"] for row in features]
        reasons = {row["key"]: row["attribution_reason"] for row in features
                   if row.get("attribution_reason")}
        shares = [r["share"] for r in item["top_contributions"]]
        example = case["example"]
        if example == "full":
            assert shares == [0.75, 0.25] and not reasons and weights == [3, 1, 0]
        elif example == "legacy":
            assert not shares and not reasons and weights == [None] * 3
        else:
            assert not shares and card["kind"] == example
            entity = example == "entity"
            assert weights == ([75, None, 5, 0] if entity else [3, None, 0])
            assert reasons == {("entity:initial:count" if entity else "b"): "rcf_small_negative_sum"}
            assert all(f["actual"] is not None and f["expected"] is not None
                       and f["model_input"] is not None and f["expected_origin"] for f in features)
            assert all("high" not in f and "low" not in f for f in features)
        result.append((item, card))
    return result
