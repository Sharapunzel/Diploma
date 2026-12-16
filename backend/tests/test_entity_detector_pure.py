"""Pure entity history and shared-model selection contracts for TASK-63."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from app.detection.contracts import DetectionError, ModelConfig
from app.detection.entity import (
    CohortPlan,
    EntityConfig,
    EntityPoint,
    EntityState,
    PreparedInput,
    advance_entity,
    select_balanced_cohort,
    select_cohort_inputs,
    time_of_day,
    union_coverage_seconds,
)
from app.detection.execution import reason_details, safe_reason
from app.detection.model_process import _wire_values

BASE = datetime(2026, 12, 12, tzinfo=UTC)


def config(*, k=3, gaps=False, time=False, keys=("x",), window_seconds=60):
    return EntityConfig(
        k=k, feature_keys=keys,
        model_config=ModelConfig(dimensions=2 * len(keys) + (2 if time else 0),
                                 sample_size=2, output_after=2, trees=20),
        allow_gaps=gaps, include_time_of_day=time,
        timezone_name="Asia/Yekaterinburg", window_seconds=Decimal(window_seconds),
    )


def point(index, values, *, entity="alice", sequence=None, quality=None, completeness="complete"):
    features = [
        {"key": key, "value": value, **((quality or {}).get(key, {}))}
        for key, value in values.items()
    ]
    start = BASE + timedelta(minutes=index)
    return EntityPoint(entity, index, index if sequence is None else sequence,
                       start, start + timedelta(minutes=1), features,
                       completeness, 1, f"point-{index}-{entity}")


def test_kth_point_fixes_initial_norm_and_next_point_uses_only_preceding_values():
    settings = config()
    state = None
    for index, value in enumerate((Decimal("-0.2"), Decimal("-0.2"), Decimal("-0.2"))):
        step = advance_entity(state, point(index, {"x": value}), settings)
        state = step.state
    assert step.status == "initial_ready"
    assert step.prepared is None
    assert state.initial.median == (Decimal("-0.2"),)
    assert state.initial.mad == (Decimal(0),)
    assert state.initial.scale == (Decimal(1),)
    assert state.initial.sample_refs == ((0, "point-0-alice"), (1, "point-1-alice"),
                                         (2, "point-2-alice"))

    next_step = advance_entity(state, point(3, {"x": Decimal("0.3")}), settings)
    assert next_step.prepared == (Decimal("0.5"), Decimal("0.5"))
    assert next_step.current_before.median == (Decimal("-0.2"),)
    assert next_step.current_before.mad == (Decimal(0),)
    assert next_step.current_after.median == (Decimal("-0.2"),)
    assert next_step.state.initial == state.initial
    restored = EntityState.from_dict(next_step.state.to_dict(), settings)
    assert restored == next_step.state


def test_current_norm_uses_last_k_and_scale_is_never_below_initial():
    settings = config(k=3)
    state = None
    for index, value in enumerate((1, 2, 3, 100)):
        step = advance_entity(state, point(index, {"x": value}), settings)
        state = step.state
    assert step.current_before.median == (Decimal(2),)
    assert step.current_before.mad == (Decimal(1),)
    assert step.prepared == (Decimal(98), Decimal(98))
    assert step.current_after.median == (Decimal(3),)
    assert step.current_after.mad == (Decimal(1),)
    assert state.initial.median == (Decimal(2),)


def test_presence_quality_and_gap_admission_are_per_entity():
    strict = config(k=2)
    first = advance_entity(None, point(0, {"x": 1}), strict)
    with pytest.raises(DetectionError, match="history_gap_unknown"):
        advance_entity(first.state, point(2, {"x": 2}), strict)
    separated = advance_entity(first.state, point(2, {"x": 2}), strict, known_gap=True)
    assert separated.status == "collecting"
    assert separated.state.progress == 1
    tolerant = advance_entity(first.state, point(2, {"x": 2}), config(k=2, gaps=True),
                              known_gap=True)
    assert tolerant.status == "initial_ready"
    assert tolerant.state.progress == 2
    assert advance_entity(None, point(0, {"x": 1}, entity="bob"), strict).state.progress == 1

    bad = advance_entity(first.state, point(1, {"x": None},
                                            quality={"x": {"reason": "division_by_zero"}}), strict)
    assert bad.status == "skipped"
    assert bad.state.progress == 0
    assert "feature_quality:x" in bad.reason
    zero = advance_entity(first.state, point(1, {"x": None},
                                             quality={"x": {"reason": "no_values"}}), strict)
    assert zero.status == "initial_ready"
    assert zero.original_values == (Decimal(0),)
    assert zero.zeroed_features == ("x",)
    assert zero.state.initial.no_values_keys == ("x",)
    with pytest.raises(DetectionError, match="absent_entity"):
        advance_entity(None, EntityPoint("alice", 0, 0, BASE, BASE + timedelta(minutes=1),
                                         [{"key": "x", "value": 0}], "complete", 0), strict)


def test_multiple_feature_order_and_new_entity_after_model_readiness():
    settings = config(k=1, keys=("negative", "ratio"))
    assert settings.coordinate_keys == (
        "entity:current:negative", "entity:initial:negative",
        "entity:current:ratio", "entity:initial:ratio",
    )
    initial = advance_entity(None, point(0, {"negative": -2, "ratio": Decimal("0.001")}), settings)
    next_step = advance_entity(initial.state,
                               point(1, {"negative": -3, "ratio": Decimal("0.002")}), settings)
    assert next_step.prepared == (Decimal(-1), Decimal(-1), Decimal("0.001"), Decimal("0.001"))
    bob = advance_entity(None, point(1, {"negative": 5, "ratio": 0}, entity="bob"), settings)
    assert bob.status == "initial_ready"
    assert bob.prepared is None


def test_balanced_cohort_width_quota_budget_and_chronological_rows():
    plan = select_balanced_cohort({"bob": 1000, "alice": 1}, 512)
    assert plan.quotas == (("bob", 512),)
    assert plan.excluded_entities == 1
    wide = select_balanced_cohort(((f"e{i:04d}", 1) for i in range(600)), 512)
    assert wide.total_inputs == 600
    assert len(wide.quotas) == 600
    bounded = select_balanced_cohort(((f"e{i:04d}", 1) for i in range(5000)), 512)
    assert bounded.total_inputs == 4096
    assert bounded.excluded_entities == 904
    assert bounded.selected_entities[0] == "e0000"
    assert bounded.selected_entities[-1] == "e4095"
    insufficient = select_balanced_cohort({"alice": 1, "bob": 1}, 4)
    assert insufficient.reason == "insufficient_model_inputs"

    rows = tuple(
        PreparedInput(entity, i, i, BASE + timedelta(minutes=i),
                      BASE + timedelta(minutes=i + 1), f"{entity}-{i}", (Decimal(i),))
        for i in range(5) for entity in ("alice", "bob")
    )
    selection = select_cohort_inputs(rows, CohortPlan((("alice", 2), ("bob", 2)), 4, 4, 2, 0))
    assert [(row.entity_key, row.window_index) for row in selection] == [
        ("alice", 3), ("bob", 3), ("alice", 4), ("bob", 4),
    ]
    assert union_coverage_seconds(selection) == Decimal(120)


def test_time_encoding_uses_local_midpoint_symmetry_and_quadrant_values():
    settings = config(k=1, time=True, window_seconds=59)
    assert settings.coordinate_keys[-2:] == ("entity:time:sin:q6_v1", "entity:time:cos:q6_v1")
    assert time_of_day(datetime(2026, 12, 12, 0, tzinfo=UTC), "UTC") == (Decimal(0), Decimal(1))
    assert time_of_day(datetime(2026, 12, 12, 6, tzinfo=UTC), "UTC") == (Decimal(1), Decimal(0))
    assert time_of_day(datetime(2026, 12, 12, 12, tzinfo=UTC), "UTC") == (Decimal(0), Decimal(-1))
    assert time_of_day(datetime(2026, 12, 12, 18, tzinfo=UTC), "UTC") == (Decimal(-1), Decimal(0))
    before = time_of_day(datetime(2026, 12, 12, 23, 59, tzinfo=UTC), "UTC")
    after = time_of_day(datetime(2026, 12, 12, 0, 1, tzinfo=UTC), "UTC")
    assert before == (-after[0], after[1])
    assert time_of_day(datetime(2026, 12, 11, 19, tzinfo=UTC), "Asia/Yekaterinburg") == (Decimal(0), Decimal(1))
    assert all(value.as_tuple().exponent >= -6 for value in before)
    with pytest.raises(DetectionError, match="invalid_time_of_day_window"):
        config(time=True, window_seconds=6 * 60 * 60)


def test_entity_rpc_restores_exact_decimal_coordinates():
    keys = ["entity:current:x", "entity:initial:x"]
    values = ["0.0000000000000000000000001", "-12.5"]
    assert _wire_values(keys, values) == [Decimal(values[0]), Decimal(values[1])]
    assert _wire_values(["x", "y"], [1, 2]) == [1, 2]


def test_coverage_search_budget_has_a_public_diagnostic_factor():
    reason = "resource_budget:coverage_search"
    assert safe_reason(reason) == "resource_limit"
    assert reason_details(reason) == {"factor": "coverage_search"}


@pytest.mark.parametrize("coordinate", ["entity:current:bytes", "entity:initial:bytes"])
@pytest.mark.parametrize("cleared", [False, True])
def test_entity_zero_substitution_uses_source_key(coordinate, cleared):
    from app.detection.activity import activity_window

    row = {"index": 1, "start_utc": None, "end_utc": None, "kind": "evaluated", "reason": None,
               "compacted": cleared, "cleared": cleared, "finding_actual": "0", "grade": "0.5",
               "expected": "1", "expected_origin": "aws_rcf", "membership_count": "1", "confidence": "0.9",
               "raw": None if cleared else "0", "feature_reason": None, "zeroed_features": [],
               "finding_zeroed": [], "original": "0"}
    assert not activity_window(row, coordinate)["zeroed"]
    row["finding_zeroed" if cleared else "zeroed_features"] = ["bytes"]
    assert activity_window(row, coordinate)["zeroed"]
    assert not activity_window(row, "entity:time:sin")["zeroed"]


@pytest.mark.parametrize(("quality", "cleared", "empty"), [
    ("complete", False, True), ("complete", True, False), ("unknown", False, False),
    ("interrupted", False, True), ("interrupted", True, False), (None, False, False),
])
def test_only_confirmed_empty_intervals_can_be_hidden(quality, cleared, empty):
    from app.detection.activity import activity_window

    row = {"index": 1, "start_utc": None, "end_utc": None, "kind": "skipped",
           "error_message": None, "reason": "empty_window_excluded", "quality": quality,
           "membership_count": "0", "cleared": cleared}
    result = activity_window(row, "bytes")
    assert result["empty_window"] is empty
    if quality == "interrupted" and not cleared:
        assert "прервана" in result["reason"] and result["actual"] is None
        assert not activity_window({**row, "reason": "feature_quality:bytes"}, "bytes")["empty_window"]
        assert activity_window({**row, "reason": "coverage:interrupted"}, "bytes")["empty_window"]
        row["membership_count"] = "1"
        assert not activity_window(row, "bytes")["empty_window"]
        assert not activity_window({**row, "reason": "coverage:interrupted"}, "bytes")["empty_window"]
