from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.aggregation.event_time import EventTimeBudgetError, index_at, warmup_indices
from app.aggregation.retention import protection_plan
from app.detection.contracts import DetectionError, ModelConfig, digest, feature_vector
from app.detection.history import evaluation_start_index, warmup_summary
from app.schemas.detectors import DetectorHistoryRequest
from app.services.implementations.detector_history import DetectorHistoryService, HistorySelection
from app.services.implementations.detectors import DetectorService


@pytest.mark.parametrize("completeness, observed, feature, expected", [
    ("complete", 0, {"value": None, "reason": "no_values"}, [0]),
    ("complete", 0, {"reason": "no_values"}, "feature_quality:n"),
    ("complete", 1, {"value": None, "reason": "no_values"}, [0]),
    ("complete", None, {"value": None, "reason": "no_values"}, [0]),
    ("complete", 0, {"value": None, "reason": "division_by_zero"}, "feature_quality:n"),
    ("complete", 0, {"value": None, "reason": "no_values", "invalid_count": 1}, [0]),
    ("interrupted", 2, {"value": 24}, [24]),
    ("unknown", 1, {"value": 0}, [0]),
    ("unknown", 0, {"value": 0}, "coverage:unknown"),
    ("interrupted", 0, {"value": 0}, "coverage:interrupted"),
])
def test_window_vector_uses_pre_filter_membership(completeness, observed, feature, expected):
    features = [{"key": "n", **feature}]
    evidence = {} if observed is None else {"membership_count": observed}
    if isinstance(expected, str):
        with pytest.raises(DetectionError, match=expected):
            feature_vector(features, ["n"], completeness, evidence)
    else:
        assert feature_vector(features, ["n"], completeness, evidence) == expected
    assert features == [{"key": "n", **feature}]


@pytest.mark.parametrize("completeness", ["unknown", "interrupted"])
@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("observed, feature, eligible", [
    (0, {"value": 0}, True),
    (0, {"value": None, "reason": "no_values"}, True),
    (0, {"value": None, "reason": "division_by_zero"}, False),
    (0, {"value": None, "reason": "no_values", "invalid_count": 1}, True),
    (2, {"value": None, "reason": "no_values"}, True),
    (None, {"value": 0}, False),
    (False, {"value": 0}, False),
    (-1, {"value": 0}, False),
    ("0", {"value": 0}, False),
])
def test_empty_incomplete_opt_in_requires_proven_emptiness_and_valid_vector(
        completeness, enabled, observed, feature, eligible):
    features = [{"key": "n", **feature}]
    evidence = {} if observed is None else {"membership_count": observed}
    if eligible and (observed != 0 or enabled):
        assert feature_vector(features, ["n"], completeness, evidence,
                              allow_empty_incomplete=enabled) == [0]
    else:
        with pytest.raises(DetectionError):
            feature_vector(features, ["n"], completeness, evidence,
                           allow_empty_incomplete=enabled)
    assert features == [{"key": "n", **feature}]


@pytest.mark.parametrize("include, partial, expected", [
    (False, False, (False, False)),
    (True, False, (True, False)),
    (True, True, (True, True)),
])
def test_empty_window_policy(include, partial, expected):
    features = [{"key": "n", "value": 0}]
    for state, eligible in zip(("complete", "interrupted"), expected, strict=True):
        if eligible:
            assert feature_vector(features, ["n"], state, {"membership_count": 0},
                                  include_empty_windows=include, allow_empty_incomplete=partial) == [0]
        else:
            with pytest.raises(DetectionError):
                feature_vector(features, ["n"], state, {"membership_count": 0},
                               include_empty_windows=include, allow_empty_incomplete=partial)


@pytest.mark.parametrize("completeness, reason, message", [
    ("interrupted", "known_source_or_processing_stop", "Зафиксирована остановка источника событий или их обработки."),
    ("unknown", "unrecognized_reason", "Полнота исходных событий в окне не подтверждена."),
])
def test_history_check_explains_incomplete_window(monkeypatch, completeness, reason, message):
    start = datetime(2026, 10, 26, tzinfo=UTC)
    end = start + timedelta(minutes=30)
    window = {"start_utc": start, "end_utc": end}
    context = {
        "aggregate": {"state": "active", "execution_mode": "current", "source_type": "kafka",
                      "rule": {"features": [{"key": "count"}]}},
        "schedule": {"anchor_utc": start, "duration_seconds": 1800, "active_cleanup_id": None},
        "now": end + timedelta(hours=1),
    }
    repository = SimpleNamespace(aggregate_context=lambda _: context)
    aggregates = SimpleNamespace(read_budget=lambda _: None)
    uow = SimpleNamespace(read_snapshot=nullcontext, rollback=lambda: None)
    history = DetectorHistoryService(repository, aggregates, None, uow, None)
    monkeypatch.setattr(history, "_selection", lambda *_: HistorySelection(
        window, window, 1, {"cutoff": end.isoformat(), "duration": 1800}))
    monkeypatch.setattr(history, "_available_spans", lambda *_: ([window], False))
    monkeypatch.setattr(history, "_read_inputs", lambda *_: [{
        "start": start.isoformat(), "end": end.isoformat(), "completeness": completeness,
        "reason": reason, "features": [{"key": "count", "value": 0, "invalid_count": 0}],
        "evidence": {"membership_count": 0},
    }])
    service = DetectorService(repository, history, None, None, uow, None)
    result = service.public_history_check(DetectorHistoryRequest(aggregate_id=uuid4(), include_empty_windows=True))

    assert result.status == "unsuitable" and result.coverage_ok
    assert result.reason.code == "history_quality"
    assert "В сохранённом снимке окна нет событий" in result.reason.message
    assert message in result.reason.message
    assert result.affected_window.start_utc == start
    assert result.affected_window.end_utc == end
    assert result.affected_feature is None


@pytest.mark.parametrize("archive_confirmed", [False, True])
def test_sparse_search_only_crosses_confirmed_exclusions(archive_confirmed):
    anchor = datetime(2026, 11, 1, tzinfo=UTC)
    ids = {index: uuid4() for index in (0, 1, 2, 4, 5, 6, 7)}
    rows = {index: {"origin_point_id": identity,
                    "payload_state": "cleared" if index == 5 else "present",
                    "calculation_status": "uncomputed" if index == 4 else "computed"}
            for index, identity in ids.items()}

    def window(index):
        start = anchor + timedelta(seconds=10 * index)
        return start, start + timedelta(seconds=10)

    def inputs(_, starts, **kwargs):
        points = []
        for start in starts:
            index = (start - anchor) // timedelta(seconds=10)
            end = window(index)[1]
            points.append({"id": ids[index], "start_utc": start, "end_utc": end,
                "features": [{"key": "n", "value": None if index == 2 else index + 1,
                              "reason": "division_by_zero" if index == 2 else None}],
                "completeness": "complete", "completeness_reason": "observed", "event_count": 1,
                "evidence_refs": {"membership_count": 1}, "event_time_min": None, "event_time_max": None,
                "time_basis": "event_time"})
        return points

    history = DetectorHistoryService(SimpleNamespace(working_inputs=inputs),
        SimpleNamespace(read_budget=lambda _: None, warmup_window_states=lambda *_: rows),
        None, None, None)
    archive_start, archive_end = window(3)
    context = {
        "aggregate": {"skipped_ranges": [{"reason": "intentional_archive",
            "start_utc": archive_start.isoformat(), "end_utc": archive_end.isoformat()}]
            if archive_confirmed else []},
        "schedule": {"id": uuid4(), "anchor_utc": anchor, "duration_seconds": 10, "next_index": 8},
        "now": window(10)[1],
        "detector": {"history_mode": "manual", "history_start_utc": anchor, "history_end_utc": window(7)[1],
            "accelerated": False, "step_seconds": 10, "feature_keys": ["n"],
            "config": {"dimensions": 1, "sample_size": 2, "output_after": 2}},
    }
    import time
    chosen = history.sparse_selection(context, time.monotonic() + 5)
    if archive_confirmed:
        assert chosen.reason is None and chosen.plan["coverage_seconds"] == 40
        assert [item["point_id"] for item in chosen.inputs] == [str(ids[i]) for i in (0, 1, 6, 7)]
        assert [item["reason"] for item in chosen.exclusions] == [
            "feature_quality:n", "intentional_archive", "warmup_window_uncomputed", "warmup_history_cleaned"]
    else:
        assert chosen.reason == "warmup_canonical_coverage_missing" and chosen.plan is None
        assert chosen.affected_window["start_utc"] == archive_start

    context["detector"]["history_end_utc"] = window(8)[1]
    pending = history.sparse_selection(context, time.monotonic() + 5)
    assert pending.reason == "warmup_history_pending" and pending.plan is None
    assert pending.affected_window["start_utc"] == window(8)[0]


def test_utc_plan_and_overlap_coverage():
    anchor = datetime(2026, 1, 1, tzinfo=UTC)
    last_end = anchor + timedelta(days=5)
    last = index_at(anchor, 300, last_end) - 1
    plan = warmup_indices(last, 300, 5, 256, 256, True)
    assert len(plan["starts"]) == 512 and plan["complete"]
    assert plan["starts"][-1]+300 == (last_end-anchor).total_seconds()
    assert plan["starts"][1]-plan["starts"][0] == 5
    assert plan["starts"][-1]+300-plan["starts"][0] >= 8*300
    other = warmup_indices(index_at(anchor,300,last_end.astimezone())-1,300,5,256,256,True)
    assert other == plan


@pytest.mark.parametrize("mode,microseconds,expected", [
    ("legacy", 0, 100), ("after_warmup", 0, 16),
    ("now", 0, 20), ("now", 1, 21), ("custom", 0, 20), ("custom", 1, 21),
])
def test_evaluation_uses_first_acceptance_and_rounds_up_on_canonical_grid(mode, microseconds, expected):
    anchor = datetime(2026, 1, 1, tzinfo=UTC)
    chosen = anchor + timedelta(seconds=200, microseconds=microseconds)
    context = {"schedule": {"anchor_utc": anchor, "duration_seconds": 10, "online_start_index": 100},
        "detector": {"evaluation_mode": mode, "evaluation_start_utc": chosen,
            "first_start_requested_at": chosen, "start_requested_at": anchor + timedelta(hours=2)}}
    assert evaluation_start_index(context, {"cutoff": (anchor + timedelta(seconds=160)).isoformat()}) == expected


def test_custom_evaluation_refuses_changed_cutoff_without_moving_the_choice():
    anchor = datetime(2026, 1, 1, tzinfo=UTC)
    original = anchor + timedelta(seconds=20)
    schedule = {"anchor_utc": anchor, "duration_seconds": 10}
    detector = {"evaluation_mode": "custom", "evaluation_start_utc": original,
                "start_requested_at": anchor + timedelta(seconds=60)}
    with pytest.raises(DetectionError, match="evaluation_before_warmup"):
        evaluation_start_index({"schedule": schedule, "detector": detector},
            {"cutoff": (anchor + timedelta(seconds=30)).isoformat()})
    assert detector["evaluation_start_utc"] == original


def test_retention_protects_the_earliest_frozen_archive_of_independent_detectors():
    anchor = datetime(2026, 1, 1, tzinfo=UTC)
    schedule = {"anchor_utc": anchor, "duration_seconds": 10, "online_start_index": 300}
    config = {"dimensions": 1, "trees": 20, "sample_size": 2, "output_after": 2, "seed": 42}
    attempts, detectors = {}, []
    for first in (45, 14):
        identity, attempt_id = uuid4(), uuid4()
        start = anchor + timedelta(seconds=first * 10)
        cutoff = start + timedelta(seconds=40)
        accepted = anchor + timedelta(hours=5)
        detectors.append({"id": identity, "name": str(first), "execution_state": "starting", "state": "warming",
            "history_mode": "manual", "history_start_utc": start, "history_end_utc": cutoff,
            "evaluation_mode": "after_warmup", "config": config, "config_hash": digest(config),
            "feature_keys": ["count"], "accelerated": False, "step_seconds": 10,
            "checkpoint": None, "active_attempt_id": attempt_id})
        attempts[attempt_id] = {"detector_id": identity, "cutoff": cutoff, "status": "preparing",
            "plan": {"first_start": start.isoformat(), "cutoff": cutoff.isoformat(), "accepted_at": accepted.isoformat(),
                "evaluation_start_index": first + 4, "count": 4, "step": 10, "duration": 10}}
    result = protection_plan(schedule, detectors, attempts, 800, 800, lambda: None)
    assert result["keep_from_index"] == 14
    assert [item["protected_from_index"] for item in result["protected_by"]] == [45, 14]


@pytest.mark.parametrize("step", [0, -1, 301, True, 1.5])
def test_bad_step(step):
    with pytest.raises(ValueError, match="invalid_warmup_step"):
        warmup_indices(10000,300,step,256,256,True)


def test_plan_budget_and_short_history():
    with pytest.raises(EventTimeBudgetError, match="candidate_windows"):
        warmup_indices(59,604800,1,256,256,True)
    assert not warmup_indices(0,300,300,256,256,False)["complete"]


@pytest.mark.parametrize("change", ["missing", "extra", "duplicate", "order", "null", "bool", "reason", "invalid"])
def test_feature_quality(change):
    features = [{"key": "a", "value": 0, "reason": None, "invalid_count": 0},
                {"key": "b", "value": 3, "reason": None, "invalid_count": 0}]
    if change == "missing": features.pop()
    if change == "extra": features.append({"key": "c"})
    if change == "duplicate": features[1]["key"] = "a"
    if change == "order": features.reverse()
    if change == "null": features[0]["value"] = None
    if change == "bool": features[0]["value"] = True
    if change == "reason": features[0]["reason"] = "invalid"
    if change == "invalid": features[0]["invalid_count"] = 1
    with pytest.raises(ValueError):
        feature_vector(features, ["a", "b"], "complete")


@pytest.mark.parametrize("coverage", ["unknown", "interrupted", "unverified"])
def test_numeric_payload_never_promotes_coverage(coverage):
    with pytest.raises(DetectionError, match="coverage"):
        feature_vector([{"key": "n", "value": 0}], ["n"], coverage)
    assert feature_vector([{"key": "n", "value": 0}], ["n"], "complete") == [0]


@pytest.mark.parametrize("changes", [{"trees": 0}, {"sample_size": 0}, {"dimensions": 0},
                                    {"output_after": 1}, {"dimensions": 10000}])
def test_model_config_budget(changes):
    with pytest.raises(DetectionError):
        ModelConfig(**({"dimensions": 6} | changes))


def test_checkpoint_checksum_survives_jsonb_integral_exponent_expansion():
    import json
    from decimal import Decimal
    body = {"values": [float(2**60), 1e100, -0.0, 1e-100, 1.5]}
    # JSONB renders integral exponent numerals without an exponent; psycopg's
    # JSON decoder then returns Python ints. It must remain the same envelope.
    read_back = {"values": [int(Decimal(str(x))) if x.is_integer() else x
                            for x in body["values"]]}
    assert digest(body) == digest(read_back)
    assert json.loads(json.dumps(body))["values"][-2:] == read_back["values"][-2:]


def test_summary_counts_interval_union_without_treating_overlap_as_independence():
    start = datetime(2026, 1, 1, tzinfo=UTC)
    inputs = [{"start": (start + timedelta(seconds=i)).isoformat(),
               "end": (start + timedelta(seconds=i+10)).isoformat(),
               "completeness": "complete", "exact": [i], "ml_input": [i/2]}
              for i in range(3)]
    summary = warmup_summary({"plan": {"count": 3}, "inputs": inputs},
                             {"state": "ready", "reason": None})
    assert summary["eligible_windows"] == 3
    assert summary["eligible_coverage_seconds"] == 12
