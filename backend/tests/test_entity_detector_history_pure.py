"""Read-only entity warmup planning against canonical saved point projections."""

import json
import random
import time
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from app.detection.contracts import DetectionError, ModelConfig
from app.detection.entity import EntityConfig
from app.services.implementations.entity_detector_history import EntityDetectorHistoryService

BASE = datetime(2026, 12, 12, tzinfo=UTC)


class SavedPoints:
    def __init__(self, values):
        self.windows = {}
        self.points = []
        self.calls = []
        for index, by_entity in enumerate(values):
            self.windows[index] = {
                "origin_point_id": f"closure-{index}", "payload_state": "present",
                "calculation_status": "computed", "completeness": "complete",
                "completeness_reason": "closed", "evidence_refs": {},
            }
            for entity, value in by_entity.items():
                self.points.append({
                    "id": f"{entity}-{index}", "window_index": index, "entity_key": entity,
                    "value_type": "string", "value_json": f'"{entity}"', "event_count": 1,
                    "features": [{"key": "x", "value": value}],
                })
        self.points.sort(key=lambda item: (item["window_index"], item["entity_key"]))

    def entity_windows(self, _schedule_id, first, last):
        self.calls.append(("windows", first, last))
        return {index: self.windows[index] for index in range(first, last + 1)}

    def entity_points_range(self, _aggregate_id, first, last, after=None, limit=256):
        self.calls.append(("points", first, last, after, limit))
        return [item for item in self.points if first <= item["window_index"] <= last
                and (after is None or (item["window_index"], item["entity_key"]) > after)][:limit]


class CanonicalHistory:
    def __init__(self, repository=None):
        self.aggregates = self
        self.repository = repository

    @staticmethod
    def _history_limit(context, _deadline):
        detector = context["detector"]
        checked = None
        if detector["history_mode"] == "manual":
            checked = {"start_utc": detector["history_start_utc"],
                       "end_utc": detector["history_end_utc"]}
        last = int((context["now"] - BASE).total_seconds() // 60) - 1
        if checked:
            last = int((checked["end_utc"] - BASE).total_seconds() // 60) - 1
        last = min(last, context["schedule"]["next_index"] - 1)
        return checked, last, last, True

    @staticmethod
    def _read_budget(deadline):
        assert time.monotonic() < deadline

    @staticmethod
    def _base_problem(_schedule, rows, _archived, index):
        row = rows.get(index)
        if row is None:
            return "warmup_canonical_coverage_missing"
        if row["payload_state"] != "present":
            return "warmup_history_cleaned"
        return None if row["calculation_status"] == "computed" else "warmup_window_uncomputed"

    @staticmethod
    def _overlap_rule(_context):
        return object()

    def entity_overlap_inputs(self, _schedule_id, start, _end, indices, _compiled, _field, _budget):
        number = int((start - BASE).total_seconds() // 30)
        return ([{"entity_key": "alice", "value_type": "string", "value_json": '"alice"',
                  "event_count": 1, "features": [{"key": "x", "value": number}]}],
                [f"closure-{index}" for index in indices], "complete", [])


def context(count, *, manual=True):
    model = ModelConfig(dimensions=2, trees=20, sample_size=2, output_after=2)
    return {"aggregate": {"id": "aggregate", "kind": "entity", "source_type": "kafka",
                          "timezone": "UTC", "entity_field": "user.name", "skipped_ranges": [],
                          "rule": {"features": [{"key": "x", "name": "Count"}]}},
            "schedule": {"id": "schedule", "anchor_utc": BASE, "duration_seconds": 60,
                         "online_start_index": 0, "next_index": count},
            "detector": {"kind": "entity", "history_k": 2, "config": asdict(model),
                         "step_seconds": 60, "accelerated": False,
                         "allow_warmup_gaps": False, "include_time_of_day": False,
                         "history_mode": "manual" if manual else "automatic",
                         "history_start_utc": BASE if manual else None,
                         "history_end_utc": BASE + timedelta(minutes=count) if manual else None,
                         "evaluation_mode": "after_warmup",
                         "start_requested_at": BASE + timedelta(minutes=count + 1)},
            "now": BASE + timedelta(minutes=count + 1)}


def test_manual_plan_balances_two_entities_and_persists_exact_state_without_writes():
    repository = SavedPoints([
        {"alice": 0, "bob": 100}, {"alice": 0, "bob": 100},
        {"alice": 10, "bob": 101}, {"alice": 11, "bob": 110},
    ])
    planner = EntityDetectorHistoryService(repository, CanonicalHistory(), None)
    result = planner.plan(context(4), time.monotonic() + 5)
    assert result["reason"] is None
    assert result["history_check"]["status"] == "suitable"
    assert result["history_check"]["entity_history"]["selected_inputs"] == 4
    assert [(item["entity_key"], item["window_index"]) for item in result["inputs"]] == [
        ("alice", 2), ("bob", 2), ("alice", 3), ("bob", 3),
    ]
    assert result["inputs"][0]["exact"] == ["10", "10"]
    assert result["plan"]["evaluation_start_index"] == 4
    assert result["plan"]["cutoff"] == (BASE + timedelta(minutes=4)).isoformat()
    assert result["plan"]["entity_statuses_total"] == 2
    assert [item["status"] for item in result["plan"]["entity_statuses"]] == ["selected", "selected"]
    assert len(result["states"]) == 2
    assert result["states"][0]["state"]["initial"]["median"] == ["0"]
    assert len(result["history_check"]["available"]) == 1
    json.dumps(result["plan"])
    assert all(call[0] in {"windows", "points"} for call in repository.calls)


def test_preview_deviation_uses_norm_before_latest_training_point():
    repository = SavedPoints([{"alice": value} for value in (0, 2, 10, 20, 30, 40)])
    planner = EntityDetectorHistoryService(repository, CanonicalHistory(), None)
    result = planner.plan(context(6), time.monotonic() + 5)
    assert result["reason"] is None
    norm = result["history_check"]["entity_history"]["page"]["items"][0]["norms"][0]
    assert norm["actual"] == "40"
    assert norm["current_median"] == "25"
    assert norm["current_scale"] == "5"
    assert norm["deviation_current"] == "3"
    assert norm["period_start_utc"] == BASE + timedelta(minutes=3)
    assert norm["period_end_utc"] == BASE + timedelta(minutes=5)
    assert [sample["values"] for sample in result["states"][0]["state"]["recent"]] == [
        ["30"], ["40"]]


def test_auto_stops_at_nearest_sufficient_period_and_ignores_earlier_points():
    repository = SavedPoints([
        {"alice": -100}, {"alice": -99}, {"alice": -98},
        {"alice": 0}, {"alice": 0}, {"alice": 1}, {"alice": 2},
    ])
    planner = EntityDetectorHistoryService(repository, CanonicalHistory(), None)
    result = planner.plan(context(7, manual=False), time.monotonic() + 5)
    assert result["reason"] is None
    assert result["plan"]["first_start"] == (BASE + timedelta(minutes=1)).isoformat()
    assert result["plan"]["cutoff"] == (BASE + timedelta(minutes=7)).isoformat()
    assert [item["window_index"] for item in result["inputs"]] == [3, 4, 5, 6]


def test_manual_short_period_reports_insufficient_history_with_personal_progress():
    repository = SavedPoints([{"alice": 1}, {"alice": 2}, {"alice": 3}])
    planner = EntityDetectorHistoryService(repository, CanonicalHistory(), None)
    result = planner.plan(context(3), time.monotonic() + 5)
    assert result["reason"] == "warmup_period_insufficient"
    assert result["plan"] is None
    assert result["history_check"]["entity_history"]["observed_entities"] == 1
    assert result["history_check"]["entity_history"]["page"]["items"][0]["n"] == 2


def test_strict_gap_after_initial_norm_keeps_later_candidates():
    repository = SavedPoints([
        {"alice": 0}, {"alice": 0}, {}, {"alice": 10},
        {"alice": 11}, {"alice": 12}, {"alice": 13},
    ])
    planner = EntityDetectorHistoryService(repository, CanonicalHistory(), None)
    result = planner.plan(context(7), time.monotonic() + 5)
    assert result["reason"] is None
    assert result["plan"]["candidate_inputs"] == 4
    assert [row["window_index"] for row in result["inputs"]] == [3, 4, 5, 6]
    assert result["states"][0]["state"]["initial"]["sample_refs"] == [[0, "alice-0"], [1, "alice-1"]]


def test_reverse_candidate_count_matches_forward_personal_state_across_gaps():
    rng = random.Random(42)
    for allow_gaps in (False, True):
        for k in (1, 2, 4):
            settings = EntityConfig(k, ("x",), ModelConfig(dimensions=2, trees=20,
                                    sample_size=2, output_after=2), allow_gaps=allow_gaps,
                                    window_seconds=Decimal(60))
            for _ in range(10):
                windows = []
                for index in range(20):
                    items = []
                    for entity in ("alice", "bob"):
                        draw = rng.randrange(4)
                        if draw:
                            items.append({"id": f"{entity}-{index}", "entity_key": entity,
                                          "value_type": "string", "value_json": f'"{entity}"',
                                          "event_count": 1,
                                          "features": [{"key": "x", "value": index if draw > 1 else None,
                                                        **({"reason": "invalid"} if draw == 1 else {})}]})
                    left = BASE + timedelta(minutes=index)
                    windows.append({"start": left, "end": left + timedelta(minutes=1),
                                    "indices": [index], "base_closures": [], "problem": None,
                                    "completeness": "complete", "completeness_reason": "closed",
                                    "points": items})
                deadline = time.monotonic() + 10
                for first, reverse_counts, problem in EntityDetectorHistoryService._reverse_counts(
                        windows, settings, deadline):
                    assert problem is None
                    forward_counts = EntityDetectorHistoryService._simulate(
                        windows[first:], settings, deadline)[1]
                    assert {key: count for key, count in reverse_counts.items() if count} == {
                        key: count for key, count in forward_counts.items() if count}


def test_accelerated_selection_expands_training_inputs_for_union_coverage():
    repository = SavedPoints([{} for _ in range(9)])
    settings = context(9)
    settings["detector"]["accelerated"] = True
    settings["detector"]["step_seconds"] = 30
    planner = EntityDetectorHistoryService(repository, CanonicalHistory(repository), None)
    result = planner.plan(settings, time.monotonic() + 5)
    assert result["reason"] is None
    assert result["plan"]["selected_inputs"] == 8
    assert result["plan"]["coverage_seconds"] == 480
    assert len(result["inputs"]) == 8
    assert all(item["point_id"].startswith("overlap:") for item in result["inputs"])
    assert len(result["plan"]["window_starts"]) == 17


def test_manual_period_over_candidate_limit_is_rejected_without_truncation():
    repository = SavedPoints([])
    planner = EntityDetectorHistoryService(repository, CanonicalHistory(), None)
    result = planner.plan(context(4097), time.monotonic() + 5)
    assert result["reason"] == "resource_budget:warmup_windows"
    assert repository.calls == []


def test_status_details_are_paged_but_phase_indices_persist_for_all_entities():
    names = [f"e{i:03d}" for i in range(60)]
    repository = SavedPoints([
        {name: 0 for name in names}, {name: 0 for name in names},
        {name: index for index, name in enumerate(names)},
    ])
    planner = EntityDetectorHistoryService(repository, CanonicalHistory(), None)
    result = planner.plan(context(3), time.monotonic() + 5, search="e05", limit=5)
    assert result["reason"] is None
    assert result["plan"]["entity_statuses_total"] == 60
    assert result["plan"]["entity_statuses_truncated"] is True
    assert len(result["plan"]["entity_statuses"]) == 50
    assert len(result["plan"]["entity_selection"]) == 60
    assert result["plan"]["entity_selection"][-1]["learning_indices"] == [0, 1]
    assert result["plan"]["entity_selection"][-1]["candidate_indices"] == [2]
    assert result["plan"]["entity_selection"][-1]["selected_indices"] == [2]
    assert result["history_check"]["entity_history"]["page"]["total"] == 10
    assert len(result["history_check"]["entity_history"]["page"]["items"]) == 5


def test_accelerated_cohort_uses_temporal_spread_when_latest_inputs_overlap():
    windows = [{"start": BASE + timedelta(minutes=index),
                "end": BASE + timedelta(minutes=index + 1)} for index in range(16)]
    positions = {"alice": [0, 1, 2, 3, 12, 13, 14, 15],
                 "bob": [4, 5, 6, 7, 12, 13, 14, 15]}
    counts = {key: len(rows) for key, rows in positions.items()}
    cohort, selected, coverage = EntityDetectorHistoryService._temporal_cohort(
        counts, positions, 8, windows, time.monotonic() + 5, Decimal(480))
    assert cohort.quotas == (("alice", 4), ("bob", 4))
    assert selected == {"alice": {12, 13, 14, 15}, "bob": {4, 5, 6, 7}}
    assert coverage == Decimal(480)


def test_accelerated_selection_prefers_freshest_inputs_when_coverage_allows():
    windows = [{"start": BASE + timedelta(minutes=index),
                "end": BASE + timedelta(minutes=index + 1)} for index in range(32)]
    positions = {"alice": list(range(16)), "bob": list(range(20, 32))}
    cohort, selected, coverage = EntityDetectorHistoryService._temporal_cohort(
        {key: len(rows) for key, rows in positions.items()}, positions, 16,
        windows, time.monotonic() + 5, Decimal(480))
    assert cohort.quotas == (("alice", 8), ("bob", 8))
    assert selected == {"alice": set(range(8, 16)), "bob": set(range(24, 32))}
    assert coverage == Decimal(960)


def test_many_accelerated_candidates_use_freshest_feasible_suffix():
    windows = [{"start": BASE + timedelta(minutes=index),
                "end": BASE + timedelta(minutes=index + 1)} for index in range(80)]
    selected = EntityDetectorHistoryService._best_positions(
        list(range(80)), 40, [], windows, time.monotonic() + 5, Decimal(480))
    assert selected == tuple(range(40, 80))


def test_trailing_invalid_point_does_not_extend_actual_warmup_end_or_state():
    repository = SavedPoints([{"alice": value} for value in (0, 0, 1, 2, 3, 4, None)])
    repository.points[-1]["features"][0]["reason"] = "division_by_zero"
    planner = EntityDetectorHistoryService(repository, CanonicalHistory(), None)
    result = planner.plan(context(7), time.monotonic() + 5)
    assert result["reason"] is None
    assert result["plan"]["cutoff"] == (BASE + timedelta(minutes=6)).isoformat()
    assert result["plan"]["count"] == 6
    assert result["states"][0]["state"]["last_sequence_index"] == 5


def test_budget_limited_cohort_keeps_temporally_necessary_entities():
    windows = [{"start": BASE + timedelta(minutes=index),
                "end": BASE + timedelta(minutes=index + 1)} for index in range(8)]
    positions = {f"e{i:04d}": [7] for i in range(4096)}
    positions.update({f"z{i:04d}": [i] for i in range(8)})
    counts = {key: 1 for key in positions}
    cohort, selected, coverage = EntityDetectorHistoryService._temporal_cohort(
        counts, positions, 4096, windows, time.monotonic() + 30, Decimal(480))
    assert len(cohort.quotas) == 4096
    assert cohort.excluded_entities == 8
    assert {0, 1, 2, 3, 4, 5, 6, 7} == set().union(*selected.values())
    assert coverage == Decimal(480)


def test_accelerated_coverage_can_require_narrower_balanced_cohort():
    windows = [{"start": BASE + timedelta(minutes=index),
                "end": BASE + timedelta(minutes=index + 1)} for index in range(8)]
    positions = {"rich": list(range(8)),
                 **{f"poor{index}": [7] for index in range(8)}}
    counts = {key: len(rows) for key, rows in positions.items()}
    cohort, selected, coverage = EntityDetectorHistoryService._temporal_cohort(
        counts, positions, 8, windows, time.monotonic() + 5, Decimal(480))
    assert cohort.quotas == (("rich", 8),)
    assert cohort.excluded_entities == 8
    assert selected == {"rich": set(range(8))}
    assert coverage == Decimal(480)


def test_accelerated_exact_search_recovers_widest_cohort_from_greedy_counterexample():
    windows = [{"start": BASE + timedelta(minutes=index),
                "end": BASE + timedelta(minutes=index + 1)} for index in range(8)]
    positions = {"a": [0, 2, 3, 6, 7], "b": [0, 1, 2, 5, 7],
                 "c": [4, 6], "d": [3, 5]}
    cohort, selected, coverage = EntityDetectorHistoryService._temporal_cohort(
        {key: len(rows) for key, rows in positions.items()}, positions, 8,
        windows, time.monotonic() + 5, Decimal(480))
    assert cohort.quotas == (("a", 2), ("b", 2), ("c", 2), ("d", 2))
    assert cohort.total_inputs == 8
    assert set().union(*selected.values()) == set(range(8))
    assert coverage == Decimal(480)


def test_accelerated_width_priority_can_require_one_extra_input():
    windows = [{"start": BASE + timedelta(minutes=index),
                "end": BASE + timedelta(minutes=index + 1)} for index in range(8)]
    positions = {"a": [5, 6, 7], "b": [0, 1, 2],
                 "c": [1, 2], "d": [3, 4]}
    cohort, selected, coverage = EntityDetectorHistoryService._temporal_cohort(
        {key: len(rows) for key, rows in positions.items()}, positions, 8,
        windows, time.monotonic() + 5, Decimal(480))
    assert cohort.quotas == (("a", 3), ("b", 2), ("c", 2), ("d", 2))
    assert cohort.total_inputs == 9
    assert set().union(*selected.values()) == set(range(8))
    assert coverage == Decimal(480)


def test_accelerated_sparse_grid_covers_eight_durations_with_eight_inputs():
    windows = [{"start": BASE + timedelta(minutes=5 * index),
                "end": BASE + timedelta(minutes=5 * index + 10)}
               for index in range(15)]
    positions = {"alice": list(range(0, 15, 2))}
    cohort, selected, coverage = EntityDetectorHistoryService._temporal_cohort(
        {"alice": 8}, positions, 8, windows, time.monotonic() + 5, Decimal(4800))
    assert cohort.quotas == (("alice", 8),)
    assert cohort.total_inputs == 8
    assert selected == {"alice": set(range(0, 15, 2))}
    assert coverage == Decimal(4800)


def test_accelerated_cohort_can_be_wider_than_minimum_vector_count():
    windows = [{"start": BASE + timedelta(minutes=index),
                "end": BASE + timedelta(minutes=index + 1)} for index in range(10)]
    positions = {f"e{index:02d}": [index] for index in range(10)}
    cohort, selected, coverage = EntityDetectorHistoryService._temporal_cohort(
        {key: 1 for key in positions}, positions, 8,
        windows, time.monotonic() + 5, Decimal(480))
    assert len(cohort.quotas) == 10
    assert cohort.total_inputs == 10
    assert set().union(*selected.values()) == set(range(10))
    assert coverage == Decimal(600)


def test_auto_search_does_not_charge_unused_older_windows_to_materialized_budget():
    class OlderPayloadTooLarge(SavedPoints):
        def entity_points_range(self, aggregate_id, first, last, after=None, limit=256):
            if first < 20:
                raise DetectionError("resource_budget:warmup_input_bytes")
            return super().entity_points_range(aggregate_id, first, last, after, limit)

    values = [{} for _ in range(20)] + [{"alice": value} for value in (0, 0, 1, 2, 3, 4)]
    repository = OlderPayloadTooLarge(values)
    planner = EntityDetectorHistoryService(repository, CanonicalHistory(), None)
    result = planner.plan(context(26, manual=False), time.monotonic() + 5)
    assert result["reason"] is None
    assert result["plan"]["first_start"] == (BASE + timedelta(minutes=20)).isoformat()
