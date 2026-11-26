"""Strict persisted dependencies shared by manual and automatic protection.

No database or JVM is used here. A valid, self-contained saved input batch can
release its original canonical payloads; an incomplete attempt still pins its
immutable plan, irrespective of a newer aggregate tail.
"""

from datetime import datetime, timedelta

from .checkpoint import affine_transform, matches_ml_carrier, validate_checkpoint
from .contracts import DetectionError, digest, feature_vector, validate_persisted_config
from .history import (
    base_indices,
    coverage_seconds,
    evaluation_start_index,
    plan_windows,
    sparse_search_base,
)
from .numeric import Affine


def checkpoint_boundary(detector, check_budget):
    """Validate the existing envelope, mapper, affine, history and cursor."""
    check_budget()
    if detector["config_hash"] != digest(detector["config"], check_budget=check_budget):
        raise DetectionError("checkpoint_config_mismatch")
    validate_checkpoint(detector["checkpoint"], detector["config"], detector["feature_keys"],
                        detector["rule_hash"], check_budget=check_budget)
    consumed = detector["consumed_index"]
    evaluation = detector["evaluation_start_index"]
    if (type(evaluation) is not int or evaluation < 0
            or consumed is not None and (type(consumed) is not int or consumed < evaluation)):
        raise DetectionError("checkpoint_cursor_unavailable")
    return consumed + 1 if consumed is not None else evaluation


def attempt_bounds(detector, schedule, attempt, check_budget):
    """Validate the saved grid and return canonical bases and the evaluation start."""
    check_budget()
    if attempt["detector_id"] != detector["id"]:
        raise DetectionError("prepared_input_owner_mismatch")
    plan, config = attempt["plan"], validate_persisted_config(detector["config"])
    duration, step = schedule["duration_seconds"], detector["step_seconds"]
    expected = config.minimum_inputs if not detector["accelerated"] else max(
        config.minimum_inputs, 1 + (7 * duration + step - 1) // step)
    sparse = "window_starts" in plan
    if (any(type(plan[key]) is not int for key in ("count", "step", "duration", "evaluation_start_index"))
            or not 0 < plan["count"] <= 4096
            or (plan["count"] < config.minimum_inputs if sparse else plan["count"] != expected)
            or plan["duration"] != duration or plan["step"] != step
            or not 0 < step <= duration or not detector["accelerated"] and step != duration):
        raise DetectionError("warmup_plan_invalid")
    first, cutoff = datetime.fromisoformat(plan["first_start"]), datetime.fromisoformat(plan["cutoff"])
    if first.utcoffset() is None or cutoff.utcoffset() is None or attempt["cutoff"] != cutoff:
        raise DetectionError("warmup_plan_invalid")
    unit, anchor = timedelta(seconds=duration), schedule["anchor_utc"]
    distance = cutoff - anchor
    cutoff_index, remainder = divmod(distance, unit)
    mode = detector.get("evaluation_mode", "legacy")
    accepted = datetime.fromisoformat(plan["accepted_at"]) if mode != "legacy" else None
    if accepted is not None and accepted.utcoffset() is None:
        raise DetectionError("warmup_plan_invalid")
    if detector.get("history_mode") == "manual" and not (
            detector["history_start_utc"] <= first < cutoff <= detector["history_end_utc"]):
        raise DetectionError("warmup_plan_invalid")
    evaluation = evaluation_start_index({"detector": {**detector, "start_requested_at": accepted},
                                         "schedule": schedule}, plan)
    if first < anchor or plan["evaluation_start_index"] != evaluation:
        raise DetectionError("warmup_plan_invalid")
    if sparse:
        if not detector.get("allow_warmup_gaps") or len(plan["window_starts"]) != plan["count"]:
            raise DetectionError("warmup_plan_invalid")
        windows = list(plan_windows(plan))
        starts = [left for left, _ in windows]
        grid_cutoff = datetime.fromisoformat(plan["grid_cutoff"])
        step_delta = timedelta(seconds=step)
        if (grid_cutoff.utcoffset() is None or (grid_cutoff - anchor) % unit
                or starts != sorted(set(starts)) or starts[0] != first or windows[-1][1] != cutoff
                or cutoff > grid_cutoff or any((grid_cutoff - right) % step_delta for _, right in windows)
                or grid_cutoff - first > unit + 4095 * step_delta
                or plan["coverage_seconds"] != coverage_seconds(windows)
                or (detector["accelerated"] and coverage_seconds(windows) < 8 * duration)):
            raise DetectionError("warmup_plan_invalid")
        indices = base_indices(windows, anchor, duration)
    else:
        if remainder or cutoff != first + unit + timedelta(seconds=(expected - 1) * step):
            raise DetectionError("warmup_plan_invalid")
        indices = list(range((first - anchor) // unit, cutoff_index))
    if "base_closures" in plan:
        identities = plan["base_closures"]
        if ([row["window_index"] for row in identities] != indices
                or len({row["origin_point_id"] for row in identities}) != len(identities)):
            raise DetectionError("warmup_plan_invalid")
    elif sparse:
        raise DetectionError("warmup_plan_invalid")
    return indices[0], indices[-1], plan["evaluation_start_index"]


def pending_warmup_boundary(detector, schedule, attempt, check_budget):
    """Protect the bounded search until a self-contained batch is published."""
    if detector.get("allow_warmup_gaps", False):
        check_budget()
        if attempt["detector_id"] != detector["id"]:
            raise DetectionError("prepared_input_owner_mismatch")
        unit = timedelta(seconds=schedule["duration_seconds"])
        cutoff = datetime.fromisoformat(attempt["plan"]["cutoff"])
        index, remainder = divmod(cutoff - schedule["anchor_utc"], unit)
        if cutoff != attempt["cutoff"] or index < 0 or remainder:
            raise DetectionError("warmup_plan_invalid")
        if attempt["plan"].get("sparse_pending") is True:
            # No available automatic tail at acceptance means that the first
            # future search could start anywhere from the beginning of the grid.
            return sparse_search_base(detector, schedule, index - 1) if index else 0
        # Earlier releases could write a strict preliminary plan for a sparse
        # request. Keep both that plan's dependencies and the older search tail.
        first, _, evaluation = attempt_bounds(detector, schedule, attempt, check_budget)
        return min(first, evaluation, sparse_search_base(detector, schedule, index - 1))
    first, _, evaluation = attempt_bounds(detector, schedule, attempt, check_budget)
    return min(first, evaluation)


def unplanned_sparse_boundary(detector, schedule, last):
    if detector.get("first_start_requested_at") is not None and detector.get("history_mode") != "manual":
        # An older accepted request may have no persisted search cutoff.
        return 0
    return sparse_search_base(detector, schedule, last)


def prepared_boundary(detector, schedule, attempt, check_budget):
    """Only an exact valid batch releases the canonical source of preparation."""
    _, _, evaluation = attempt_bounds(detector, schedule, attempt, check_budget)
    inputs = attempt["inputs"]
    if (attempt["status"] != "prepared" or len(inputs) != attempt["plan"]["count"]
            or attempt["inputs_hash"] != digest(inputs, check_budget=check_budget)):
        raise DetectionError("prepared_input_hash_mismatch")
    check_budget()
    transform = affine_transform(inputs[0]["affine"], len(detector["feature_keys"]), check_budget)
    bases = attempt["plan"].get("base_closures")
    by_index = {row["window_index"]: row["origin_point_id"] for row in bases} if bases is not None else None
    unit = timedelta(seconds=attempt["plan"]["duration"])
    rows = []
    for item, (start, end) in zip(inputs, plan_windows(attempt["plan"]), strict=True):
        check_budget()
        values = feature_vector(item["features"], detector["feature_keys"], item["completeness"],
                                item.get("evidence"),
                                include_empty_windows=detector.get("include_empty_windows", True),
                                allow_empty_incomplete=detector.get("allow_empty_incomplete", False))
        if (item["basis"] != "event_time" or datetime.fromisoformat(item["start"]) != start
                or datetime.fromisoformat(item["end"]) != end or item.get("quality_reason")
                or item["exact"] != values or not matches_ml_carrier(
                    transform.convert(values, check_budget=check_budget), item["ml_input"],
                    check_budget=check_budget)):
            raise DetectionError("prepared_input_incomplete")
        if by_index is not None:
            left, right = ((start - schedule["anchor_utc"]) // unit,
                (end - schedule["anchor_utc"] - timedelta(microseconds=1)) // unit)
            if detector["accelerated"] and detector["step_seconds"] < attempt["plan"]["duration"]:
                if item["evidence"]["base_closures"] != [by_index[i] for i in range(left, right + 1)]:
                    raise DetectionError("prepared_input_identity_mismatch")
            elif item["point_id"] != by_index[left]:
                raise DetectionError("prepared_input_identity_mismatch")
        rows.append(values)
    # This is the same fixed transform used by preparation, not an arbitrary
    # affine that merely agrees with a corrupted ml_input field.
    if Affine.fit(rows, check_budget=check_budget) != transform:
        raise DetectionError("prepared_input_transform_mismatch")
    return evaluation
