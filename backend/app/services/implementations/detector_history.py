"""Warmup uses closed canonical snapshots; overlap never imports late events."""

import time
from contextlib import nullcontext
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from ...aggregation.budget import estimate
from ...aggregation.event_time import (
    MAX_MODEL_CANDIDATES,
    MAX_SNAPSHOT_BYTES,
    EventTimeBudgetError,
    OperationBudget,
    bounds,
    index_at,
    warmup_indices,
)
from ...aggregation.results import interpret_result
from ...aggregation.rules import AggregateRule, Limits, RuleError, compile_rule
from ...detection.contracts import (
    DetectionError,
    StaleCandidate,
    canonical_size,
    feature_vector,
    model_config_from_options,
    no_values_default,
)
from ...detection.execution import feature_error_info
from ...detection.history import (
    WARMUP_WAITING_REASONS,
    base_indices,
    coverage_seconds,
    evaluation_start_index,
    plan_windows,
    quality_warnings,
)
from ...detection.numeric import Affine, NumericQualityError, variable_history
from ...repositories.protocols import UnitOfWork
from ...repositories.protocols.aggregates import AggregateRepository
from ...repositories.protocols.detectors import DetectorRepository

_INCOMPLETE_WINDOW_MESSAGES = {
    "input_interrupted": "Зафиксировано прерывание сбора событий.",
    "known_source_or_processing_stop": "Зафиксирована остановка источника событий или их обработки.",
    "known_delivery_gap": "Зафиксирован разрыв доставки событий.",
    "processing_failures": "Зафиксированы ошибки при обработке событий.",
    "event_time_exclusions": "Часть событий исключена из расчёта окна.",
    "delivery_backlog": "Зафиксировано отставание доставки или обработки событий.",
}


def _input_quality_message(reason, item):
    if reason.startswith("coverage:"):
        detail = _INCOMPLETE_WINDOW_MESSAGES.get(
            item["reason"] if item else None,
            "Полнота исходных событий в окне не подтверждена.",
        )
        empty = item is not None and (item.get("evidence") or {}).get("membership_count") == 0
        if empty:
            return ("В сохранённом снимке окна нет событий, а его полнота не подтверждена. "
                    f"{detail} Выберите другой период.")
        return f"{detail} Выберите период с доступными данными о составе окон."
    if reason.startswith("feature_quality:"):
        issue = feature_error_info(reason, item["features"]) if item else None
        if issue:
            return issue["message"] + " Проверьте значения в карточке агрегата."
        return ("У признака нет корректного результата или есть ошибки "
                "во входных данных. Проверьте значения в карточке агрегата.")
    if reason.startswith(("non_numeric:", "non_finite:")):
        return ("В окне нет конечного числового значения указанного признака. "
                "Проверьте значения в карточке агрегата.")
    return None


def span(start, end):
    return {"start_utc": start, "end_utc": end}


@dataclass
class HistorySelection:
    checked: dict | None
    required: dict | None
    count: int
    plan: dict | None = None
    reason: str | None = None
    affected_window: dict | None = None
    inputs: list[dict] = field(default_factory=list)
    exclusions: list[dict] = field(default_factory=list)
    affected_feature: str | None = None
    affected_input: dict | None = None


class WindowInputError(DetectionError):
    def __init__(self, reason, start, end):
        super().__init__(reason)
        self.window = span(start, end)


def input_snapshot(point, basis="event_time"):
    if point.get("calculation_status", "computed") != "computed":
        raise DetectionError("warmup_window_uncomputed")
    return {"point_id": str(point["id"]) if point.get("id") else None,
            "start": point["start_utc"].isoformat(), "end": point["end_utc"].isoformat(),
            "features": point["features"], "completeness": point["completeness"],
            "reason": point["completeness_reason"], "evidence": point["evidence_refs"],
            "basis": basis, "event_count": point["event_count"],
            "event_time_min": point["event_time_min"].isoformat() if point["event_time_min"] else None,
            "event_time_max": point["event_time_max"].isoformat() if point["event_time_max"] else None}


class DetectorHistoryService:
    def __init__(self, repository: DetectorRepository, aggregates: AggregateRepository,
                 evidence, uow: UnitOfWork, catalog, limits=Limits()):
        self.repository, self.aggregates, self.evidence = repository, aggregates, evidence
        self.uow, self.catalog, self.limits = uow, catalog, limits

    @staticmethod
    def settings(context, config, accelerated, step):
        aggregate, schedule = context["aggregate"], context["schedule"]
        if aggregate["source_type"] != "kafka":
            raise DetectionError("own_source_required")
        keys = [feature["key"] for feature in aggregate["rule"]["features"]]
        options = {"dimensions": len(keys)} | (config or {})
        model = model_config_from_options(options)
        if model.dimensions != len(keys) or len(set(keys)) != len(keys):
            raise DetectionError("feature_order_or_dimension")
        if type(accelerated) is not bool:
            raise DetectionError("invalid_warmup_mode")
        duration = schedule["duration_seconds"]
        step = step if accelerated else duration
        if type(step) is not int or not 0 < step <= duration:
            raise DetectionError("invalid_warmup_step")
        if accelerated and 1 + (7 * duration + step - 1) // step > MAX_MODEL_CANDIDATES:
            raise DetectionError("resource_budget:warmup_windows")
        return model, keys, step

    def _read_budget(self, deadline):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise EventTimeBudgetError("operation_seconds")
        self.aggregates.read_budget(max(1, int(remaining * 1000)))

    def plan(self, context, deadline, *, snapshot=True):
        with self.uow.read_snapshot() if snapshot else nullcontext():
            if context["detector"].get("evaluation_mode", "legacy") == "legacy":
                return self._legacy_plan(context, deadline)
            selected = self._selection(context, deadline)
            if selected.reason:
                raise DetectionError(selected.reason)
            plan = selected.plan
            plan["evaluation_start_index"] = evaluation_start_index(context, plan)
            return plan

    def _window_offsets(self, context, last):
        detector, schedule = context["detector"], context["schedule"]
        try:
            return warmup_indices(last, schedule["duration_seconds"], detector["step_seconds"],
                detector["config"]["sample_size"], detector["config"]["output_after"], detector["accelerated"])
        except EventTimeBudgetError as error:
            raise DetectionError("resource_budget:warmup_windows") from error

    def _legacy_plan(self, context, deadline):
        d, s = context["detector"], context["schedule"]
        self._read_budget(deadline)
        last = self.aggregates.canonical_last_index(s["id"])
        if last is None:
            raise DetectionError("insufficient_history")
        plan = self._window_offsets(context, last)
        if not plan["complete"]:
            raise DetectionError("insufficient_history")
        self._read_budget(deadline)
        closures = self.aggregates.warmup_closures(s["id"], plan["base_first"], plan["base_last"])
        if len(closures) != plan["base_last"] - plan["base_first"] + 1:
            raise DetectionError("warmup_canonical_coverage_missing")
        cutoff = s["anchor_utc"] + timedelta(seconds=plan["cutoff_seconds"])
        first = s["anchor_utc"] + timedelta(seconds=plan["starts"][0])
        return {**self._plan_document(first, cutoff, plan["count"], d["step_seconds"],
                                      s["duration_seconds"], closures),
                "evaluation_start_index": max(s["online_start_index"], last + 1)}

    @staticmethod
    def _plan_document(first, cutoff, count, step, duration, closures):
        return {"first_start": first.isoformat(), "cutoff": cutoff.isoformat(),
                "count": count, "step": step, "duration": duration,
                "coverage_seconds": duration + (count - 1) * step, "base_closures": closures}

    def _history_limit(self, context, deadline):
        d, s = context["detector"], context["schedule"]
        anchor, duration = s["anchor_utc"], s["duration_seconds"]
        manual = d.get("history_mode") == "manual"
        checked = span(d["history_start_utc"], d["history_end_utc"]) if manual else None
        completed_last = index_at(anchor, duration, context["now"]) - 1
        last = completed_last
        available_last = None
        if manual:
            last = index_at(anchor, duration, checked["end_utc"]) - 1
        else:
            if d.get("evaluation_mode") == "now":
                accepted = d.get("first_start_requested_at") or d.get("start_requested_at") or context["now"]
                last = min(last, index_at(anchor, duration, accepted) - 1)
            self._read_budget(deadline)
            available_last = self.aggregates.canonical_last_index(s["id"], last)
            if available_last is not None:
                last = available_last
        return checked, completed_last, last, manual or available_last is not None

    def pending_sparse_plan(self, context, deadline):
        # Pin the oldest possible dependencies without selecting or reading
        # input payloads under the schedule lock held by the start command.
        _, _, last, available = self._history_limit(context, deadline)
        schedule, detector = context["schedule"], context["detector"]
        cutoff = schedule["anchor_utc"] + timedelta(
            seconds=(max(0, last + 1) if available else 0) * schedule["duration_seconds"])
        return {"sparse_pending": True, "cutoff": cutoff.isoformat(),
                "count": model_config_from_options(detector["config"]).minimum_inputs}

    def _selection(self, context, deadline):
        d, s = context["detector"], context["schedule"]
        anchor, duration, step = s["anchor_utc"], s["duration_seconds"], d["step_seconds"]
        checked, completed_last, last, available = self._history_limit(context, deadline)
        manual = checked is not None
        offsets = self._window_offsets(context, last)
        count = offsets["count"]
        coverage = duration + (count - 1) * step
        try:
            cutoff = anchor + timedelta(seconds=offsets["cutoff_seconds"])
            first = cutoff - timedelta(seconds=coverage)
        except OverflowError:
            return HistorySelection(checked, None, count, reason="insufficient_history")
        required = span(first, cutoff)
        if not manual and available:
            checked = span(max(anchor, first), cutoff)
        result = HistorySelection(checked, required, count)
        if manual and first < checked["start_utc"]:
            result.reason = "warmup_period_insufficient"
        elif not offsets["complete"] or not available:
            result.reason = "insufficient_history"
        elif last > completed_last:
            result.reason = "warmup_history_pending"
        if result.reason:
            return result

        self._read_budget(deadline)
        first_base = offsets["base_first"]
        rows = self.aggregates.warmup_window_states(s["id"], first_base, last)
        last_closed = max(rows, default=first_base - 1)
        closures = []
        for index in range(first_base, last + 1):
            row = rows.get(index)
            if row is None:
                latest = last_closed
                if manual and index > latest:
                    self._read_budget(deadline)
                    tail = self.aggregates.canonical_last_index(s["id"])
                    if tail is not None:
                        latest = max(latest, tail)
                result.reason = ("warmup_history_pending" if index > latest
                                 else "warmup_canonical_coverage_missing")
            elif row["payload_state"] == "cleared":
                result.reason = "warmup_history_cleaned"
            elif row["payload_state"] != "present":
                result.reason = "warmup_canonical_coverage_missing"
            elif row["calculation_status"] != "computed":
                result.reason = "warmup_window_uncomputed"
            if result.reason:
                result.affected_window = span(*bounds(anchor, duration, index))
                return result
            closures.append({"origin_point_id": str(row["origin_point_id"]), "window_index": index})
        result.plan = self._plan_document(first, cutoff, count, step, duration, closures)
        accepted = d.get("start_requested_at")
        if accepted is not None:
            result.plan["accepted_at"] = accepted.isoformat()
        return result

    @staticmethod
    def _base_problem(schedule, rows, archived, index):
        row = rows.get(index)
        if row is None:
            left, right = bounds(schedule["anchor_utc"], schedule["duration_seconds"], index)
            if any(start <= left and end >= right for start, end in archived):
                return "intentional_archive"
            if index >= schedule["next_index"]:
                return "warmup_history_pending"
            return "warmup_canonical_coverage_missing"
        if row["payload_state"] == "cleared":
            return "warmup_history_cleaned"
        if row["payload_state"] != "present":
            return "warmup_canonical_coverage_missing"
        if row["calculation_status"] != "computed":
            return "warmup_window_uncomputed"
        return None

    def sparse_selection(self, context, deadline, *, strict=False):
        """Search backwards on the same UTC grid, with a bounded candidate count."""
        d, s = context["detector"], context["schedule"]
        anchor, duration, step = s["anchor_utc"], s["duration_seconds"], d["step_seconds"]
        unit, delta = timedelta(seconds=duration), timedelta(seconds=step)
        minimum = model_config_from_options(d["config"]).minimum_inputs
        coverage_min = 8 * duration if d["accelerated"] else 0
        count = self._window_offsets(context, 0)["count"] if strict else minimum
        checked, completed_last, last, available = self._history_limit(context, deadline)
        selected = HistorySelection(checked, None, count)
        if not available or last < 0:
            selected.reason = "insufficient_history"
            return selected
        cutoff = anchor + (last + 1) * unit
        lower = max(anchor, checked["start_utc"]) if checked else anchor
        if last > completed_last:
            selected.reason = "warmup_history_pending"
            selected.affected_window = span(cutoff - unit, cutoff)
            return selected
        limit = count if strict else MAX_MODEL_CANDIDATES
        possible = max(0, (cutoff - unit - lower) // delta + 1)
        candidates = min(limit, possible)
        if not candidates:
            selected.reason = "warmup_period_insufficient" if checked else "insufficient_history"
            return selected
        oldest = cutoff - unit - (candidates - 1) * delta
        first_base = index_at(anchor, duration, oldest)
        self._read_budget(deadline)
        bases = self.aggregates.warmup_window_states(s["id"], first_base, last)
        archived = [(datetime.fromisoformat(item["start_utc"]), datetime.fromisoformat(item["end_utc"]))
                    for item in context["aggregate"].get("skipped_ranges", [])
                    if item["reason"] == "intentional_archive"]
        problems = {i: self._base_problem(s, bases, archived, i) for i in range(first_base, last + 1)}
        compiled = self._overlap_rule(context) if step < duration else None
        budget = OperationBudget(max(0, deadline - time.monotonic()))
        size, coverage, oldest_used, scanned = 2, 0, None, cutoff
        for offset in range(0, candidates, 32):
            starts = [cutoff - unit - n * delta for n in range(offset, min(offset + 32, candidates))]
            working = {}
            if compiled is None:
                present = [left for left in starts if not problems[index_at(anchor, duration, left)]]
                if present:
                    working = {point["start_utc"]: point for point in self.repository.working_inputs(
                        s["id"], present, before_read=lambda: self._read_budget(deadline))}
            for left in starts:
                budget.check()
                scanned, right = left, left + unit
                indices = base_indices([(left, right)], anchor, duration)
                reasons = [problems[index] for index in indices if problems[index]]
                reason = next((code for code in reasons if code in WARMUP_WAITING_REASONS),
                              reasons[0] if reasons else None)
                item = feature = None
                if reason is None:
                    try:
                        if compiled is not None:
                            item = self._overlap_input(s, compiled, left, right, indices, budget)
                        elif left in working:
                            item = input_snapshot(working[left], working[left]["time_basis"])
                        else:
                            raise DetectionError("warmup_canonical_coverage_missing")
                        self._assess_input(d, item)
                    except DetectionError as error:
                        reason = str(error)
                        if reason.startswith("feature_quality:"):
                            feature = reason.removeprefix("feature_quality:")
                    except NumericQualityError as error:
                        reason, feature = str(error), d["feature_keys"][error.coordinate]
                if reason is not None:
                    selected.exclusions.append({**span(left, right), "reason": reason, "feature": feature,
                                                 "message": _input_quality_message(reason, item)})
                    if strict or reason in WARMUP_WAITING_REASONS:
                        selected.reason, selected.affected_window = reason, span(left, right)
                        selected.affected_feature, selected.affected_input = feature, item
                        break
                    continue
                size += canonical_size(item, check_budget=budget.check) + bool(selected.inputs)
                if size > MAX_SNAPSHOT_BYTES:
                    raise DetectionError("resource_budget:warmup_input_bytes")
                selected.inputs.append(item)
                coverage += min(duration, (oldest_used - left).total_seconds()) if oldest_used else duration
                oldest_used = left
                if len(selected.inputs) >= count and coverage >= coverage_min:
                    break
            if selected.reason or (len(selected.inputs) >= count and coverage >= coverage_min):
                break
        selected.inputs.reverse()
        selected.exclusions.reverse()
        selected.checked = checked or span(scanned, cutoff)
        if selected.reason:
            return selected
        if not strict and possible > limit and (len(selected.inputs) < count or coverage < coverage_min):
            selected.reason = "resource_budget:warmup_windows"
        elif len(selected.inputs) < count:
            selected.reason = "insufficient_history"
        elif coverage < coverage_min:
            selected.reason = "insufficient_actual_coverage"
        if selected.reason:
            return selected
        windows = [(datetime.fromisoformat(item["start"]), datetime.fromisoformat(item["end"]))
                   for item in selected.inputs]
        first, end = windows[0][0], windows[-1][1]
        ids = base_indices(windows, anchor, duration)
        closures = [{"origin_point_id": str(bases[index]["origin_point_id"]), "window_index": index}
                    for index in ids]
        selected.required = span(first, end)
        selected.plan = {**self._plan_document(first, end, len(windows), step, duration, closures),
                         "window_starts": [left.isoformat() for left, _ in windows],
                         "grid_cutoff": cutoff.isoformat(), "coverage_seconds": coverage,
                         "skipped_windows": len(selected.exclusions)}
        if d.get("start_requested_at") is not None:
            selected.plan["accepted_at"] = d["start_requested_at"].isoformat()
        selected.inputs, selected.reason, selected.affected_input, selected.affected_feature = self._validate_inputs(
            context, selected.plan, deadline, selected.inputs, check_variation=True)
        return selected

    def _available_spans(self, context, checked, deadline):
        if checked is None:
            return [], False
        s = context["schedule"]
        anchor, duration = s["anchor_utc"], s["duration_seconds"]
        first = max(0, index_at(anchor, duration, checked["start_utc"]))
        # The viewport can clip a stored window; warmup itself still uses full windows.
        last_touched = index_at(anchor, duration, checked["end_utc"] - timedelta(microseconds=1))
        last_closed = index_at(anchor, duration, context["now"]) - 1
        self._read_budget(deadline)
        indices = self.aggregates.warmup_present_indices(s["id"], first, min(last_touched, last_closed),
                                                       MAX_MODEL_CANDIDATES + 1)
        ranges = []
        for index in reversed(indices[:MAX_MODEL_CANDIDATES]):
            left, right = bounds(anchor, duration, index)
            right = min(right, checked["end_utc"])
            if ranges and ranges[-1]["end_utc"] == left:
                ranges[-1]["end_utc"] = right
            else:
                ranges.append(span(max(left, checked["start_utc"]), right))
        return ranges, len(indices) > MAX_MODEL_CANDIDATES

    def diagnose(self, context, deadline):
        detector = context["detector"]
        sparse = detector.get("allow_warmup_gaps", False)
        selected = self.sparse_selection(context, deadline) if sparse else self._selection(context, deadline)
        plan = selected.plan
        schedule = context["schedule"]
        reason, affected_window = selected.reason, selected.affected_window
        affected_feature, affected_input = selected.affected_feature, selected.affected_input
        evaluation_reason = first_evaluation = None
        inputs, exclusions = selected.inputs, selected.exclusions
        if not sparse and plan is None:
            partial = self.sparse_selection(context, deadline, strict=True)
            inputs, exclusions = partial.inputs, partial.exclusions
        available, truncated = self._available_spans(context, selected.checked, deadline)
        if plan is not None and (not sparse or reason is None):
            try:
                index = evaluation_start_index(context, plan)
                first_evaluation, _ = bounds(schedule["anchor_utc"], schedule["duration_seconds"], index)
            except DetectionError as error:
                evaluation_reason = str(error)
        if plan is not None and not sparse:
            try:
                inputs = self._read_inputs(context, plan, deadline)
                inputs, reason, affected_input, affected_feature = self._validate_inputs(
                    context, plan, deadline, inputs, check_variation=True)
                if affected_input is not None:
                    affected_window = span(datetime.fromisoformat(affected_input["start"]),
                                           datetime.fromisoformat(affected_input["end"]))
            except WindowInputError as error:
                reason, affected_window = str(error), error.window
            except DetectionError as error:
                reason = str(error)
            except EventTimeBudgetError as error:
                if error.factor == "operation_seconds":
                    raise
                factor = "warmup_input_bytes" if error.factor == "overlap_input_bytes" else error.factor
                reason = f"resource_budget:{factor}"
            except RuleError as error:
                reason = (f"resource_budget:{error.path}" if error.code == "resource_budget_exceeded"
                          else "history_quality")
        for item in inputs:
            if problem := item.get("quality_reason"):
                issue = feature_error_info(problem, item["features"])
                exclusions.append({"start_utc": item["start"], "end_utc": item["end"],
                    "reason": problem, "feature": issue["key"] if issue else None,
                    "message": _input_quality_message(problem, item)})
        if affected_window and not affected_input and not any(
                (exclusion["start_utc"] == affected_window["start_utc"]
                 and exclusion["end_utc"] == affected_window["end_utc"])
                for exclusion in exclusions):
            # A structural failure may have no materialized input.
            exclusions.append({**affected_window, "reason": reason, "feature": affected_feature, "message": None})
        eligible = [(datetime.fromisoformat(item["start"]), datetime.fromisoformat(item["end"]))
                    for item in inputs if "exact" in item and not item.get("quality_reason")]
        minimum = model_config_from_options(detector["config"]).minimum_inputs if sparse else selected.count
        return {"status": "unsuitable" if reason else "suitable", "reason": reason,
                "checked_at": context["now"], "anchor_utc": schedule["anchor_utc"],
                "duration_seconds": schedule["duration_seconds"], "step_seconds": context["detector"]["step_seconds"],
                "required_windows": minimum, "checked": selected.checked, "required": selected.required,
                "planned": selected.required if plan is not None and reason is None else None, "available": available,
                "available_truncated": truncated, "coverage_ok": plan is not None,
                "first_evaluation_start_utc": first_evaluation, "evaluation_reason": evaluation_reason,
                "affected_window": affected_window, "affected_feature": affected_feature,
                "warnings": quality_warnings(inputs), "selected": [span(left, right) for left, right in eligible],
                "exclusions": exclusions, "eligible_windows": len(eligible),
                "zeroed_windows": sum(bool(item.get("zeroed_features")) for item in inputs),
                "eligible_coverage_seconds": coverage_seconds(eligible),
                "required_coverage_seconds": 8 * schedule["duration_seconds"] if detector["accelerated"] else 0,
                "quality_message": _input_quality_message(reason, affected_input) if reason else None}

    def revalidate_plan(self, context, plan, deadline):
        """Called while schedule -> detector locks still protect publication."""
        anchor, duration = context["schedule"]["anchor_utc"], plan["duration"]
        first = (datetime.fromisoformat(plan["first_start"]) - anchor) // timedelta(seconds=duration)
        last = index_at(anchor, duration, datetime.fromisoformat(plan["cutoff"]) - timedelta(microseconds=1))
        self._read_budget(deadline)
        if "window_starts" in plan:
            actual = self.aggregates.warmup_window_states(context["schedule"]["id"], first, last)
            for identity in plan["base_closures"]:
                row = actual.get(identity["window_index"])
                if (row is None or row["payload_state"] != "present" or row["calculation_status"] != "computed"
                        or str(row["origin_point_id"]) != identity["origin_point_id"]):
                    raise StaleCandidate("warmup_plan_payload_changed")
            return
        actual = self.aggregates.warmup_closures(context["schedule"]["id"], first, last)
        if len(actual) != last-first+1 or ("base_closures" in plan and actual != plan["base_closures"]):
            raise StaleCandidate("warmup_plan_payload_changed")

    def materialize(self, context, attempt, deadline):
        plan = attempt["plan"]
        with self.uow.read_snapshot():
            self._read_budget(deadline)
            fresh, saved = self.repository.history_metadata(context["detector"]["id"], attempt["id"])
            if (fresh["aggregate"]["execution_mode"] != "current"
                    or fresh["aggregate"]["state"] != "active" or fresh["schedule"]["paused"]
                    or fresh["schedule"]["active_cleanup_id"]
                    or fresh["schedule"]["execution_generation"] != context["schedule"]["execution_generation"]
                    or fresh["detector"]["revision"] != context["detector"]["revision"]
                    or saved["plan"] != plan):
                raise StaleCandidate("stale_warmup_candidate")
            inputs = self._read_inputs(context, plan, deadline)
        inputs, reason, _, _ = self._validate_inputs(context, plan, deadline, inputs,
            check_variation=context["detector"].get("evaluation_mode", "legacy") != "legacy")
        return inputs, reason

    def _read_inputs(self, context, plan, deadline):
        budget = OperationBudget(max(0, deadline - time.monotonic()))
        windows = list(plan_windows(plan))
        schedule = context["schedule"]
        if plan["step"] == plan["duration"]:
            working = self.repository.working_inputs(schedule["id"], [left for left, _ in windows],
                before_read=lambda: self._read_budget(deadline))
            points = {point["start_utc"]: point for point in working}
            inputs = []
            for start, end in windows:
                point = points.get(start)
                if point is None:
                    raise WindowInputError("warmup_canonical_coverage_missing", start, end)
                if point.get("calculation_status", "computed") != "computed":
                    raise WindowInputError("warmup_window_uncomputed", start, end)
                inputs.append(input_snapshot(point, point["time_basis"]))
            return inputs

        compiled = self._overlap_rule(context)
        anchor = schedule["anchor_utc"]
        inputs, size = [], 2
        for start, end in windows:
            first = index_at(anchor, plan["duration"], start)
            last = index_at(anchor, plan["duration"], end - timedelta(microseconds=1))
            try:
                item = self._overlap_input(schedule, compiled, start, end, list(range(first, last + 1)), budget)
            except DetectionError as error:
                raise WindowInputError(str(error), start, end) from error
            size += canonical_size(item, check_budget=budget.check) + bool(inputs)
            if size > MAX_SNAPSHOT_BYTES:
                raise DetectionError("resource_budget:warmup_input_bytes")
            inputs.append(item)
        return inputs

    def _overlap_rule(self, context):
        return compile_rule(AggregateRule.model_validate(context["aggregate"]["rule"]), self.catalog, self.limits)

    def _overlap_input(self, schedule, compiled, start, end, indices, budget):
        duration = schedule["duration_seconds"]
        statistics, identities, completeness, reasons = self.aggregates.overlap_statistics(
            schedule["id"], start, end, indices, compiled, budget)
        estimate(compiled, statistics.observed_rows, statistics.observed_rows,
                 duration, self.limits, False, statistics.observed_width)
        values = interpret_result(statistics, compiled, duration, check_budget=budget.check)
        return input_snapshot({"start_utc": start, "end_utc": end, **values,
            "completeness": completeness,
            "completeness_reason": reasons[0] if reasons else "closed_membership_overlap",
            "evidence_refs": {"base_closures": [str(identity) for identity in identities],
                              "membership_count": statistics.observed_rows,
                              "completeness_reasons": reasons}}, "event_time")

    @staticmethod
    def _assess_input(detector, item):
        item["exact"] = feature_vector(item["features"], detector["feature_keys"], item["completeness"],
            item.get("evidence"), include_empty_windows=detector.get("include_empty_windows", True),
            allow_empty_incomplete=detector.get("allow_empty_incomplete", False))
        if item["completeness"] != "complete":
            item["warning_reasons"] = item["evidence"].get("completeness_reasons") or [item["reason"]]
        zeroed = [feature["key"] for feature in item["features"] if no_values_default(feature)]
        if zeroed:
            item["zeroed_features"] = zeroed

    def _validate_inputs(self, context, plan, deadline, inputs, *, check_variation):
        budget = OperationBudget(max(0, deadline - time.monotonic()))
        check_budget = budget.check
        reason = None
        affected_input = affected_feature = None
        keys = context["detector"]["feature_keys"]
        for item in inputs:
            check_budget()
            try:
                self._assess_input(context["detector"], item)
            except ValueError as error:
                item["quality_reason"] = str(error)
                if reason is None:
                    reason = str(error)
                    affected_input = item
                    if isinstance(error, NumericQualityError):
                        affected_feature = keys[error.coordinate]
                    elif reason.startswith("feature_quality:"):
                        affected_feature = reason.removeprefix("feature_quality:")
        actual_coverage = coverage_seconds((datetime.fromisoformat(item["start"]), datetime.fromisoformat(item["end"]))
                                           for item in inputs)
        if context["detector"]["accelerated"] and actual_coverage < 8 * plan["duration"]:
            reason = "insufficient_actual_coverage"
        if reason is None:
            try:
                rows = [item["exact"] for item in inputs]
                transform = Affine.fit(rows, check_budget=check_budget)
                if check_variation and not variable_history(rows, check_budget=check_budget):
                    reason = "constant_history"
                else:
                    inputs[0]["affine"] = {"algorithm": "min_range_decimal_float32_v1",
                        "center": [str(x) for x in transform.center],
                        "scale": [str(x) for x in transform.scale]}
                    inputs[0]["constant_coordinates"] = [
                        key for index, key in enumerate(keys)
                        if not variable_history((row[index] for row in rows), check_budget=check_budget)]
                    for item in inputs:
                        item["ml_input"] = list(transform.convert(item["exact"], check_budget=check_budget))
            except NumericQualityError as error:
                reason = str(error)
                affected_feature = keys[error.coordinate]
        if canonical_size(inputs, check_budget=check_budget) > MAX_SNAPSHOT_BYTES:
            raise DetectionError("resource_budget:warmup_input_bytes")
        return inputs, reason, affected_input, affected_feature
