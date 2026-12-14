"""Read-only planning of both personal and shared entity-detector warmup phases."""

from __future__ import annotations

import time
from collections import defaultdict, deque
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from itertools import combinations
from uuid import UUID
from zoneinfo import ZoneInfo

from ...aggregation.event_time import (
    MAX_SNAPSHOT_BYTES,
    EventTimeBudgetError,
    OperationBudget,
    index_at,
)
from ...detection.contracts import (
    DetectionError,
    canonical_size,
    feature_vector,
    model_config_from_options,
)
from ...detection.entity import (
    MAX_WARMUP_WINDOWS,
    CohortPlan,
    EntityConfig,
    EntityPoint,
    EntityState,
    PreparedInput,
    advance_entity,
    select_balanced_cohort,
    time_of_day,
    union_coverage_seconds,
)
from ...detection.history import WARMUP_WAITING_REASONS, base_indices, evaluation_start_index
from ...detection.numeric import Affine, NumericQualityError, variable_history
from .detector_history import span


def _utc(value):
    return value.astimezone(UTC) if isinstance(value, datetime) else datetime.fromisoformat(value).astimezone(UTC)


def _json_safe(value):
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, dict):
        return {key: _json_safe(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_json_safe(item) for item in value]
    return value


class EntityDetectorHistoryService:
    """The same deterministic plan is used by preview and the first worker start.

    Repository reads are bounded and the caller owns the RR snapshot and UoW.
    ``plan`` does not mutate detector, model, or personal state tables.
    """

    def __init__(self, repository, history, uow):
        self.repository, self.history, self.uow = repository, history, uow

    def _config(self, context):
        detector, aggregate, schedule = context["detector"], context["aggregate"], context["schedule"]
        return EntityConfig(
            k=detector["history_k"],
            feature_keys=tuple(feature["key"] for feature in aggregate["rule"]["features"]),
            model_config=model_config_from_options(detector["config"]),
            allow_gaps=detector.get("allow_warmup_gaps", False),
            include_time_of_day=detector.get("include_time_of_day", False),
            timezone_name=aggregate.get("timezone_name") or aggregate.get("timezone") or "UTC",
            window_seconds=schedule["duration_seconds"],
        )

    def _candidate_bounds(self, context, deadline):
        detector, schedule = context["detector"], context["schedule"]
        checked, completed_last, last, available = self.history._history_limit(context, deadline)
        if not available or last < 0:
            return checked, [], "insufficient_history"
        if last > completed_last:
            return checked, [], "warmup_history_pending"
        anchor, duration, step = schedule["anchor_utc"], schedule["duration_seconds"], detector["step_seconds"]
        cutoff = anchor + timedelta(seconds=(last + 1) * duration)
        lower = max(anchor, checked["start_utc"]) if checked else anchor
        newest = cutoff - timedelta(seconds=duration)
        possible = max(0, int((newest - lower) // timedelta(seconds=step)) + 1)
        if not possible:
            return checked, [], "warmup_period_insufficient" if checked else "insufficient_history"
        if checked and possible > MAX_WARMUP_WINDOWS:
            return checked, [], "resource_budget:warmup_windows"
        count = min(possible, MAX_WARMUP_WINDOWS)
        windows = [(newest - timedelta(seconds=n * step),
                    newest - timedelta(seconds=n * step) + timedelta(seconds=duration))
                   for n in range(count)]
        return checked, windows, None

    def _read_windows(self, context, candidates, deadline):
        schedule, aggregate, detector = context["schedule"], context["aggregate"], context["detector"]
        anchor, duration = schedule["anchor_utc"], schedule["duration_seconds"]
        earliest = candidates[-1][0]
        first_base = index_at(anchor, duration, earliest)
        last_base = index_at(anchor, duration, candidates[0][1] - timedelta(microseconds=1))
        self.history._read_budget(deadline)
        bases = self.repository.entity_windows(schedule["id"], first_base, last_base)
        archived = [(_utc(item["start_utc"]), _utc(item["end_utc"]))
                    for item in aggregate.get("skipped_ranges", [])
                    if item["reason"] == "intentional_archive"]
        problems = {index: self.history._base_problem(schedule, bases, archived, index)
                    for index in range(first_base, last_base + 1)}
        ordinary = detector["step_seconds"] == duration
        points_by_index = defaultdict(list)
        input_bytes = 2
        if ordinary:
            cursor = None
            while True:
                self.history._read_budget(deadline)
                batch = self.repository.entity_points_range(
                    aggregate["id"], first_base, last_base, after=cursor, limit=256)
                if not batch:
                    break
                for item in batch:
                    input_bytes += canonical_size(_json_safe(item)) + 512
                    if input_bytes > MAX_SNAPSHOT_BYTES:
                        raise DetectionError("resource_budget:warmup_input_bytes")
                    points_by_index[item["window_index"]].append(item)
                cursor = (batch[-1]["window_index"], batch[-1]["entity_key"])
                if len(batch) < 256:
                    break
        compiled = self.history._overlap_rule(context) if not ordinary else None
        budget = OperationBudget(max(0, deadline - time.monotonic()))
        windows = []
        for start, end in reversed(candidates):
            budget.check()
            indices = base_indices([(start, end)], anchor, duration)
            reasons = [problems[index] for index in indices if problems[index]]
            problem = next((code for code in reasons if code in WARMUP_WAITING_REASONS),
                           reasons[0] if reasons else None)
            identities = [{"origin_point_id": str(bases[index]["origin_point_id"]), "window_index": index}
                          for index in indices if index in bases]
            items = []
            completeness, completeness_reason = None, None
            if problem is None:
                if ordinary:
                    base = bases[indices[0]]
                    completeness = base["completeness"]
                    completeness_reason = base["completeness_reason"]
                    items = points_by_index.get(indices[0], [])
                else:
                    self.history._read_budget(deadline)
                    items, closure_ids, completeness, reasons = self.history.aggregates.entity_overlap_inputs(
                        schedule["id"], start, end, indices, compiled, aggregate["entity_field"], budget)
                    if [str(bases[index]["origin_point_id"]) for index in indices] != [str(x) for x in closure_ids]:
                        raise DetectionError("warmup_plan_payload_changed")
                    completeness_reason = reasons[0] if reasons else "closed_membership_overlap"
                    for item in items:
                        input_bytes += canonical_size(_json_safe(item), check_budget=budget.check) + 512
                        if input_bytes > MAX_SNAPSHOT_BYTES:
                            raise DetectionError("resource_budget:warmup_input_bytes")
            windows.append({"start": start, "end": end, "indices": indices,
                            "base_closures": identities, "problem": problem,
                            "completeness": completeness, "completeness_reason": completeness_reason,
                            "points": sorted(items, key=lambda item: item["entity_key"])})
        return windows, input_bytes

    @staticmethod
    def _entity_point(window, item, sequence):
        return EntityPoint(
            entity_key=item["entity_key"], window_index=window["indices"][0],
            sequence_index=sequence, window_start=window["start"], window_end=window["end"],
            features=item["features"], completeness=window["completeness"],
            entity_event_count=item["event_count"],
            point_id=(str(item["id"]) if item.get("id") is not None else
                      f'overlap:{window["start"].isoformat()}:{item["entity_key"]}'),
            completeness_reason=window["completeness_reason"],
        )

    @staticmethod
    def _reverse_counts(windows, config, deadline):
        """Yield nearest suffixes and candidate counts without storing vectors."""
        states = {}
        counts = {}
        for first in range(len(windows) - 1, -1, -1):
            if time.monotonic() >= deadline:
                raise EventTimeBudgetError("operation_seconds")
            window = windows[first]
            if window["problem"] in WARMUP_WAITING_REASONS:
                yield first, counts, window["problem"]
                return
            if window["problem"] and not config.allow_gaps:
                yield first, counts, window["problem"]
                return
            for item in window["points"]:
                key = item["entity_key"]
                total, earliest, run, candidates = states.get(key, (0, None, 0, 0))
                try:
                    feature_vector(item["features"], config.feature_keys, window["completeness"],
                                   {"membership_count": item["event_count"]}, include_empty_windows=False)
                    valid = True
                except (DetectionError, NumericQualityError):
                    valid = False
                if valid:
                    total += 1
                    if config.allow_gaps:
                        candidates = max(0, total - config.k)
                    else:
                        run = run + 1 if earliest == first + 1 and run else 1
                        earliest = first
                        if run >= config.k:
                            candidates = total - config.k
                elif not config.allow_gaps:
                    earliest, run = first, 0
                states[key] = (total, earliest, run, candidates)
                counts[key] = candidates
            yield first, counts, None

    @staticmethod
    def _simulate(windows, config, deadline, *, quotas=None, page_keys=(), selected_positions=None):
        states: dict[str, EntityState] = {}
        counts = defaultdict(int)
        selected = {key: deque(maxlen=quota) for key, quota in (quotas or {}).items()}
        candidate_positions = defaultdict(list)
        details = {key: {"learning": [], "candidates": [], "selected": [], "last": None}
                   for key in page_keys}
        identities = {}
        exclusions = []
        warnings = []
        actual_end = None
        eligible_windows = set()
        zeroed_windows = set()
        warned_windows = set()
        for sequence, window in enumerate(windows):
            if time.monotonic() >= deadline:
                raise EventTimeBudgetError("operation_seconds")
            if window["problem"]:
                exclusions.append({**span(window["start"], window["end"]),
                                   "reason": window["problem"], "feature": None, "message": None})
                continue
            for item in window["points"]:
                key = item["entity_key"]
                identities[key] = (item["value_type"], item["value_json"])
                previous = states.get(key)
                gap = previous is not None and previous.last_sequence_index is not None and (
                    sequence > previous.last_sequence_index + 1)
                step = advance_entity(previous, EntityDetectorHistoryService._entity_point(window, item, sequence),
                                      config, known_gap=gap)
                states[key] = step.state
                if key in details:
                    details[key]["last"] = step
                if step.status == "skipped":
                    exclusions.append({**span(window["start"], window["end"]),
                                       "reason": step.reason, "feature": None, "message": None})
                    continue
                actual_end = max(actual_end, window["end"]) if actual_end else window["end"]
                if step.zeroed_features:
                    zeroed_windows.add(sequence)
                if window["completeness"] != "complete" and sequence not in warned_windows:
                    warnings.append({**span(window["start"], window["end"]),
                                     "reasons": [window["completeness_reason"] or window["completeness"]]})
                    warned_windows.add(sequence)
                if key in details:
                    slot = "candidates" if step.prepared is not None else "learning"
                    details[key][slot].append(span(window["start"], window["end"]))
                if step.prepared is not None:
                    counts[key] += 1
                    candidate_positions[key].append(sequence)
                    eligible_windows.add(sequence)
                    if key in selected and (selected_positions is None
                                            or sequence in selected_positions[key]):
                        selected[key].append((
                            PreparedInput(key, window["indices"][0], sequence,
                                          window["start"], window["end"], step.point_id, step.prepared),
                            window, item, step,
                        ))
        return (states, counts, selected, details, identities, exclusions, warnings,
                actual_end, eligible_windows, zeroed_windows, candidate_positions)

    @staticmethod
    def _window_coverage(windows, positions):
        intervals = sorted({(windows[index]["start"], windows[index]["end"]) for index in positions})
        if not intervals:
            return Decimal(0)
        total, left, right = Decimal(0), *intervals[0]
        for start, end in intervals[1:]:
            if start > right:
                total += Decimal(str((right - left).total_seconds()))
                left, right = start, end
            elif end > right:
                right = end
        return total + Decimal(str((right - left).total_seconds()))

    @staticmethod
    def _spread_positions(available, quota):
        if quota > len(available):
            raise DetectionError("cohort_inputs_changed")
        if quota == 1:
            return (available[-1],)
        return tuple(available[round(i * (len(available) - 1) / (quota - 1))]
                     for i in range(quota))

    @classmethod
    def _best_positions(cls, available, quota, covered, windows, deadline, required_coverage):
        if quota > len(available):
            raise DetectionError("cohort_inputs_changed")
        if quota == len(available):
            return tuple(available)
        freshest = tuple(available[-quota:])
        if cls._window_coverage(windows, (*covered, *freshest)) >= required_coverage:
            return freshest
        if quota > 32:
            spread = cls._spread_positions(available, quota)
            if cls._window_coverage(windows, (*covered, *spread)) >= required_coverage:
                return spread
        chosen = []
        remaining = set(available)
        for _ in range(quota):
            prior_coverage = cls._window_coverage(windows, (*covered, *chosen))
            if prior_coverage >= required_coverage:
                fill = sorted(remaining)[-(quota - len(chosen)):]
                return tuple(sorted((*chosen, *fill)))
            best_index, best_coverage = None, Decimal(-1)
            for index in sorted(remaining, reverse=True):
                if time.monotonic() >= deadline:
                    raise EventTimeBudgetError("operation_seconds")
                coverage = cls._window_coverage(windows, (*covered, *chosen, index))
                if coverage > best_coverage:
                    best_index, best_coverage = index, coverage
                if coverage - prior_coverage == Decimal(str(
                        (windows[index]["end"] - windows[index]["start"]).total_seconds())):
                    break
            chosen.append(best_index)
            remaining.remove(best_index)
        return tuple(sorted(chosen))

    @classmethod
    def _exact_temporal_cohort(cls, counts, positions, minimum, windows, deadline,
                               required_coverage, widest, ready_entities):
        """Prove maximum width, then minimum T, in a bounded small search."""
        search_deadline = min(deadline, time.monotonic() + 5)
        nodes = 0

        def check():
            nonlocal nodes
            nodes += 1
            if nodes > 100_000 or time.monotonic() >= search_deadline:
                raise DetectionError("resource_budget:coverage_search")

        for width in range(widest, 0, -1):
            upper_total = min(MAX_WARMUP_WINDOWS, sum(sorted(counts.values(), reverse=True)[:width]))
            for total in range(max(minimum, width, 8), upper_total + 1):
                quota, extra = divmod(total, width)
                eligible = sorted(key for key, count in counts.items() if count >= quota)
                if len(eligible) < width or sum(counts[key] > quota for key in eligible) < extra:
                    continue
                for members in combinations(eligible, width):
                    bonus_eligible = [key for key in members if counts[key] > quota]
                    for bonus in combinations(bonus_eligible, extra):
                        needs = {key: quota + (key in bonus) for key in members}
                        ordered = sorted(members, key=lambda key: (len(positions[key]) - needs[key], key))
                        selected = {}

                        def search(index, covered, ordered=ordered, needs=needs, selected=selected):
                            check()
                            if index == len(ordered):
                                return cls._window_coverage(windows, covered) >= required_coverage
                            remaining = {position for key in ordered[index:]
                                         for position in positions[key]}
                            if cls._window_coverage(windows, (*covered, *remaining)) < required_coverage:
                                return False
                            key = ordered[index]
                            for choice in combinations(reversed(positions[key]), needs[key]):
                                selected[key] = set(choice)
                                if search(index + 1, (*covered, *choice)):
                                    return True
                            selected.pop(key, None)
                            return False

                        if search(0, ()):
                            quotas = tuple(sorted((key, needs[key]) for key in members))
                            cohort = CohortPlan(quotas, minimum, total, ready_entities,
                                                ready_entities - width)
                            coverage = cls._window_coverage(windows, (
                                position for chosen in selected.values() for position in chosen))
                            return cohort, selected, coverage
        return None

    @classmethod
    def _augment_temporal_cohort(cls, cohort, selected, positions, windows, deadline,
                                 required_coverage):
        """Find a coverage witness by bounded deterministic one-position exchanges."""
        chosen = {key: set(indices) for key, indices in selected.items()}
        coverage = cls._window_coverage(windows, (
            position for indices in chosen.values() for position in indices))
        search_deadline = min(deadline, time.monotonic() + 5)
        probes = 0
        while coverage < required_coverage:
            best, best_coverage = None, coverage
            for key in sorted(chosen):
                for old in sorted(chosen[key]):
                    for new in reversed(positions[key]):
                        if new in chosen[key]:
                            continue
                        probes += 1
                        if probes > 10_000 or time.monotonic() >= search_deadline:
                            raise DetectionError("resource_budget:coverage_search")
                        proposal = [position for member, indices in chosen.items()
                                    for position in indices if member != key or position != old]
                        proposal.append(new)
                        candidate_coverage = cls._window_coverage(windows, proposal)
                        if candidate_coverage > best_coverage:
                            best, best_coverage = (key, old, new), candidate_coverage
                    if best_coverage >= required_coverage:
                        break
                if best_coverage >= required_coverage:
                    break
            if best is None:
                return None
            key, old, new = best
            chosen[key].remove(old)
            chosen[key].add(new)
            coverage = best_coverage
        return cohort, chosen, coverage

    @classmethod
    def _temporal_cohort(cls, counts, positions, target, windows, deadline, required_coverage):
        """Use actual candidate windows to choose a broad, coverage-aware cohort."""
        base = select_balanced_cohort(counts, target)
        if base.reason:
            return base, {}, Decimal(0)
        widest = len(base.quotas)

        def choose(width, total):
            quota, extra = divmod(total, width)
            eligible = {key for key, count in counts.items() if count >= quota}
            bonus = {key for key in eligible if counts[key] > quota}
            if len(eligible) < width or len(bonus) < extra:
                return None
            selected = {}
            covered = []
            for needed, amount in ((quota + 1, extra), (quota, width - extra)):
                remaining = amount
                while remaining:
                    pool = (bonus if needed > quota else eligible) - selected.keys()
                    if not pool:
                        raise DetectionError("cohort_inputs_changed")
                    if cls._window_coverage(windows, covered) >= required_coverage:
                        for key in sorted(pool, key=lambda member: (-counts[member], member))[:remaining]:
                            chosen = positions[key][-needed:]
                            selected[key] = set(chosen)
                            covered.extend(chosen)
                        break
                    best_key = None
                    best_positions = None
                    best_coverage = Decimal(-1)
                    for key in pool:
                        if time.monotonic() >= deadline:
                            raise EventTimeBudgetError("operation_seconds")
                        candidate_positions = cls._best_positions(
                            positions[key], needed, covered, windows, deadline, required_coverage)
                        candidate_coverage = cls._window_coverage(windows, (*covered, *candidate_positions))
                        if (candidate_coverage > best_coverage
                                or (candidate_coverage == best_coverage and
                                    (best_key is None or (-counts[key], key) < (-counts[best_key], best_key)))):
                            best_key, best_positions, best_coverage = key, candidate_positions, candidate_coverage
                    selected[best_key] = set(best_positions)
                    covered.extend(best_positions)
                    remaining -= 1
            quotas = tuple(sorted((key, len(indices)) for key, indices in selected.items()))
            cohort = CohortPlan(quotas, target, total, base.ready_entities, base.ready_entities - width)
            return cohort, selected, cls._window_coverage(windows, covered)

        widest_result = choose(widest, base.total_inputs)
        if widest_result[2] >= required_coverage:
            return widest_result
        # If all real candidate windows together lack coverage, shrinking the
        # balanced cohort cannot help. This also avoids a quadratic search.
        all_positions = {index for available in positions.values() for index in available}
        if cls._window_coverage(windows, all_positions) < required_coverage:
            return widest_result
        if len(all_positions) <= 12 and base.ready_entities <= 12:
            exact = cls._exact_temporal_cohort(counts, positions, target, windows, deadline,
                                                required_coverage, widest, base.ready_entities)
            return exact if exact is not None else widest_result
        upper_total = min(MAX_WARMUP_WINDOWS, sum(sorted(counts.values(), reverse=True)[:widest]))
        for total in range(base.total_inputs, upper_total + 1):
            candidate = widest_result if total == base.total_inputs else choose(widest, total)
            if candidate is None:
                break
            if candidate[2] >= required_coverage:
                return candidate
            augmented = cls._augment_temporal_cohort(
                candidate[0], candidate[1], positions, windows, deadline, required_coverage)
            if augmented is not None:
                return augmented
        # A local optimum cannot prove that a narrower cohort is maximal or
        # that no cohort exists. Report the bounded search rather than a false
        # history-quality diagnosis.
        raise DetectionError("resource_budget:coverage_search")

    def plan(self, context, deadline, *, search=None, limit=20, offset=0) -> dict:
        if type(limit) is not int or not 1 <= limit <= 100 or type(offset) is not int or offset < 0:
            raise DetectionError("entity_page_limit")
        config = self._config(context)
        checked, candidates, boundary_reason = self._candidate_bounds(context, deadline)
        schedule, detector = context["schedule"], context["detector"]
        result = {"plan": None, "inputs": [], "states": [], "history_check": None,
                  "reason": boundary_reason}
        if boundary_reason:
            result["history_check"] = self._history_check(
                context, checked, None, [], config, None, {}, {}, {}, [], [], [], set(), set(),
                boundary_reason, limit, offset, search)
            return result
        manual = checked is not None
        minimum = config.model_config.minimum_inputs
        chosen = None
        search_reason = None
        read_count = len(candidates) if manual else min(32, len(candidates))
        fitted_count = 0
        size_limited = False
        while True:
            try:
                windows, source_bytes = self._read_windows(context, candidates[:read_count], deadline)
                fitted_count = read_count
            except DetectionError as error:
                if manual or str(error) != "resource_budget:warmup_input_bytes" or read_count == 1:
                    raise
                # A doubling read may include older windows that the nearest
                # sufficient period does not need. Find the largest bounded
                # prefix that actually fits before reporting a resource error.
                low, high = max(1, fitted_count + 1), read_count - 1
                best = (fitted_count, (windows, source_bytes)) if fitted_count else None
                while low <= high:
                    middle = (low + high) // 2
                    try:
                        candidate = self._read_windows(context, candidates[:middle], deadline)
                    except DetectionError as probe:
                        if str(probe) != "resource_budget:warmup_input_bytes":
                            raise
                        high = middle - 1
                    else:
                        best = (middle, candidate)
                        low = middle + 1
                if best is None:
                    raise
                read_count, (windows, source_bytes) = best
                size_limited = True
            hard_problem = False
            for first, counts, problem in self._reverse_counts(windows, config, deadline):
                if problem:
                    search_reason = problem
                    hard_problem = True
                    break
                if manual and first != 0:
                    continue
                if sum(counts.values()) < minimum:
                    continue
                subset = windows[first:]
                selected_positions = None
                if detector["accelerated"]:
                    positions = self._simulate(subset, config, deadline)[10]
                    cohort, selected_positions, coverage = self._temporal_cohort(
                        counts, positions, max(minimum, 8), subset, deadline,
                        Decimal(8 * schedule["duration_seconds"]))
                else:
                    cohort = select_balanced_cohort(counts, minimum)
                if cohort.reason:
                    continue
                if detector["accelerated"] and coverage < 8 * schedule["duration_seconds"]:
                    search_reason = "insufficient_actual_coverage"
                    continue
                simulation = self._simulate(subset, config, deadline,
                                            quotas=dict(cohort.quotas),
                                            selected_positions=selected_positions)
                selected = simulation[2]
                chosen_rows = [entry for queue in selected.values() for entry in queue]
                if len(chosen_rows) != cohort.total_inputs:
                    continue
                coverage = union_coverage_seconds(entry[0] for entry in chosen_rows)
                if not detector["accelerated"] or coverage >= 8 * schedule["duration_seconds"]:
                    chosen = (subset, cohort, simulation, coverage, selected_positions)
                    break
                search_reason = "insufficient_actual_coverage"
            if chosen or hard_problem or size_limited or read_count == len(candidates):
                break
            read_count = min(len(candidates), read_count * 2)
        if chosen is None:
            reason = search_reason or ("warmup_period_insufficient" if manual else "insufficient_history")
            if size_limited:
                reason = "resource_budget:warmup_input_bytes"
            if not manual and len(candidates) == MAX_WARMUP_WINDOWS and reason == "insufficient_history":
                reason = "resource_budget:warmup_windows"
            display_windows = windows
            if search_reason in WARMUP_WAITING_REASONS and "first" in locals():
                display_windows = windows[first + 1:]
            display = self._simulate(display_windows, config, deadline)
            (states, counts, _selected, details, identities, exclusions, warnings,
             _end, eligible, zeroed, _positions) = display
            result["reason"] = reason
            result["states"] = [{"entity_key": key, "state": state.to_dict()}
                                for key, state in sorted(states.items())]
            result["history_check"] = self._history_check(
                context, checked, None, display_windows, config, None, states, counts, details,
                exclusions, warnings, [], eligible, zeroed, reason, limit, offset, search,
                identities=identities)
            return result

        chosen_windows, cohort, simulation, coverage, selected_positions = chosen
        actual_end = simulation[7]
        if actual_end is None:
            raise DetectionError("insufficient_history")
        # A trailing invalid/empty window has not updated either personal norm.
        used_windows = [window for window in chosen_windows if window["start"] < actual_end]
        all_keys = {item["entity_key"] for window in used_windows for item in window["points"]}
        simulation = self._simulate(used_windows, config, deadline,
                                    quotas=dict(cohort.quotas), page_keys=all_keys,
                                    selected_positions=selected_positions)
        (states, counts, selected, details, identities, exclusions, warnings, actual_end,
         eligible_windows, zeroed_windows, _candidate_positions) = simulation
        if actual_end is None:
            raise DetectionError("insufficient_history")
        # The manual bound can be later than the last point used by either phase.
        selected_rows = sorted(
            (entry for queue in selected.values() for entry in queue),
            key=lambda entry: (entry[0].window_start, entry[0].sequence_index, entry[0].entity_key),
        )
        exact_rows = [entry[0].prepared for entry in selected_rows]
        reason = None
        try:
            affine = Affine.fit(exact_rows)
            if not variable_history(exact_rows):
                reason = "constant_history"
        except NumericQualityError as error:
            reason = str(error)
            affine = None
        inputs = []
        for index, (prepared, window, item, step) in enumerate(selected_rows):
            row = {"entity_key": prepared.entity_key, "point_id": prepared.point_id,
                   "window_index": prepared.window_index,
                   "start": prepared.window_start.isoformat(), "end": prepared.window_end.isoformat(),
                   "base_closures": window["base_closures"],
                   "exact": [str(value) for value in prepared.prepared],
                   "features": item["features"], "zeroed_features": list(step.zeroed_features),
                   "completeness": window["completeness"],
                   "completeness_reason": window["completeness_reason"],
                   "evidence_refs": item.get("evidence_refs"),
                   "event_time_min": item.get("event_time_min"),
                   "event_time_max": item.get("event_time_max"),
                   "value_type": item["value_type"], "value_json": item["value_json"],
                   "midpoint_utc": (prepared.window_start
                                    + (prepared.window_end - prepared.window_start) / 2).isoformat(),
                   "timezone": config.timezone_name,
                   "initial_norm": step.state.initial.to_dict() if step.state.initial else None,
                   "current_norm": step.current_before.to_dict() if step.current_before else None}
            if affine is not None:
                if index == 0:
                    row["affine"] = {"algorithm": "min_range_decimal_float32_v1",
                                     "center": [str(value) for value in affine.center],
                                     "scale": [str(value) for value in affine.scale]}
                try:
                    row["ml_input"] = list(affine.convert(prepared.prepared))
                except NumericQualityError as error:
                    reason = str(error)
            inputs.append(_json_safe(row))
        closure_map = {identity["window_index"]: identity
                       for window in used_windows for identity in window["base_closures"]}
        document = {"first_start": used_windows[0]["start"].isoformat(),
                    "cutoff": actual_end.isoformat(), "count": len(used_windows),
                    "step": detector["step_seconds"], "duration": schedule["duration_seconds"],
                    "base_closures": [closure_map[index] for index in sorted(closure_map)],
                    "window_starts": [window["start"].isoformat() for window in used_windows],
                    "entity_input_version": 1, "history_k": config.k,
                    "cohort": [{"entity_key": key, "selected_inputs": quota} for key, quota in cohort.quotas],
                    "candidate_inputs": sum(counts.values()), "selected_inputs": cohort.total_inputs,
                    "coverage_seconds": float(coverage)}
        if detector.get("start_requested_at"):
            document["accepted_at"] = detector["start_requested_at"].isoformat()
        try:
            document["evaluation_start_index"] = evaluation_start_index(context, document)
        except DetectionError as error:
            reason = str(error)
        state_rows = [{"entity_key": key, "state": state.to_dict()} for key, state in sorted(states.items())]
        full_check = self._history_check(
            context, checked, document, used_windows, config, cohort, states, counts, details,
            exclusions, warnings, selected_rows, eligible_windows, zeroed_windows,
            reason, 50, 0, None, identities=identities, coverage=coverage)
        document["entity_statuses"] = _json_safe(full_check["entity_history"]["page"]["items"])
        document["entity_statuses_total"] = len(states)
        document["entity_statuses_truncated"] = len(states) > 50
        selected_counts = dict(cohort.quotas)
        starts = {window["start"]: index for index, window in enumerate(used_windows)}
        selected_indices = defaultdict(list)
        for prepared, _window, _item, _step in selected_rows:
            selected_indices[prepared.entity_key].append(prepared.sequence_index)
        document["entity_selection"] = [
            {"entity_key": key, "candidates": counts.get(key, 0), "selected": selected_counts.get(key, 0),
             "status": self._entity_status(state, counts.get(key, 0), selected_counts.get(key, 0), cohort),
             "reason": self._entity_reason(state, counts.get(key, 0), selected_counts.get(key, 0), cohort),
             "learning_indices": [starts[item["start_utc"]] for item in details[key]["learning"]],
             "candidate_indices": [starts[item["start_utc"]] for item in details[key]["candidates"]],
             "selected_indices": selected_indices[key]}
            for key, state in sorted(states.items())]
        document["entity_summary"] = _json_safe({
            key: value for key, value in full_check["entity_history"].items() if key != "page"})
        if source_bytes + canonical_size(inputs) + canonical_size(state_rows) + canonical_size(document) > MAX_SNAPSHOT_BYTES:
            raise DetectionError("resource_budget:warmup_input_bytes")
        result.update({"plan": document, "inputs": inputs, "states": state_rows, "reason": reason})
        result["history_check"] = self._history_check(
            context, checked, document, used_windows, config, cohort, states, counts, details,
            exclusions, warnings, selected_rows, eligible_windows, zeroed_windows,
            reason, limit, offset, search, identities=identities, coverage=coverage)
        return result

    def _history_check(self, context, checked, plan, windows, config, cohort, states, counts,
                       details, exclusions, warnings, selected_rows, eligible_windows, zeroed_windows,
                       reason, limit, offset, search, *, identities=None, coverage=Decimal(0)):
        schedule, detector = context["schedule"], context["detector"]
        identities = identities or {}
        selected_counts = dict(cohort.quotas) if cohort else {}
        selected_windows = defaultdict(list)
        for prepared, _window, _item, _step in selected_rows:
            selected_windows[prepared.entity_key].append(span(prepared.window_start, prepared.window_end))
        keys = sorted(states)
        if search:
            needle = search.casefold()
            keys = [key for key in keys if needle in key.casefold()
                    or needle in identities.get(key, ("", ""))[1].casefold()]
        page = []
        for key in keys[offset:offset + limit]:
            state = states[key]
            value_type, value_json = identities.get(key, ("string", '""'))
            detail = details.get(key, {})
            latest = detail.get("last")
            initial = state.initial
            current = (latest.current_before if latest.prepared is not None
                       else latest.current_after) if latest else state.current_norm(config)
            norms = []
            for i, feature in enumerate(context["aggregate"]["rule"]["features"]):
                norms.append({"feature_key": feature["key"], "feature_name": feature["name"],
                              "actual": str(latest.original_values[i]) if latest and latest.original_values else None,
                              "initial_median": str(initial.median[i]) if initial else None,
                              "initial_mad": str(initial.mad[i]) if initial else None,
                              "initial_scale": str(initial.scale[i]) if initial else None,
                              "current_median": str(current.median[i]) if current else None,
                              "current_mad": str(current.mad[i]) if current else None,
                              "current_scale": str(current.scale[i]) if current else None,
                              "deviation_current": str(latest.prepared[2*i]) if latest and latest.prepared else None,
                              "deviation_initial": str(latest.prepared[2*i+1]) if latest and latest.prepared else None,
                              "quality": (latest.reason or
                                          ("no_values" if feature["key"] in latest.zeroed_features else None))
                              if latest else None,
                              "period_start_utc": current.window_start if current else None,
                              "period_end_utc": current.window_end if current else None})
            time_coordinates = None
            if config.include_time_of_day and state.recent:
                last = state.recent[-1]
                midpoint = last.window_start + (last.window_end - last.window_start) / 2
                sine, cosine = time_of_day(midpoint, config.timezone_name)
                time_coordinates = {"sin": str(sine), "cos": str(cosine), "midpoint_utc": midpoint}
            quota = selected_counts.get(key, 0)
            status = self._entity_status(state, counts.get(key, 0), quota, cohort)
            page.append({"entity_key": key, "value_type": value_type, "value_json": value_json,
                         "n": state.progress, "k": config.k, "candidates": counts.get(key, 0),
                         "selected": quota, "share": quota / cohort.total_inputs if cohort and cohort.total_inputs else 0,
                         "status": status,
                         "reason": self._entity_reason(state, counts.get(key, 0), quota, cohort),
                         "learning_windows": detail.get("learning", []),
                         "candidate_windows": detail.get("candidates", []),
                         "selected_windows": selected_windows[key],
                         "norms": norms, "time_coordinates": time_coordinates})
        first_evaluation = None
        evaluation_reason = None
        if plan is not None:
            try:
                index = plan["evaluation_start_index"]
                first_evaluation = schedule["anchor_utc"] + timedelta(seconds=index * schedule["duration_seconds"])
            except (KeyError, OverflowError):
                evaluation_reason = "evaluation_before_warmup"
        selected_spans = sorted({(prepared.window_start, prepared.window_end)
                                 for prepared, _window, _item, _step in selected_rows})
        actual_end = _utc(plan["cutoff"]) if plan else None
        required = span(windows[0]["start"], actual_end or windows[-1]["end"]) if windows else None
        available = []
        for window in windows:
            if window["problem"] is not None:
                continue
            if available and window["start"] <= available[-1]["end_utc"]:
                available[-1]["end_utc"] = max(available[-1]["end_utc"], window["end"])
            else:
                available.append(span(window["start"], window["end"]))
        local_hours = sorted({(prepared.window_start + (prepared.window_end - prepared.window_start) / 2)
                              .astimezone(ZoneInfo(config.timezone_name)).hour
                              for prepared, _window, _item, _step in selected_rows})
        return {"status": "unsuitable" if reason else "suitable", "reason": reason,
                "checked_at": context["now"], "anchor_utc": schedule["anchor_utc"],
                "duration_seconds": schedule["duration_seconds"], "step_seconds": detector["step_seconds"],
                "required_windows": config.model_config.minimum_inputs,
                "checked": checked or required, "required": required,
                "planned": required if plan and reason is None else None,
                "available": available, "available_truncated": False,
                "coverage_ok": plan is not None and reason is None,
                "first_evaluation_start_utc": first_evaluation, "evaluation_reason": evaluation_reason,
                "affected_window": None, "affected_feature": None,
                "warnings": warnings, "selected": [span(start, end) for start, end in selected_spans],
                "exclusions": exclusions, "eligible_windows": len(eligible_windows),
                "required_coverage_seconds": 8 * schedule["duration_seconds"] if detector["accelerated"] else 0,
                "eligible_coverage_seconds": float(coverage), "zeroed_windows": len(zeroed_windows),
                "quality_message": None,
                "entity_history": {"k": config.k, "required_inputs": config.model_config.minimum_inputs,
                                   "selected_inputs": cohort.total_inputs if cohort else 0,
                                   "candidate_inputs": sum(counts.values()),
                                   "prepared_entities": sum(state.initial is not None for state in states.values()),
                                   "observed_entities": len(states), "actual_end_utc": actual_end,
                                   "coverage_seconds": float(coverage), "local_hours": local_hours,
                                   "cohort": [{"entity_key": key, "selected_inputs": quota}
                                              for key, quota in (cohort.quotas if cohort else ())[:100]],
                                   "cohort_truncated": bool(cohort and len(cohort.quotas) > 100),
                                   "page": {"total": len(keys), "limit": limit, "offset": offset,
                                            "items": page}}}

    @staticmethod
    def _entity_status(state, candidates, selected, cohort):
        if selected:
            return "selected"
        if state.initial is None:
            return "learning"
        if candidates and cohort and len(cohort.quotas) >= 4096:
            return "budget_excluded"
        return "insufficient_candidates"

    @classmethod
    def _entity_reason(cls, state, candidates, selected, cohort):
        status = cls._entity_status(state, candidates, selected, cohort)
        return None if status == "selected" else status
