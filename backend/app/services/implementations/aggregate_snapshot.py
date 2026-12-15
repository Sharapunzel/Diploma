"""One candidate from a single read-only repeatable-read transaction."""

from collections import Counter
from datetime import timedelta
from time import perf_counter

from ...aggregation.budget import estimate
from ...aggregation.entities import entity_key
from ...aggregation.event_time import MAX_MEMORY_BYTES, MAX_SNAPSHOT_BYTES, EventTimeBudgetError
from ...aggregation.received_snapshot import received_quality
from ...aggregation.results import interpret_result
from ...aggregation.rules import AggregateRule, compile_rule
from ...core.errors import DomainError


def coordinate_memory(coordinates, base, multiplier, budget):
    total = 0
    for index, coordinate in enumerate(coordinates):
        if index % 128 == 0:
            budget.check()
        total += base + multiplier * len((coordinate.get("topic") or "").encode())
    budget.check()
    return total


class AggregateSnapshotService:
    def __init__(self, repository, uow, catalog, limits, *, buffers=None, collect_entity_members=True, page_limit=None):
        self.page_limit = page_limit
        self.collect_entity_members = collect_entity_members
        self.buffers = buffers
        self.repository, self.uow, self.catalog, self.limits = repository, uow, catalog, limits

    def build(self, source_id, rule, start, end, duration, origin, cohort, budget, preview=False,
              entity_field=None):
        began = perf_counter()
        timings = {}
        with self.uow.read_snapshot():
            self.repository.read_budget(budget.milliseconds())
            reference = self.repository.now()
            self.repository.read_budget(budget.milliseconds())
            if self.repository.source(source_id) is None:
                raise DomainError("source_unavailable", "Источник больше недоступен", 409)
            phase = perf_counter()
            budget.check()
            compiled = compile_rule(AggregateRule.model_validate(rule), self.catalog, self.limits)
            budget.check()
            timings["compile"] = perf_counter() - phase
            self.repository.limits(self.limits, preview, budget=budget)
            self.repository.read_budget(budget.milliseconds())
            if self.page_limit and self.repository.needs_workspace(source_id, start, end, self.page_limit):
                return None
            manifest, coordinates, rows, width = self.repository.snapshot_events(
                source_id, start, end, reference, budget, preview=preview, timings=timings,
                manifest=self.buffers[0] if self.buffers else None)
            total = self.repository.event_source_rows(source_id, budget)
            cost = estimate(compiled, rows, total, duration, self.limits, preview, width, streaming=True)
            cohort_memory = coordinate_memory(coordinates, 1536, 4, budget)
            if cohort_memory > MAX_MEMORY_BYTES:
                raise EventTimeBudgetError("total_memory")
            phase = perf_counter()
            statistics = self.repository.event_statistics(source_id, start, end, reference, compiled, budget)
            timings["statistics"] = perf_counter() - phase
            phase = perf_counter()
            values = interpret_result(statistics, compiled, duration, check_budget=budget.check)
            timings["interpret"] = perf_counter() - phase
            entities, entity_membership, entity_exclusions = [], [], {}
            if entity_field is not None:
                phase = perf_counter()
                counts = Counter()
                if self.buffers:
                    entity_membership = self.buffers[1]

                def member_page(page):
                    output = []
                    for member in page:
                        key = entity_key(source_id, entity_field, member["value_type"], member["entity_value_json"])
                        counts[key] += 1
                        if self.collect_entity_members:
                            output.append({"event_id": member["event_id"], "entity_key": key})
                    entity_membership.extend(output)
                    budget.check()

                grouped, entity_exclusions = self.repository.entity_statistics(
                    source_id, start, end, reference, compiled, entity_field, budget,
                    MAX_MEMORY_BYTES, member_page=member_page)
                entity_bytes = 0
                for value_type, value_json, group_statistics in grouped:
                    budget.check()
                    result = interpret_result(group_statistics, compiled, duration,
                                              check_budget=budget.check)
                    key = entity_key(source_id, entity_field, value_type, value_json)
                    entity_bytes += len(value_json.encode("utf-8")) + 2048 + 512 * len(result["features"])
                    if entity_bytes > MAX_MEMORY_BYTES:
                        raise EventTimeBudgetError("total_memory")
                    entities.append({"entity_key": key, "value_type": value_type,
                        "value_json": value_json, **result})
                if (len(counts) != len(entities) or
                        any(counts[item["entity_key"]] != item["event_count"] for item in entities)):
                    raise ValueError("entity_membership_mismatch")
                timings["entities"] = perf_counter() - phase
            estimate(compiled, values["observed_rows"], total, duration, self.limits, preview,
                values.pop("observed_width"), streaming=True)
            metadata, quality, reason = self.quality(source_id, start, end, reference,
                origin, cohort, coordinates, rows, timings, budget)
            if entity_field is not None:
                metadata["entity_field"] = entity_field
                metadata["entity_total"] = len(entities)
                metadata["entity_exclusions"] = entity_exclusions
            # This bound also covers results produced by exact statistics.
            from ...detection.contracts import canonical
            budget.check()
            encoded_values = {**values, **{name: values[name].isoformat() if values[name] else None
                for name in ("event_time_min", "event_time_max")}}
            encoded_entities = [{**item,
                "event_time_min": item["event_time_min"].isoformat() if item["event_time_min"] else None,
                "event_time_max": item["event_time_max"].isoformat() if item["event_time_max"] else None}
                for item in entities]
            if (len(canonical({"values": encoded_values, "metadata": metadata,
                    "entities": encoded_entities}).encode()) > MAX_SNAPSHOT_BYTES):
                if self.page_limit:
                    return None
                raise EventTimeBudgetError("snapshot_bytes")
            budget.check()
            timings["total"] = perf_counter() - began
            return {"reference": reference, "values": values, "manifest": manifest, "timings": timings,
                "metadata": metadata, "completeness": quality, "completeness_reason": reason,
                "rule_hash": compiled.sha256, "budget": cost, "entities": entities,
                "entity_membership": entity_membership, "entity_exclusions": entity_exclusions}

    def quality(self, source_id, start, end, reference, origin, cohort, coordinates, rows, timings, budget):
        if origin == "initial_history" and cohort is not None:
            load_start, load_end = cohort["load_start"], cohort["load_end"]
            if coordinates:
                load_start = min(load_start, *(c["load_start"] for c in coordinates))
                load_end = max(load_end, *(c["load_end"] for c in coordinates))
        elif origin == "initial_history" and coordinates:
            load_start = min(c["load_start"] for c in coordinates)
            load_end = max(c["load_end"] for c in coordinates)
        else:
            load_start, load_end = start, reference
        proof_coordinates = list(coordinates)
        phase = perf_counter()
        if origin in {"initial_history", "preview"}:
            remaining_memory = MAX_MEMORY_BYTES
            remaining_memory -= coordinate_memory(proof_coordinates, 2048, 8, budget)
            proof_coordinates.extend(self.repository.event_cohorts(
                source_id, start, end, reference, budget, remaining_memory))
        timings["cohorts"] = perf_counter() - phase
        if cohort and cohort.get("coordinates"):
            proof_coordinates.append(cohort["coordinates"])
        if proof_coordinates:
            if origin == "preview":
                load_start = min(c["load_start"] for c in proof_coordinates)
                load_end = max(c["load_end"] for c in proof_coordinates)
            else:
                load_start = min(load_start, *(c.get("load_start", load_start) for c in proof_coordinates))
                load_end = max(load_end, *(c.get("load_end", load_end) for c in proof_coordinates))
        proof_memory = coordinate_memory(proof_coordinates, 2048, 8, budget)
        if proof_memory > MAX_MEMORY_BYTES:
            raise EventTimeBudgetError("total_memory")
        # Include the last technical microsecond; @timestamp bounds never
        # stand in for the November load cohort of an October archive.
        phase = perf_counter()
        facts = self.repository.received_facts(source_id, load_start,
            min(reference, load_end + timedelta(microseconds=1)), reference, budget, proof_coordinates)
        timings["facts"] = perf_counter() - phase
        quality, reason = received_quality(facts)
        encoded_coordinates = []
        for index, coordinate in enumerate(proof_coordinates):
            if index % 128 == 0:
                budget.check()
            encoded_coordinates.append({**coordinate,
                "load_start": coordinate.get("load_start", load_start).isoformat(),
                "load_end": coordinate.get("load_end", load_end).isoformat()})
        metadata = {"snapshot_reference_at": reference.isoformat(), "origin": origin,
            "received_quality": quality, "delivery_coverage": "not_attested",
            "load_start": load_start.isoformat(), "load_end": load_end.isoformat(),
            "membership_count": rows, "fingerprint_algorithm": "sha256_jsonb_pair_v1",
            "coordinates": encoded_coordinates, "facts": facts}
        return metadata, quality, reason
