"""Overlap recomputation reads only exact, fingerprint-verified membership."""

from sqlalchemy import Text, func, select
from sqlalchemy.dialects.postgresql import JSONB

from ...aggregation.entities import entity_key
from ...aggregation.event_time import MAX_EVENTS, MAX_SNAPSHOT_BYTES, EventTimeBudgetError
from ...aggregation.results import interpret_result
from ...detection.contracts import DetectionError
from ...models import (
    AggregateClosure,
    AggregateMembership,
    AggregateSchedule,
    EntityAggregateMembership,
    ParsedLog,
    WorkingWindowPoint,
)
from .aggregate_compiler import aggregate_statement, read_statistics


class SqlAlchemyAggregateOverlapQueries:
    def overlap_statistics(self, schedule_id, start, end, base_indices, compiled, budget):
        self.read_budget(budget.milliseconds())
        closures = list(self.session.scalars(select(AggregateClosure).where(
            AggregateClosure.schedule_id == schedule_id, AggregateClosure.window_index.in_(base_indices)
            ).order_by(AggregateClosure.window_index)))
        if len(closures) != len(base_indices) or any(c.payload_state != "present" for c in closures):
            raise DetectionError("warmup_canonical_coverage_missing")
        if any(c.calculation_status != "computed" for c in closures):
            raise DetectionError("warmup_window_uncomputed")
        ids = [c.origin_point_id for c in closures]
        self.read_budget(budget.milliseconds())
        qualities = self.session.execute(select(
            WorkingWindowPoint.completeness, WorkingWindowPoint.completeness_reason
        ).where(WorkingWindowPoint.id.in_(ids)).order_by(WorkingWindowPoint.window_index)).all()
        if len(qualities) != len(ids):
            raise DetectionError("warmup_canonical_coverage_missing")
        completeness = ("interrupted" if any(q == "interrupted" for q, _ in qualities)
                        else "unknown" if any(q != "complete" for q, _ in qualities) else "complete")
        reasons = list(dict.fromkeys(reason for quality, reason in qualities if quality != "complete"))
        membership = select(AggregateMembership).where(AggregateMembership.closure_id.in_(ids),
            AggregateMembership.event_time >= start, AggregateMembership.event_time < end).subquery()
        source_id = self.session.scalar(select(AggregateSchedule.source_identity).where(
            AggregateSchedule.id == schedule_id))
        rows = self._event_rows(source_id, start, end, self.now(), budget)
        events = rows if rows is not None else ParsedLog
        columns = rows.c if rows is not None else ParsedLog
        pair = func.jsonb_build_array(columns.ecs_data, columns.normalization_diagnostics).cast(Text)
        joined = membership.outerjoin(events, columns.id == membership.c.event_id)
        self.read_budget(budget.milliseconds())
        count, missing, changed, size = self.session.execute(select(func.count(),
            func.count().filter(columns.id.is_(None)),
            func.count().filter(membership.c.fingerprint.is_distinct_from(
                func.encode(func.sha256(func.convert_to(pair, "UTF8")), "hex"))),
            func.coalesce(func.sum(func.octet_length(pair)), 0)).select_from(joined)).one()
        if missing or changed:
            raise DetectionError("warmup_membership_source_unavailable")
        if count > MAX_EVENTS or size > MAX_SNAPSHOT_BYTES:
            raise EventTimeBudgetError("overlap_input_bytes")
        base = select(columns.ecs_data, func.timezone("UTC", membership.c.event_time).label("event_time")
            ).select_from(joined).where(columns.id.is_not(None)).subquery()
        self.read_budget(budget.milliseconds())
        statistics = read_statistics(self.session.execute(aggregate_statement(base, compiled)).mappings().one(), compiled)
        budget.check()
        return statistics, ids, completeness, reasons

    def entity_overlap_inputs(self, schedule_id, start, end, base_indices, compiled,
                              entity_field, budget):
        """Recalculate grouped overlap solely from verified canonical membership."""
        if not base_indices or len(base_indices) > 4096 or base_indices != sorted(set(base_indices)):
            raise DetectionError("warmup_plan_invalid")
        self.read_budget(budget.milliseconds())
        schedule = self.session.execute(select(AggregateSchedule.source_identity,
            AggregateSchedule.duration_seconds).where(AggregateSchedule.id == schedule_id)).one()
        source_id, duration = schedule
        closures = list(self.session.scalars(select(AggregateClosure).where(
            AggregateClosure.schedule_id == schedule_id,
            AggregateClosure.window_index.in_(base_indices))
            .order_by(AggregateClosure.window_index)))
        if ([row.window_index for row in closures] != base_indices
                or any(row.point_kind != "entity_window" or row.payload_state != "present"
                       for row in closures)):
            raise DetectionError("warmup_canonical_coverage_missing")
        if any(row.calculation_status != "computed" for row in closures):
            raise DetectionError("warmup_window_uncomputed")
        ids = [row.origin_point_id for row in closures]
        self.read_budget(budget.milliseconds())
        qualities = self.session.execute(select(WorkingWindowPoint.completeness,
            WorkingWindowPoint.completeness_reason).where(
            WorkingWindowPoint.id.in_(ids)).order_by(WorkingWindowPoint.window_index)).all()
        if len(qualities) != len(ids):
            raise DetectionError("warmup_canonical_coverage_missing")
        completeness = ("interrupted" if any(q == "interrupted" for q, _ in qualities)
                        else "unknown" if any(q != "complete" for q, _ in qualities) else "complete")
        reasons = list(dict.fromkeys(reason for quality, reason in qualities if quality != "complete"))
        membership = select(AggregateMembership.event_id, AggregateMembership.event_time,
            AggregateMembership.fingerprint, EntityAggregateMembership.entity_key).join(
            EntityAggregateMembership,
            (EntityAggregateMembership.closure_id == AggregateMembership.closure_id) &
            (EntityAggregateMembership.event_id == AggregateMembership.event_id)).where(
            AggregateMembership.closure_id.in_(ids),
            AggregateMembership.event_time >= start,
            AggregateMembership.event_time < end).subquery()
        rows = self._event_rows(source_id, start, end, self.now(), budget)
        events = rows if rows is not None else ParsedLog
        columns = rows.c if rows is not None else ParsedLog
        pair = func.jsonb_build_array(columns.ecs_data, columns.normalization_diagnostics).cast(Text)
        joined = membership.outerjoin(events, columns.id == membership.c.event_id)
        self.read_budget(budget.milliseconds())
        count, missing, changed, size = self.session.execute(select(func.count(),
            func.count().filter(columns.id.is_(None)),
            func.count().filter(membership.c.fingerprint.is_distinct_from(
                func.encode(func.sha256(func.convert_to(pair, "UTF8")), "hex"))),
            func.coalesce(func.sum(func.octet_length(pair)), 0)).select_from(joined)).one()
        if missing or changed:
            raise DetectionError("warmup_membership_source_unavailable")
        if count > MAX_EVENTS or size > MAX_SNAPSHOT_BYTES:
            raise EventTimeBudgetError("overlap_input_bytes")
        raw = func.jsonb_extract_path(columns.ecs_data, *entity_field.split("."), type_=JSONB)
        members, member_bytes = {}, 0
        cursor = self.session.execute(select(membership.c.entity_key,
            membership.c.event_id, raw.cast(Text).label("value_json"),
            func.jsonb_typeof(raw).label("value_type")).select_from(joined)
            .order_by(membership.c.entity_key, membership.c.event_id)
            .execution_options(yield_per=500)).mappings()
        try:
            while True:
                self.read_budget(budget.milliseconds())
                page = cursor.fetchmany(500)
                if not page:
                    break
                for row in page:
                    if (row["value_type"] not in {"string", "number", "boolean"}
                            or entity_key(source_id, entity_field, row["value_type"],
                                          row["value_json"]) != row["entity_key"]):
                        raise DetectionError("warmup_membership_source_unavailable")
                    members.setdefault(row["entity_key"], []).append(str(row["event_id"]))
                    member_bytes += 80
                    if size + member_bytes > MAX_SNAPSHOT_BYTES:
                        raise EventTimeBudgetError("overlap_input_bytes")
                budget.check()
        finally:
            cursor.close()
        base = select(columns.ecs_data,
            func.timezone("UTC", membership.c.event_time).label("event_time"),
            raw.label("entity_value")).select_from(joined).where(
            columns.id.is_not(None)).subquery()
        self.read_budget(budget.milliseconds())
        statement = aggregate_statement(base, compiled, group_column="entity_value")
        result, result_bytes = [], 0
        cursor = self.session.execute(statement.execution_options(yield_per=256)).mappings()
        try:
            while True:
                self.read_budget(budget.milliseconds())
                page = cursor.fetchmany(256)
                if not page:
                    break
                for row in page:
                    kind, value = row["entity_value_type"], row["entity_value_json"]
                    if kind not in {"string", "number", "boolean"}:
                        raise DetectionError("warmup_membership_source_unavailable")
                    key = entity_key(source_id, entity_field, kind, value)
                    statistics = read_statistics(row, compiled)
                    if len(members.get(key, ())) != statistics.observed_rows:
                        raise DetectionError("warmup_membership_source_unavailable")
                    values = interpret_result(statistics, compiled, duration,
                        check_budget=budget.check)
                    if values["event_count"] != len(members[key]):
                        raise DetectionError("warmup_membership_source_unavailable")
                    item = {"id": None, "closure_id": None,
                        "start_utc": start, "end_utc": end,
                        "entity_key": key, "value_type": kind, "value_json": value,
                        "event_count": values["event_count"],
                        "event_time_min": values["event_time_min"],
                        "event_time_max": values["event_time_max"],
                        "features": values["features"], "completeness": completeness,
                        "completeness_reason": reasons[0] if reasons else "closed_membership_overlap",
                        "evidence_refs": {"origin": "overlap_saved_membership",
                            "base_closures": [str(identity) for identity in ids],
                            "membership_event_ids": members[key],
                            "membership_count": values["event_count"],
                            "completeness_reasons": reasons}}
                    result_bytes += (4096 + len(value.encode("utf-8")) +
                        40 * len(members[key]) + 512 * len(values["features"]))
                    if size + member_bytes + result_bytes > MAX_SNAPSHOT_BYTES:
                        raise EventTimeBudgetError("overlap_input_bytes")
                    result.append(item)
                budget.check()
        finally:
            cursor.close()
        if len(result) != len(members):
            raise DetectionError("warmup_membership_source_unavailable")
        result.sort(key=lambda item: item["entity_key"])
        return result, ids, completeness, reasons
