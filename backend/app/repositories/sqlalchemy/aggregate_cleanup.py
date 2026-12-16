"""Cleanup persistence and bounded compaction; no commits or policy decisions."""

from copy import deepcopy
from datetime import datetime

from sqlalchemy import Text, func, select

from ...aggregation.event_time import MAX_SNAPSHOT_BYTES, EventTimeBudgetError
from ...detection.timing import next_detector_index, recovery_range
from ...models import (
    AggregateCleanupOperation,
    AggregateClosure,
    AggregateCommand,
    Detector,
    DetectorWarmup,
)


def document(row):
    return deepcopy({c.key: getattr(row, c.key) for c in row.__table__.columns})


def identity(row):
    return {"origin_point_id": str(row.origin_point_id), "window_index": row.window_index,
        "start_utc": row.start_utc.isoformat(), "point_kind": row.point_kind}


class SqlAlchemyAggregateCleanupQueries:
    def warmup_payload_preflight(self, schedule_id, starts, before_read):
        from .warmup_payload import warmup_payload_preflight
        warmup_payload_preflight(self.session, schedule_id, starts, before_read)

    def record_aggregate_resume(self, aggregate, schedule, detectors, budget):
        from uuid import uuid4

        from ...models import DetectorRecovery
        now = self.now()
        pending = [(d, next_detector_index(d)) for d in detectors
                   if d["execution_state"] in {"requested", "starting", "running"}]
        if not pending:
            return
        indices = {first if first is not None else schedule.next_index for _, first in pending}
        self.read_budget(budget.milliseconds())
        saved = {row.window_index: row for row in self.session.execute(select(
            AggregateClosure.window_index, AggregateClosure.close_not_before_at
        ).where(AggregateClosure.schedule_id == schedule.id,
                AggregateClosure.window_index.in_(indices))).mappings()}
        grid = {"anchor_utc": schedule.anchor_utc, "duration_seconds": schedule.duration_seconds,
                "online_start_index": schedule.online_start_index}
        for detector, first in pending:
            if first is None:
                first = schedule.next_index
            context = {"aggregate": {"execution_mode": aggregate.execution_mode},
                       "detector": detector, "schedule": grid, "now": now}
            closure = None if detector["evaluation_mode"] == "legacy" else saved.get(first)
            due = recovery_range(context, first, closure)
            if due:
                first, last = due
                self.read_budget(budget.milliseconds())
                self.session.add(DetectorRecovery(id=uuid4(), detector_id=detector["id"],
                    first_index=first, last_index=last, reason="aggregate_resume", started_at=now,
                    coordinator_generation=0))

    def aggregate_command(self, actor, action, key, budget):
        self.read_budget(budget.milliseconds())
        self.idempotency_lock(f"aggregate-command:{actor}:{action}:{key}")
        row = self.session.scalar(select(AggregateCommand).where(AggregateCommand.actor_id == actor,
            AggregateCommand.action == action, AggregateCommand.key == key))
        return document(row) if row else None

    def save_aggregate_command(self, values, budget):
        self.read_budget(budget.milliseconds())
        self.session.add(AggregateCommand(**values))
        self.session.flush()

    def protection_detectors(self, aggregate_id, budget, lock=False, maintenance=False):
        result, after, size = [], None, 0
        def apply_budget():
            self.maintenance_budget(budget) if maintenance else self.read_budget(budget.milliseconds())
        keys = ("id", "aggregate_id", "name", "kind", "history_k", "config", "config_hash",
                "feature_keys", "rule_hash", "checkpoint", "consumed_index", "consumed_entity_key",
                "evaluation_start_index", "active_attempt_id",
                "history_mode", "history_start_utc", "history_end_utc", "evaluation_mode", "evaluation_start_utc",
                "first_start_requested_at",
                "include_empty_windows", "allow_empty_incomplete", "allow_warmup_gaps",
                "execution_state", "execution_generation", "revision", "failure_code", "accelerated", "step_seconds", "state")
        json_size = sum(func.coalesce(func.octet_length(getattr(Detector, key).cast(Text)), 0)
            for key in ("checkpoint", "config", "feature_keys"))
        while True:
            apply_budget()
            query = select(Detector.id, json_size).where(
                Detector.aggregate_id == aggregate_id).order_by(Detector.id).limit(100)
            if after is not None:
                query = query.where(Detector.id > after)
            headers = self.session.execute(query).all()
            if not headers:
                break
            size += sum(length + 4096 for _, length in headers)
            if size > MAX_SNAPSHOT_BYTES:
                raise EventTimeBudgetError("protection_bytes")
            apply_budget()
            rows = select(*(getattr(Detector, key) for key in keys)).where(Detector.id.in_([i for i, _ in headers])).order_by(Detector.id)
            if lock:
                rows = rows.with_for_update()
            result.extend(deepcopy(dict(row)) for row in self.session.execute(rows).mappings())
            after = headers[-1][0]
            if len(headers) < 100:
                break
        return result

    def cleanup_count(self, aggregate_id, earliest=None):
        query = select(func.count()).select_from(AggregateClosure).where(
            AggregateClosure.aggregate_id == aggregate_id, AggregateClosure.payload_state == "present",
            AggregateClosure.calculation_status == "computed")
        if earliest is not None:
            query = query.where(AggregateClosure.window_index >= earliest)
        return self.session.scalar(query)

    def cleanup_tail(self, aggregate_id, offset=0):
        row = self.session.scalar(select(AggregateClosure).where(AggregateClosure.aggregate_id == aggregate_id,
            AggregateClosure.payload_state == "present",
            AggregateClosure.calculation_status == "computed").order_by(
            AggregateClosure.start_utc.desc(), AggregateClosure.origin_point_id,
            AggregateClosure.point_kind).offset(offset).limit(1))
        return identity(row) if row else None

    def canonical_last_index(self, schedule_id, last=None):
        query = select(func.max(AggregateClosure.window_index)).where(
            AggregateClosure.schedule_id == schedule_id, AggregateClosure.payload_state == "present",
            AggregateClosure.time_basis == "event_time")
        if last is not None:
            query = query.where(AggregateClosure.window_index <= last)
        return self.session.scalar(query)

    def warmup_window_states(self, schedule_id, first, last):
        closure = AggregateClosure
        query = select(closure.origin_point_id, closure.window_index, closure.payload_state,
                       closure.calculation_status).where(
            closure.schedule_id == schedule_id, closure.time_basis == "event_time",
            closure.window_index.between(first, last)).order_by(closure.window_index)
        return {row.window_index: row for row in self.session.execute(query).mappings()}

    def warmup_present_indices(self, schedule_id, first, last, limit):
        closure = AggregateClosure
        query = select(closure.window_index).where(
            closure.schedule_id == schedule_id, closure.time_basis == "event_time",
            closure.window_index.between(first, last), closure.payload_state == "present",
            closure.calculation_status == "computed").order_by(closure.window_index.desc()).limit(limit)
        return list(self.session.scalars(query))

    def warmup_closures(self, schedule_id, first, last):
        return [{"origin_point_id": str(row.origin_point_id), "window_index": row.window_index}
            for row in self.session.execute(select(AggregateClosure.origin_point_id, AggregateClosure.window_index)
                .where(AggregateClosure.schedule_id == schedule_id, AggregateClosure.time_basis == "event_time",
                    AggregateClosure.payload_state == "present", AggregateClosure.window_index >= first,
                    AggregateClosure.window_index <= last).order_by(AggregateClosure.window_index))]

    def prepared_attempt(self, attempt_id, budget):
        if attempt_id is None:
            return None
        self.read_budget(budget.milliseconds())
        size = self.session.scalar(select(func.octet_length(DetectorWarmup.inputs.cast(Text))).where(DetectorWarmup.id == attempt_id))
        if size is not None and size > MAX_SNAPSHOT_BYTES:
            raise EventTimeBudgetError("protection_bytes")
        self.read_budget(budget.milliseconds())
        row = self.session.get(DetectorWarmup, attempt_id, populate_existing=True)
        return document(row) if row else None

    def add_cleanup_operation(self, values, budget):
        self.read_budget(budget.milliseconds())
        self.session.add(AggregateCleanupOperation(**values))
        self.session.flush()

    def cleanup_operation(self, aggregate_id, operation_id, lock=False):
        query = select(AggregateCleanupOperation).where(AggregateCleanupOperation.id == operation_id,
            AggregateCleanupOperation.aggregate_id == aggregate_id)
        if lock:
            query = query.execution_options(populate_existing=True)
        row = self.session.scalar(query.with_for_update() if lock else query)
        return row

    def cleanup_batch(self, aggregate_id, cutoff, budget):
        from sqlalchemy import and_, or_
        at = datetime.fromisoformat(cutoff["start_utc"])
        from uuid import UUID
        point_id = UUID(cutoff["origin_point_id"])
        self.read_budget(min(1000, budget.milliseconds()))
        return list(self.session.scalars(select(AggregateClosure).where(
            AggregateClosure.aggregate_id == aggregate_id, AggregateClosure.payload_state == "present",
            AggregateClosure.calculation_status == "computed",
            or_(AggregateClosure.start_utc < at,
                and_(AggregateClosure.start_utc == at, AggregateClosure.origin_point_id >= point_id))
            ).order_by(AggregateClosure.start_utc, AggregateClosure.origin_point_id.desc()).limit(256)))

    def compact_point(self, closure, budget):
        """Manual details-first compaction remains protected by its stopped fence."""
        if self.compact_memberships(closure.origin_point_id, budget).cursor is not None:
            return False
        if self.compact_outcomes(closure.origin_point_id, budget) is not None:
            return False
        return self.clear_payload(closure, budget)
