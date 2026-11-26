"""Detector SQL and locking. Never commits; caller owns the UnitOfWork."""

from copy import deepcopy
from datetime import UTC, datetime, timedelta
from functools import wraps
from uuid import UUID, uuid4

from sqlalchemy import JSON, DateTime, case, delete, func, or_, select, text
from sqlalchemy.orm import defer

from ...detection.contracts import DetectionError, StaleCandidate, digest
from ...detection.execution import (
    LOCK_CLASS,
    LOCK_ID,
    ExecutionOwner,
    reason_details,
    require_owner,
    safe_reason,
)
from ...models import (
    Aggregate,
    AggregateClosure,
    AggregateSchedule,
    AggregateSnapshot,
    Detector,
    DetectorCommand,
    DetectorCoordinator,
    DetectorOutcome,
    DetectorRecovery,
    DetectorWarmup,
    Finding,
    WorkingWindowPoint,
)
from ...models.detectors import DeletedDetectorCreateKey


def snapshot(row):
    return deepcopy({column.key: utc(getattr(row, column.key)) for column in row.__table__.columns})


def utc(value):
    return value.astimezone(UTC) if isinstance(value, datetime) else value


def create_key_hash(actor, key):
    return digest([str(actor), key])


def single_flush(method):
    @wraps(method)
    def call(self, *args, **kwargs):
        # Revision and data are one UPDATE, even when candidate validation reads
        # other rows before the explicit final flush.
        with self.session.no_autoflush:
            return method(self, *args, **kwargs)
    return call


class SqlAlchemyDetectorRepository:
    def __init__(self, session):
        self.session = session

    def command(self, actor, action, key):
        # Dedicated signed int64 namespace derived from all scope components.
        # A hash collision only serializes unrelated commands; uniqueness is SQL.
        token = int(digest([str(actor), action, key])[:16], 16)
        if token >= 2**63:
            token -= 2**64
        self.session.execute(select(func.set_config("lock_timeout", "5000", True)))
        self.session.execute(select(func.set_config("statement_timeout", "30000", True)))
        self.session.execute(select(func.pg_advisory_xact_lock(token)))
        row = self.session.scalar(select(DetectorCommand).where(
            DetectorCommand.actor_id == actor, DetectorCommand.action == action, DetectorCommand.key == key))
        return snapshot(row) if row else None

    def receipt(self, actor, action, key, fingerprint, detector_id):
        values = self.session.execute(select(Detector.execution_generation, Detector.start_request_id).where(
            Detector.id == detector_id)).one()
        row = DetectorCommand(id=uuid4(), actor_id=actor, action=action, key=key,
            fingerprint=fingerprint, detector_id=detector_id,
            recorded_at=self.session.scalar(select(func.clock_timestamp())),
            execution_generation=values.execution_generation, start_request_id=values.start_request_id)
        self.session.add(row)
        self.session.flush()
        return snapshot(row)

    def deleted_create_key(self, actor, key):
        return self.session.get(DeletedDetectorCreateKey, create_key_hash(actor, key)) is not None

    def delete(self, detector_id):
        aggregate_id = self.session.scalar(select(Detector.aggregate_id).where(Detector.id == detector_id))
        if aggregate_id is None:
            return
        self.aggregate_context(aggregate_id, True)
        detector = self.session.scalar(select(Detector).where(Detector.id == detector_id).with_for_update())
        if detector is None:
            return
        if detector.active_attempt_id is not None:
            detector.active_attempt_id = None
            detector.revision += 1
            self.session.flush()
        keys = self.session.execute(select(DetectorCommand.actor_id, DetectorCommand.key).where(
            DetectorCommand.detector_id == detector_id, DetectorCommand.action == "create"))
        self.session.add_all(DeletedDetectorCreateKey(key_hash=create_key_hash(actor, key)) for actor, key in keys)
        for model in (DetectorCommand, DetectorRecovery, DetectorOutcome, DetectorWarmup):
            self.session.execute(delete(model).where(model.detector_id == detector_id))
        self.session.delete(detector)
        self.session.flush()

    def public_page(self, limit, offset, aggregate_id=None, execution_state=None, name=None):
        conditions = []
        if aggregate_id is not None:
            conditions.append(Detector.aggregate_id == aggregate_id)
        if execution_state is not None:
            conditions.append(Detector.execution_state == execution_state)
        if name:
            match = Detector.name.icontains(name, autoescape=True)
            try:
                identity = UUID(name)
            except ValueError:
                conditions.append(match)
            else:
                conditions.append(or_(match, Detector.id == identity))
        total = self.session.scalar(select(func.count()).select_from(Detector).where(*conditions))
        ids = self.session.scalars(select(Detector.id).where(*conditions).order_by(
            Detector.created_at.desc(), Detector.id.desc()).limit(limit).offset(offset))
        return [self.public_context(identity) for identity in list(ids)], total

    def activity_context(self, detector_id):
        self.session.execute(select(func.set_config("statement_timeout", "5000", True)))
        row = self.session.execute(select(Detector.feature_keys, Detector.feature_names,
            Aggregate.rule["features"].label("aggregate_features"),
            AggregateSchedule.anchor_utc, AggregateSchedule.duration_seconds).select_from(Detector)
            .join(Aggregate, Detector.aggregate_id == Aggregate.id)
            .join(AggregateSchedule, Aggregate.schedule_id == AggregateSchedule.id)
            .where(Detector.id == detector_id)).mappings().first()
        if row is None:
            raise DetectionError("detector_context_not_found")
        return {key: utc(value) for key, value in row.items()}

    def activity_rows(self, detector_id, coordinate, first, last, before, limit):
        outcome, closure, finding = DetectorOutcome, AggregateClosure, Finding
        feature = outcome.data["features"][coordinate]
        result = outcome.data["result"]
        stored = finding.data
        membership = func.coalesce(AggregateSnapshot.metadata_json["membership_count"].astext,
            stored["quality"]["snapshot"]["membership_count"].astext)
        cleared = closure.payload_state == "cleared"
        def retained(from_finding, from_outcome):
            return case((cleared, from_finding), else_=func.coalesce(from_finding, from_outcome))
        query = select(outcome.window_index.label("index"), outcome.kind, outcome.reason,
            func.coalesce(closure.start_utc, outcome.data["start"].astext.cast(DateTime(timezone=True))).label("start_utc"),
            func.coalesce(closure.end_utc, outcome.data["end"].astext.cast(DateTime(timezone=True))).label("end_utc"),
            outcome.data["first_index"].astext.label("range_start"),
            outcome.data["compacted"].as_boolean().label("compacted"),
            cleared.label("cleared"),
            feature["value"].astext.label("raw"), feature["reason"].astext.label("feature_reason"),
            outcome.data["zeroed_features"].label("zeroed_features"),
            outcome.data["feature_error"]["message"].astext.label("error_message"),
            finding.id.label("finding_id"),
            membership.label("membership_count"),
            stored["exact_values"][coordinate].astext.label("finding_actual"),
            stored["zeroed_features"].label("finding_zeroed"),
            retained(stored["expected"][coordinate].astext, result["expected"][coordinate].astext).label("expected"),
            retained(stored["expected_origin"].astext, result["expected_origin"].astext).label("expected_origin"),
            func.coalesce(stored["grade"].astext, result["grade"].astext).label("grade"),
            retained(stored["confidence"].astext, result["confidence"].astext).label("confidence")
        ).select_from(outcome).outerjoin(closure, closure.origin_point_id == outcome.working_point_id
        ).outerjoin(AggregateSnapshot, AggregateSnapshot.closure_id == closure.origin_point_id
        ).outerjoin(finding, (finding.detector_id == outcome.detector_id)
                          & (finding.working_point_id == outcome.working_point_id)
        ).where(outcome.detector_id == detector_id)
        evaluated_range = query.where(outcome.window_index.between(first, last),
            or_(closure.time_basis == "event_time", outcome.working_point_id.is_(None)))
        if before is not None:
            evaluated_range = evaluated_range.where(outcome.window_index < before)
        rows = list(self.session.execute(evaluated_range.order_by(
            outcome.window_index.desc()).limit(limit + 1)).mappings())
        if before is None:
            # One archived range may straddle the right boundary of the requested period.
            following = self.session.execute(query.where(outcome.working_point_id.is_(None),
                outcome.window_index > last).order_by(outcome.window_index).limit(1)).mappings().first()
            if following is not None and following["range_start"] and int(following["range_start"]) <= last:
                rows.insert(0, following)
        return [{key: utc(value) for key, value in row.items()} for row in rows]

    def public_context(self, detector_id):
        # Column projections deliberately never instantiate Detector/its checkpoint.
        columns = [getattr(Detector, key) for key in (
            "id", "aggregate_id", "name", "created_at", "config", "feature_keys", "feature_names",
            "state", "reason", "revision", "accelerated", "step_seconds", "accelerated_used",
            "include_empty_windows", "allow_empty_incomplete", "allow_warmup_gaps",
            "active_attempt_id", "evaluation_start_index", "consumed_index", "evaluated_index",
            "history_mode", "history_start_utc", "history_end_utc", "evaluation_mode", "evaluation_start_utc",
            "updated_at", "execution_state", "execution_generation", "start_request_id",
            "start_requested_at", "execution_started_at", "stopped_at", "failure_code", "last_failure")]
        detector = self.session.execute(select(*columns).where(Detector.id == detector_id)).mappings().first()
        if detector is None:
            raise DetectionError("detector_context_not_found")
        detector = {key: utc(value) for key, value in detector.items()}
        aggregate = self.session.execute(select(Aggregate.schedule_id, Aggregate.name,
            Aggregate.source_identity, Aggregate.source_name, Aggregate.state,
            Aggregate.execution_mode, Aggregate.semantic_basis
            ).where(Aggregate.id == detector["aggregate_id"])).mappings().one()
        schedule = self.session.execute(select(AggregateSchedule.id, AggregateSchedule.anchor_utc,
            AggregateSchedule.duration_seconds, AggregateSchedule.paused, AggregateSchedule.execution_generation,
            AggregateSchedule.active_cleanup_id, AggregateSchedule.online_start_index, AggregateSchedule.next_index
            ).where(AggregateSchedule.id == aggregate["schedule_id"])).mappings().one()
        context = {"detector": detector, "aggregate": dict(aggregate),
            "schedule": {key: utc(value) for key, value in schedule.items()},
            "now": utc(self.session.scalar(select(func.clock_timestamp())))}
        index = (detector["consumed_index"] + 1 if detector["consumed_index"] is not None
                 else detector["evaluation_start_index"])
        context["next_start"] = None
        if index is not None:
            base = context["schedule"]["anchor_utc"] + timedelta(seconds=index * schedule["duration_seconds"])
            if detector["evaluation_mode"] != "legacy":
                context["next_start"] = base
                return context
            # Return one UTC boundary, never the full archive history.
            context["next_start"] = utc(self.session.scalar(text("""WITH RECURSIVE boundary(t) AS (
                SELECT CAST(:base AS timestamptz)
                UNION ALL
                SELECT next.t FROM boundary b CROSS JOIN LATERAL (
                    SELECT max((span->>'end_utc')::timestamptz) AS t
                    FROM logs.aggregates a, jsonb_array_elements(a.skipped_ranges) span
                    WHERE a.id=:id AND span->>'reason'='intentional_archive'
                      AND (span->>'start_utc')::timestamptz <= b.t
                      AND (span->>'end_utc')::timestamptz > b.t) next WHERE next.t IS NOT NULL
                ) SELECT max(t) FROM boundary"""), {"base": base, "id": detector["aggregate_id"]}))
        return context

    def public_warmup(self, attempt_id):
        # Strip vector/value fields inside PostgreSQL, not after fetching JSONB.
        # The pure shared summary receives only bounded per-window metadata.
        row = self.session.execute(text("""SELECT cutoff, plan, status, reason,
            COALESCE((SELECT jsonb_agg(jsonb_build_object(
              'start', i->'start', 'end', i->'end', 'completeness', i->'completeness',
              'quality_reason', i->'quality_reason', 'warning_reasons', i->'warning_reasons',
              'zeroed_features', i->'zeroed_features') ||
              CASE WHEN i ? 'ml_input' THEN jsonb_build_object('ml_input', true) ELSE '{}'::jsonb END ||
              CASE WHEN i ? 'exact' THEN jsonb_build_object('exact', true) ELSE '{}'::jsonb END)
              FROM (SELECT value AS i FROM jsonb_array_elements(inputs) WITH ORDINALITY AS x(value,n)
                    WHERE n <= 4096) lightweight), '[]'::jsonb) AS inputs
            FROM logs.detector_warmups WHERE id=:id"""), {"id": attempt_id}).mappings().first()
        return {**dict(row), "cutoff": utc(row["cutoff"])} if row else None

    def public_recovery(self, detector_id):
        row = self.session.execute(select(DetectorRecovery.reason, DetectorRecovery.first_index,
            DetectorRecovery.last_index, DetectorRecovery.started_at).where(
                DetectorRecovery.detector_id == detector_id).order_by(
                    DetectorRecovery.started_at.desc(), DetectorRecovery.id.desc()).limit(1)).mappings().first()
        return {key: utc(value) for key, value in row.items()} if row else None

    def public_result(self, detector_id, index):
        if index is None:
            return None
        # A refused attempt has no snapshot reference. Its independently
        # recorded attempt start is available without inventing such a boundary.
        aggregation_started = case((AggregateClosure.calculation_status == "uncomputed",
            AggregateClosure.execution["started_at"].astext.cast(DateTime(timezone=True))),
            else_=AggregateClosure.snapshot_reference_at)
        end = func.coalesce(AggregateClosure.end_utc, DetectorOutcome.data["end"].astext.cast(DateTime(timezone=True)))
        row = self.session.execute(select(DetectorOutcome.window_index.label("index"),
            DetectorOutcome.kind, DetectorOutcome.reason,
            func.coalesce(AggregateClosure.start_utc, DetectorOutcome.data["start"].astext.cast(DateTime(timezone=True))).label("start_utc"),
            end.label("end_utc"), end.label("scheduled_at"),
            aggregation_started.label("aggregation_started_at"),
            AggregateClosure.closed_at.label("aggregation_completed_at"),
            func.coalesce(AggregateClosure.time_basis, "event_time").label("time_basis"),
            func.coalesce(AggregateClosure.origin, "intentional_archive").label("origin"),
            AggregateClosure.close_not_before_at,
            DetectorOutcome.data["actual_started_at"].astext.label("evaluation_started_at"),
            DetectorOutcome.data["actual_completed_at"].astext.label("evaluation_completed_at"),
            DetectorOutcome.data["completeness_reason"].astext.label("completeness_reason"),
            DetectorOutcome.data["zeroed_features"].label("zeroed_features"),
            DetectorOutcome.data["feature_error"].label("feature_error"),
            DetectorOutcome.data["late"].as_boolean().label("late")
            ).outerjoin(AggregateClosure, AggregateClosure.origin_point_id == DetectorOutcome.working_point_id).where(
                DetectorOutcome.detector_id == detector_id, DetectorOutcome.window_index == index)).mappings().first()
        return {key: utc(value) for key, value in row.items()} if row else None

    def public_next_point(self, schedule_id, index):
        row = self.session.execute(select(WorkingWindowPoint.start_utc, WorkingWindowPoint.end_utc).where(
            WorkingWindowPoint.schedule_id == schedule_id, WorkingWindowPoint.window_index >= index
            ).order_by(WorkingWindowPoint.window_index).limit(1)).mappings().first()
        return {key: utc(value) for key, value in row.items()} if row else None

    def working_closure(self, schedule_id, index):
        row = self.session.scalar(select(AggregateClosure).where(
            AggregateClosure.schedule_id == schedule_id, AggregateClosure.window_index == index))
        return snapshot(row) if row else None

    def check_owner(self, owner):
        require_owner(owner)
        self.session.execute(select(func.set_config("lock_timeout", "5000", True)))
        self.session.execute(select(func.set_config("statement_timeout", "30000", True)))
        row = self._row(DetectorCoordinator, 1, True)
        held = self.session.scalar(text("""SELECT EXISTS (SELECT 1 FROM pg_locks
            WHERE locktype='advisory' AND classid=:class AND objid=:key AND objsubid=2
            AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
            AND pid=:pid AND granted AND mode='ExclusiveLock')"""),
            {"class": LOCK_CLASS, "key": LOCK_ID, "pid": owner.backend_pid})
        if (not held or row.owner_id != owner.owner_id or row.generation != owner.generation
                or row.backend_pid != owner.backend_pid):
            raise StaleCandidate("ownership_lost")
        import json
        self.session.execute(select(func.set_config("diploma.detector_owner", json.dumps({
            "id": str(owner.owner_id), "generation": owner.generation, "pid": owner.backend_pid}), True)))

    def acquire_owner(self, owner_id, backend_pid):
        self.session.execute(select(func.set_config("lock_timeout", "5000", True)))
        self.session.execute(select(func.set_config("statement_timeout", "30000", True)))
        row = self._row(DetectorCoordinator, 1, True)
        owner = ExecutionOwner(owner_id, row.generation + 1, backend_pid)
        # Prove the session lock before publishing the next fencing generation.
        held = self.session.scalar(text("""SELECT EXISTS (SELECT 1 FROM pg_locks
            WHERE locktype='advisory' AND classid=:class AND objid=:key AND objsubid=2
            AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
            AND pid=:pid AND granted AND mode='ExclusiveLock')"""),
            {"class": LOCK_CLASS, "key": LOCK_ID, "pid": backend_pid})
        if not held:
            raise StaleCandidate("ownership_lost")
        row.generation, row.owner_id, row.backend_pid = owner.generation, owner_id, backend_pid
        row.acquired_at = self.session.scalar(select(func.clock_timestamp()))
        self.session.flush()
        return owner

    def candidates(self, after=None, limit=100):
        query = select(Detector.id).where(Detector.execution_state.in_(("requested", "starting", "running")))
        if after is not None:
            query = query.where(Detector.id > after)
        return list(self.session.scalars(query.order_by(Detector.id).limit(limit)))

    def recovery(self, detector_id):
        return [snapshot(row) for row in self.session.scalars(select(DetectorRecovery).where(
            DetectorRecovery.detector_id == detector_id).order_by(DetectorRecovery.started_at, DetectorRecovery.id))]

    def last_result(self, detector_id, index):
        if index is None:
            return None
        row = self.session.execute(select(Detector.consumed_index, Detector.evaluated_index,
            Detector.last_consumed_projection, Detector.last_evaluated_projection).where(Detector.id == detector_id)).one()
        result = (row.last_consumed_projection if index == row.consumed_index else
                  row.last_evaluated_projection if index == row.evaluated_index else None)
        return deepcopy(result)

    def record_recovery(self, context, reason, generation):
        detector, schedule = context["detector"], context["schedule"]
        if detector["evaluation_start_index"] is None:
            return
        first = (detector["consumed_index"] + 1 if detector["consumed_index"] is not None
                 else detector["evaluation_start_index"])
        # scheduled_at = anchor + (index + 1)*duration, inclusive at DB now.
        elapsed = (context["now"] - schedule["anchor_utc"] - timedelta(seconds=min(schedule["duration_seconds"], 300))) // timedelta(seconds=schedule["duration_seconds"])
        last = elapsed - 1
        if last >= first:
            self.session.add(DetectorRecovery(id=uuid4(), detector_id=detector["id"],
                first_index=first, last_index=last, reason=reason, started_at=context["now"],
                coordinator_generation=generation))
            self.session.flush()

    @single_flush
    def control(self, context, state, reason=None, new_request=False, *, attempt=None, preserve_attempt=False):
        detector = self._row(Detector, context["detector"]["id"], True)
        if detector.revision != context["detector"]["revision"]:
            raise StaleCandidate("stale_detector_candidate")
        detector.execution_state = state
        detector.failure_code = reason if state == "failed" else None
        detector.execution_generation += 1
        detector.revision += 1
        detector.updated_at = context["now"]
        if new_request:
            detector.start_request_id = uuid4()
            detector.start_requested_at = context["now"]
            if detector.first_start_requested_at is None:
                detector.first_start_requested_at = context["now"]
            if detector.checkpoint is None:
                if attempt is not None:
                    attempt["plan"]["start_request_id"] = str(detector.start_request_id)
                    self.session.add(DetectorWarmup(**attempt))
                    detector.active_attempt_id = attempt["id"]
                    detector.state, detector.reason = "warming", None
                elif not preserve_attempt:
                    prepared = self.session.get(DetectorWarmup, detector.active_attempt_id) if detector.active_attempt_id else None
                    if not prepared or prepared.status != "prepared" or prepared.inputs_hash != digest(prepared.inputs):
                        detector.active_attempt_id = None
        if state == "failed":
            self._failure(detector, safe_reason(reason), reason)
        if state == "running":
            detector.execution_started_at = context["now"]
            detector.state, detector.reason = "ready", None
        if state == "stopped":
            detector.stopped_at = context["now"]
        self.session.flush()

    def _failure(self, detector, code, reason=None):
        detector.failure_code = code
        detector.last_failure = {"code": code, "at": utc(detector.updated_at).isoformat(),
            "start_request_id": str(detector.start_request_id) if detector.start_request_id else None,
            "details": reason_details(reason or code)}

    def _row(self, model, identity, lock=False):
        query = select(model).where(model.id == identity).execution_options(populate_existing=True)
        row = self.session.scalar(query.with_for_update() if lock else query)
        if row is None:
            raise DetectionError("detector_context_not_found")
        return row

    def aggregate_context(self, aggregate_id, lock=False):
        if lock:
            self.session.execute(select(func.set_config("lock_timeout", "5000", True)))
            self.session.execute(select(func.set_config("statement_timeout", "30000", True)))
        aggregate = self._row(Aggregate, aggregate_id)
        schedule = self._row(AggregateSchedule, aggregate.schedule_id, lock)
        if lock:
            self.session.refresh(aggregate)
        return {"aggregate": snapshot(aggregate), "schedule": snapshot(schedule),
                "now": self.session.scalar(select(func.clock_timestamp())).astimezone(UTC)}

    def read_context(self, detector_id):
        detector = self._row(Detector, detector_id)
        return {**self.aggregate_context(detector.aggregate_id), "detector": snapshot(detector)}

    def worker_context(self, detector_id):
        detector_fields = ("id", "state", "execution_state", "revision", "config_hash", "evaluation_mode",
            "consumed_index", "evaluated_index", "evaluation_start_index", "start_request_id",
            "active_attempt_id", "execution_generation")
        schedule_fields = ("anchor_utc", "duration_seconds", "online_start_index", "paused", "active_cleanup_id")
        has_checkpoint = case((Detector.execution_state == "starting",
            Detector.checkpoint.is_not(None) & (Detector.checkpoint != JSON.NULL)), else_=False)
        row = self.session.execute(select(*(getattr(Detector, key) for key in detector_fields),
            *(getattr(AggregateSchedule, key) for key in schedule_fields),
            AggregateSchedule.execution_generation.label("schedule_generation"),
            Aggregate.execution_mode, Aggregate.skipped_ranges, DetectorWarmup.status.label("warmup_status"),
            has_checkpoint.label("has_checkpoint"), func.clock_timestamp().label("now"))
            .select_from(Detector)
            .join(Aggregate, Detector.aggregate_id == Aggregate.id)
            .join(AggregateSchedule, Aggregate.schedule_id == AggregateSchedule.id)
            .outerjoin(DetectorWarmup, Detector.active_attempt_id == DetectorWarmup.id)
            .where(Detector.id == detector_id)).mappings().first()
        if row is None:
            raise DetectionError("detector_context_not_found")
        return {"detector": {key: row[key] for key in (*detector_fields, "has_checkpoint")},
                "schedule": {**{key: utc(row[key]) for key in schedule_fields},
                             "execution_generation": row["schedule_generation"]},
                "aggregate": {key: row[key] for key in ("execution_mode", "skipped_ranges")},
                "warmup": {"status": row["warmup_status"]}, "now": utc(row["now"])}

    def history_metadata(self, detector_id, attempt_id):
        # One bounded statement pins all metadata used by this history batch.
        row = self.session.execute(select(Detector, Aggregate, AggregateSchedule, DetectorWarmup)
            .select_from(Detector)
            .join(Aggregate, Aggregate.id == Detector.aggregate_id)
            .join(AggregateSchedule, AggregateSchedule.id == Aggregate.schedule_id)
            .join(DetectorWarmup, DetectorWarmup.id == Detector.active_attempt_id)
            .where(Detector.id == detector_id, DetectorWarmup.id == attempt_id,
                   DetectorWarmup.detector_id == detector_id)
            .execution_options(populate_existing=True)).one_or_none()
        if row is None:
            raise StaleCandidate("stale_warmup_plan")
        detector, aggregate, schedule, attempt = row
        return ({"detector": snapshot(detector), "aggregate": snapshot(aggregate),
                 "schedule": snapshot(schedule)}, snapshot(attempt))

    def lock_context(self, detector_id):
        aggregate_id = self.session.scalar(select(Detector.aggregate_id).where(Detector.id == detector_id))
        if aggregate_id is None:
            raise DetectionError("detector_context_not_found")
        context = self.aggregate_context(aggregate_id, True)
        detector = self._row(Detector, detector_id, True)
        return {**context, "detector": snapshot(detector)}

    def create(self, values):
        self.session.add(Detector(**values))
        self.session.flush()

    def _points(self, query):
        # Technical UTC transport preserves Python's full supported date range.
        rows = self.session.execute(query.options(defer(WorkingWindowPoint.event_time_min),
            defer(WorkingWindowPoint.event_time_max)).add_columns(
            func.timezone("UTC", WorkingWindowPoint.event_time_min),
            func.timezone("UTC", WorkingWindowPoint.event_time_max)))
        result = []
        for point, minimum, maximum in rows:
            data = deepcopy({column.key: utc(getattr(point, column.key))
                for column in point.__table__.columns
                if column.key not in {"event_time_min", "event_time_max"}})
            data["event_time_min"] = minimum.replace(tzinfo=UTC) if minimum else None
            data["event_time_max"] = maximum.replace(tzinfo=UTC) if maximum else None
            result.append(data)
        return result

    def next_working_point(self, schedule_id, after_index, evaluation_start_index, *, exact=False):
        query = select(WorkingWindowPoint).where(
            WorkingWindowPoint.schedule_id == schedule_id,
            WorkingWindowPoint.window_index >= evaluation_start_index)
        if after_index is not None:
            query = query.where(WorkingWindowPoint.window_index > after_index)
        if exact:
            index = after_index + 1 if after_index is not None else evaluation_start_index
            query = query.where(WorkingWindowPoint.window_index == index)
        rows = self._points(query.order_by(WorkingWindowPoint.window_index).limit(1))
        return rows[0] if rows else None

    def validate_working_context(self, context):
        """Reject an already-stale cursor before loading its removable payload."""
        old = context["detector"]
        row = self.session.execute(select(Detector.revision, Detector.consumed_index,
            Detector.evaluation_start_index, Detector.execution_generation, Detector.execution_state)
            .where(Detector.id == old["id"])).mappings().first()
        if row is None or any(row[key] != old[key] for key in row):
            raise StaleCandidate("stale_detector_candidate")

    def working_inputs(self, schedule_id, starts, before_read=None):
        query = select(WorkingWindowPoint).where(
            WorkingWindowPoint.schedule_id == schedule_id,
            WorkingWindowPoint.start_utc.in_(starts))
        from .warmup_payload import warmup_payload_preflight
        warmup_payload_preflight(self.session, schedule_id, starts, before_read)
        if before_read:
            before_read()
        return self._points(query.order_by(WorkingWindowPoint.window_index))

    def attempt(self, attempt_id):
        return snapshot(self._row(DetectorWarmup, attempt_id))

    def _checked(self, context, attempt_id=None):
        self.check_owner(context.get("ownership"))
        expected = context["detector"]
        detector = self._row(Detector, expected["id"], True)
        if (detector.revision != expected["revision"] or detector.config_hash != expected["config_hash"]
                or detector.consumed_index != expected["consumed_index"]
                or detector.state == "stopped"
                or detector.execution_state not in {"starting", "running"}
                or detector.execution_generation != expected["execution_generation"]
                or detector.start_request_id != expected["start_request_id"]
                or detector.active_attempt_id != expected["active_attempt_id"]
                or attempt_id is not None and detector.active_attempt_id != attempt_id):
            raise StaleCandidate("stale_detector_candidate")
        detector.revision += 1
        detector.updated_at = self.session.scalar(select(func.clock_timestamp()))
        return detector

    @single_flush
    def select_attempt(self, context, attempt):
        detector = self._checked(context)
        detector.active_attempt_id = attempt["id"]
        detector.state, detector.reason = "warming", None
        self.session.add(DetectorWarmup(**attempt))
        self.session.flush()

    @single_flush
    def save_warmup_inputs(self, context, attempt_id, inputs, status, reason):
        detector = self._checked(context, attempt_id)
        attempt = self._row(DetectorWarmup, attempt_id, True)
        if attempt.status != "preparing":
            raise StaleCandidate("warmup_inputs_already_committed")
        attempt.inputs, attempt.inputs_hash = inputs, digest(inputs)
        attempt.status, attempt.reason = status, reason
        detector.state = "warming" if status == "prepared" else "waiting"
        detector.reason = reason
        if reason:
            detector.execution_state, detector.failure_code = "failed", safe_reason(reason)
            self._failure(detector, detector.failure_code, reason)
        self.session.flush()

    @single_flush
    def save_warmup(self, context, attempt_id, checkpoint, evaluation_start_index):
        detector = self._checked(context, attempt_id)
        attempt = self._row(DetectorWarmup, attempt_id, True)
        if attempt.status != "prepared" or digest(attempt.inputs) != attempt.inputs_hash:
            raise StaleCandidate("warmup_inputs_changed")
        detector.checkpoint = checkpoint
        detector.state, detector.reason = "ready", None
        detector.evaluation_start_index = evaluation_start_index
        detector.accelerated_used = detector.accelerated
        detector.execution_state, detector.failure_code = "running", None
        detector.execution_started_at = detector.updated_at
        attempt.status = "ready"
        self.session.flush()

    @single_flush
    def save_transition(self, context, point, checkpoint, outcome, finding):
        detector = self._checked(context)
        if detector.state != "ready" or detector.execution_state != "running":
            raise StaleCandidate("detector_not_ready")
        if point.get("payload_state") == "cleared":
            stored = self.session.get(AggregateClosure, point["id"], populate_existing=True)
            if stored is None or stored.payload_state != "cleared":
                raise StaleCandidate("input_identity_changed")
        else:
            stored = self._row(WorkingWindowPoint, point["id"])
        if stored.schedule_id != context["schedule"]["id"] or stored.window_index != point["window_index"]:
            raise StaleCandidate("input_identity_changed")
        if detector.config.get("adaptation_mode") != "fixed":
            detector.checkpoint = checkpoint
        detector.consumed_index = point["window_index"]
        provenance = [snapshot(row) for row in self.session.scalars(select(DetectorRecovery).where(
            DetectorRecovery.detector_id == detector.id,
            DetectorRecovery.first_index <= point["window_index"],
            DetectorRecovery.last_index >= point["window_index"]))]
        provenance = [{**r, "id": str(r["id"]), "detector_id": str(r["detector_id"]),
                       "started_at": r["started_at"].isoformat()} for r in provenance]
        outcome = {**outcome, "data": {**outcome["data"], "recovery": provenance, "late": bool(provenance)}}
        def json_value(value):
            if isinstance(value, (datetime, UUID)):
                return value.isoformat() if isinstance(value, datetime) else str(value)
            if isinstance(value, dict):
                return {k: json_value(v) for k, v in value.items()}
            if isinstance(value, list):
                return [json_value(v) for v in value]
            return value
        projection = json_value({"point": point, "outcome": {**outcome, "window_index": point["window_index"]}})
        detector.last_consumed_projection = projection
        if outcome["kind"] == "evaluated":
            detector.evaluated_index = point["window_index"]
            detector.last_evaluated_projection = projection
        self.session.add(DetectorOutcome(id=uuid4(), detector_id=detector.id,
            working_point_id=point["id"], window_index=point["window_index"],
            revision=detector.revision, **outcome))
        if finding is not None:
            finding = {**finding, "recovery": provenance, "late": bool(provenance),
                "evaluation_started_at": outcome["data"]["actual_started_at"],
                "evaluation_completed_at": outcome["data"]["actual_completed_at"]}
            self.session.add(Finding(id=uuid4(), detector_id=detector.id,
                working_point_id=point["id"], created_at=detector.updated_at, late=bool(provenance), data=finding))
        self.session.flush()

    @single_flush
    def save_archive_skip(self, context, first_index, last_index, start, end):
        detector = self._checked(context)
        detector.consumed_index = last_index
        data = {"first_index": first_index, "start": start.isoformat(), "end": end.isoformat(), "late": False}
        outcome = {"kind": "skipped", "reason": "intentional_archive", "data": data}
        detector.last_consumed_projection = {"point": None, "outcome": {**outcome, "window_index": last_index}}
        self.session.add(DetectorOutcome(id=uuid4(), detector_id=detector.id, working_point_id=None,
            window_index=last_index, revision=detector.revision, **outcome))
        self.session.flush()

    @single_flush
    def diagnose(self, context, state, reason, *, retry=False):
        detector = self._checked(context)
        detector.state, detector.reason = state, safe_reason(reason)
        if state in {"error", "waiting"} and not retry:
            detector.execution_state, detector.failure_code = "failed", safe_reason(reason)
            self._failure(detector, detector.failure_code, reason)
        self.session.flush()

    @single_flush
    def stop_for_aggregate(self, aggregate_id, reason, at):
        # AggregateService already owns schedule-lock, shared with all final saves.
        rows = self.session.scalars(select(Detector).where(Detector.aggregate_id == aggregate_id)
            .order_by(Detector.id).with_for_update().execution_options(populate_existing=True))
        for detector in rows:
            if detector.state != "stopped":
                detector.state, detector.reason = "stopped", reason
                detector.execution_state = "terminated"
                detector.execution_generation += 1
                detector.revision += 1
                detector.updated_at = at
        self.session.flush()
