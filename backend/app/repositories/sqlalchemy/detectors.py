"""Detector SQL and locking. Never commits; caller owns the UnitOfWork."""

from copy import deepcopy
from datetime import UTC, datetime, timedelta
from functools import lru_cache, wraps
from uuid import UUID, uuid4

from sqlalchemy import (
    JSON,
    BigInteger,
    DateTime,
    Integer,
    Text,
    bindparam,
    case,
    delete,
    func,
    literal,
    or_,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import defer

from ...detection.contracts import DetectionError, StaleCandidate, canonical_size, digest
from ...detection.execution import (
    LOCK_CLASS,
    LOCK_ID,
    ExecutionOwner,
    reason_details,
    require_owner,
    safe_reason,
)
from ...detection.replay import CheckpointRef
from ...detection.timing import next_detector_index, recovery_range
from ...models import (
    Aggregate,
    AggregateClosure,
    AggregateEntity,
    AggregateSchedule,
    AggregateSnapshot,
    Detector,
    DetectorCommand,
    DetectorCoordinator,
    DetectorEntityState,
    DetectorOutcome,
    DetectorRecovery,
    DetectorReplay,
    DetectorWarmup,
    EntityAggregatePoint,
    Finding,
    WorkingWindowPoint,
)
from ...models.detectors import DeletedDetectorCreateKey
from .detector_replay import SqlAlchemyDetectorReplay
from .entity_history import unobserved_entity, visible_value

_HELD = """
    c.owner_id=:owner AND c.generation=:generation AND c.backend_pid=:pid
    AND EXISTS (SELECT 1 FROM pg_locks
        WHERE locktype='advisory' AND classid=:class AND objid=:key AND objsubid=2
        AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
        AND pid=c.backend_pid AND granted AND mode='ExclusiveLock')
"""


def _owner_parameters(owner):
    require_owner(owner)
    return {"class": LOCK_CLASS, "key": LOCK_ID, "pid": owner.backend_pid,
            "owner": owner.owner_id, "generation": owner.generation}


def snapshot(row):
    return deepcopy({column.key: utc(getattr(row, column.key)) for column in row.__table__.columns
                     if column.key != "checkpoint_header"})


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


class SqlAlchemyDetectorRepository(SqlAlchemyDetectorReplay):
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
        for model in (DetectorCommand, DetectorRecovery, DetectorOutcome, DetectorWarmup,
                      DetectorEntityState):
            self.session.execute(delete(model).where(model.detector_id == detector_id))
        self.session.delete(detector)
        self.session.flush()

    def public_page(self, limit, offset, aggregate_id=None, execution_state=None, name=None, kind=None):
        conditions = []
        if aggregate_id is not None:
            conditions.append(Detector.aggregate_id == aggregate_id)
        if execution_state is not None:
            conditions.append(Detector.execution_state == execution_state)
        if kind is not None:
            conditions.append(Detector.kind == kind)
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
        row = self.session.execute(select(Detector.kind, Detector.feature_keys, Detector.feature_names,
            Aggregate.rule["features"].label("aggregate_features"),
            AggregateSchedule.anchor_utc, AggregateSchedule.duration_seconds).select_from(Detector)
            .join(Aggregate, Detector.aggregate_id == Aggregate.id)
            .join(AggregateSchedule, Aggregate.schedule_id == AggregateSchedule.id)
            .where(Detector.id == detector_id)).mappings().first()
        if row is None:
            raise DetectionError("detector_context_not_found")
        return {key: utc(value) for key, value in row.items()}

    def activity_rows(self, detector_id, coordinate, first, last, before, limit, entity_key=None):
        outcome, closure, finding = DetectorOutcome, AggregateClosure, Finding
        feature = outcome.data["features"][coordinate]
        result = outcome.data["result"]
        stored = finding.data
        membership = func.coalesce(AggregateSnapshot.metadata_json["membership_count"].astext,
            stored["quality"]["snapshot"]["membership_count"].astext)
        cleared = closure.payload_state == "cleared"
        def retained(from_finding, from_outcome):
            return case((cleared, from_finding), else_=func.coalesce(from_finding, from_outcome))
        actual = stored["exact_values"][coordinate].astext
        raw = feature["value"].astext
        reference = stored["expected"][coordinate].astext
        origin = stored["expected_origin"].astext
        original = literal(None)
        if entity_key:
            actual = stored["prepared_input"][coordinate].astext
            raw = outcome.data["prepared_input"][coordinate].astext
            reference = stored["expected_model_coordinates"][coordinate]["value"].astext
            origin = stored["expected_model_coordinates"][coordinate]["origin"].astext
            original = retained(stored["original_feature_values"][coordinate // 2].astext,
                                outcome.data["original_values"][coordinate // 2].astext)
        query = select(outcome.window_index.label("index"), outcome.kind, outcome.reason,
            func.coalesce(closure.start_utc, outcome.data["start"].astext.cast(DateTime(timezone=True))).label("start_utc"),
            func.coalesce(closure.end_utc, outcome.data["end"].astext.cast(DateTime(timezone=True))).label("end_utc"),
            outcome.data["first_index"].astext.label("range_start"),
            outcome.data["compacted"].as_boolean().label("compacted"),
            cleared.label("cleared"),
            raw.label("raw"), original.label("original"),
            (literal(None) if entity_key else feature["reason"].astext).label("feature_reason"),
            outcome.data["zeroed_features"].label("zeroed_features"),
            outcome.data["feature_error"]["message"].astext.label("error_message"),
            finding.id.label("finding_id"),
            membership.label("membership_count"),
            AggregateSnapshot.metadata_json["received_quality"].astext.label("quality"),
            actual.label("finding_actual"),
            stored["zeroed_features"].label("finding_zeroed"),
            retained(reference, result["expected"][coordinate].astext).label("expected"),
            retained(origin, result["expected_origin"].astext).label("expected_origin"),
            func.coalesce(stored["grade"].astext, result["grade"].astext).label("grade"),
            retained(stored["confidence"].astext, result["confidence"].astext).label("confidence")
        ).select_from(outcome).outerjoin(closure, closure.origin_point_id == outcome.working_point_id
        ).outerjoin(AggregateSnapshot, AggregateSnapshot.closure_id == closure.origin_point_id
        ).outerjoin(finding, (finding.detector_id == outcome.detector_id)
                          & (finding.working_point_id == outcome.working_point_id)
                          & finding.entity_point_id.is_not_distinct_from(outcome.entity_point_id)
        ).where(outcome.detector_id == detector_id)
        if entity_key:
            query = query.outerjoin(EntityAggregatePoint, outcome.entity_point_id == EntityAggregatePoint.id
                ).where(or_(EntityAggregatePoint.entity_key == entity_key,
                            outcome.entity_point_id.is_(None) &
                            outcome.reason.is_distinct_from("window_complete")))
        evaluated_range = query.where(outcome.window_index.between(first, last),
            or_(closure.time_basis == "event_time", outcome.working_point_id.is_(None)))
        if before is not None:
            evaluated_range = evaluated_range.where(outcome.window_index < before)
        rows = list(self.session.execute(evaluated_range.order_by(
            outcome.window_index.desc()).limit(limit + 1)).mappings())
        if entity_key:
            # Missing entity outcomes are meaningful only after the detector
            # has consumed the whole window. Preserve the source quality.
            index = closure.window_index
            absent = (select(index.label("index"), closure.start_utc, closure.end_utc,
                             WorkingWindowPoint.completeness.label("quality"))
                .join(Detector, Detector.aggregate_id == closure.aggregate_id)
                .join(WorkingWindowPoint, WorkingWindowPoint.id == closure.origin_point_id)
                .outerjoin(EntityAggregatePoint,
                    (EntityAggregatePoint.closure_id == closure.origin_point_id) &
                    (EntityAggregatePoint.entity_key == entity_key))
                .where(Detector.id == detector_id, index >= Detector.evaluation_start_index,
                    index.between(first, last if before is None else min(last, before - 1)),
                    or_(index < Detector.consumed_index, (index == Detector.consumed_index) &
                        Detector.consumed_entity_key.is_(None)), unobserved_entity(),
                    closure.time_basis == "event_time",
                    ~select(1).where(outcome.detector_id == detector_id,
                        outcome.entity_point_id.is_(None),
                        outcome.reason.is_distinct_from("window_complete"),
                        or_(outcome.window_index == index,
                            outcome.working_point_id.is_(None) & (outcome.window_index > index) &
                            (outcome.data["first_index"].astext.cast(BigInteger) <= index))).exists())
                .order_by(index.desc()).limit(limit + 1))
            rows.extend(dict(row, kind="skipped", reason="entity_absent", finding_id=None)
                        for row in self.session.execute(absent).mappings())
            rows.sort(key=lambda row: row["index"], reverse=True)
        if before is None:
            # A range without a point may straddle the right boundary of the requested period.
            following = self.session.execute(query.where(outcome.working_point_id.is_(None),
                outcome.window_index > last).order_by(outcome.window_index).limit(1)).mappings().first()
            if following is not None and following["range_start"] and int(following["range_start"]) <= last:
                rows.insert(0, following)
        return [{key: utc(value) for key, value in row.items()} for row in rows]

    def public_context(self, detector_id):
        # Column projections deliberately never instantiate Detector/its checkpoint.
        columns = [getattr(Detector, key) for key in (
            "id", "aggregate_id", "name", "created_at", "config", "feature_keys", "feature_names",
            "kind", "history_k", "include_time_of_day", "time_encoding_version", "consumed_entity_key",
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
            Aggregate.execution_mode, Aggregate.semantic_basis, Aggregate.kind,
            Aggregate.entity_field, Aggregate.timezone, Aggregate.rule
            ).where(Aggregate.id == detector["aggregate_id"])).mappings().one()
        schedule = self.session.execute(select(AggregateSchedule.id, AggregateSchedule.anchor_utc,
            AggregateSchedule.duration_seconds, AggregateSchedule.paused, AggregateSchedule.started,
            AggregateSchedule.execution_generation,
            AggregateSchedule.active_cleanup_id, AggregateSchedule.online_start_index, AggregateSchedule.next_index
            ).where(AggregateSchedule.id == aggregate["schedule_id"])).mappings().one()
        context = {"detector": detector, "aggregate": dict(aggregate),
            "schedule": {key: utc(value) for key, value in schedule.items()},
            "now": utc(self.session.scalar(select(func.clock_timestamp())))}
        index = next_detector_index(detector)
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
              'zeroed_features', i->'zeroed_features', 'entity_key', i->'entity_key',
              'selected', i->'selected', 'phase', i->'phase') ||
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

    def public_result(self, detector_id, index, *, evaluated=False):
        if index is None:
            return None
        detector = self.session.execute(select(Detector.kind, Detector.consumed_index,
            Detector.consumed_entity_key, Detector.last_consumed_projection)
            .where(Detector.id == detector_id)).mappings().first()
        if detector is None:
            raise DetectionError("detector_context_not_found")
        # A refused attempt has no snapshot reference. Its independently
        # recorded attempt start is available without inventing such a boundary.
        aggregation_started = case((AggregateClosure.calculation_status == "uncomputed",
            AggregateClosure.execution["started_at"].astext.cast(DateTime(timezone=True))),
            else_=AggregateClosure.snapshot_reference_at)
        end = func.coalesce(AggregateClosure.end_utc, DetectorOutcome.data["end"].astext.cast(DateTime(timezone=True)))
        query = select(DetectorOutcome.window_index.label("index"),
            DetectorOutcome.kind, DetectorOutcome.reason,
            func.coalesce(AggregateClosure.start_utc, DetectorOutcome.data["start"].astext.cast(DateTime(timezone=True))).label("start_utc"),
            end.label("end_utc"), end.label("scheduled_at"),
            aggregation_started.label("aggregation_started_at"),
            AggregateClosure.closed_at.label("aggregation_completed_at"),
            func.coalesce(AggregateClosure.time_basis, "event_time").label("time_basis"),
            func.coalesce(AggregateClosure.origin, DetectorOutcome.reason).label("origin"),
            AggregateClosure.close_not_before_at,
            DetectorOutcome.data["actual_started_at"].astext.label("evaluation_started_at"),
            DetectorOutcome.data["actual_completed_at"].astext.label("evaluation_completed_at"),
            DetectorOutcome.data["completeness_reason"].astext.label("completeness_reason"),
            DetectorOutcome.data["zeroed_features"].label("zeroed_features"),
            DetectorOutcome.data["feature_error"].label("feature_error"),
            DetectorOutcome.data["late"].as_boolean().label("late")
            ).outerjoin(AggregateClosure, AggregateClosure.origin_point_id == DetectorOutcome.working_point_id).where(
                DetectorOutcome.detector_id == detector_id, DetectorOutcome.window_index == index)
        if evaluated:
            query = query.where(DetectorOutcome.kind == "evaluated")
        row = self.session.execute(query.order_by(
            DetectorOutcome.revision.desc(), DetectorOutcome.id.desc()).limit(1)).mappings().first()
        if row:
            return {key: utc(value) for key, value in row.items()}
        if (evaluated or detector["kind"] != "entity" or detector["consumed_index"] != index
                or detector["consumed_entity_key"] is not None):
            return None
        projection = detector["last_consumed_projection"] or {}
        skipped = projection.get("outcome") or {}
        if skipped.get("kind") != "skipped":
            return None
        closure_id = (projection.get("window") or {}).get("id")
        closure = self.session.get(AggregateClosure, UUID(closure_id)) if closure_id else None
        if closure is None or closure.window_index != index:
            return None
        return {"index": index, "kind": "skipped", "reason": skipped.get("reason"),
            "start_utc": utc(closure.start_utc), "end_utc": utc(closure.end_utc),
            "scheduled_at": utc(closure.end_utc),
            "aggregation_started_at": utc(closure.snapshot_reference_at),
            "aggregation_completed_at": utc(closure.closed_at),
            "evaluation_started_at": None, "evaluation_completed_at": None,
            "time_basis": closure.time_basis, "origin": closure.origin,
            "close_not_before_at": utc(closure.close_not_before_at),
            "completeness_reason": None, "zeroed_features": [], "feature_error": None,
            "late": False}

    def public_next_point(self, schedule_id, index):
        row = self.session.execute(select(WorkingWindowPoint.start_utc, WorkingWindowPoint.end_utc).where(
            WorkingWindowPoint.schedule_id == schedule_id, WorkingWindowPoint.window_index >= index
            ).order_by(WorkingWindowPoint.window_index).limit(1)).mappings().first()
        return {key: utc(value) for key, value in row.items()} if row else None

    def working_closure(self, schedule_id, index):
        # Dispatch, list and card only need the grid and closure metadata.
        # Avoid loading the execution JSON or reusing an old identity-map row.
        row = self.session.execute(select(
            AggregateClosure.origin_point_id, AggregateClosure.window_index,
            AggregateClosure.start_utc, AggregateClosure.end_utc, AggregateClosure.close_not_before_at,
            AggregateClosure.payload_state, AggregateClosure.snapshot_reference_at, AggregateClosure.closed_at
        ).where(AggregateClosure.schedule_id == schedule_id,
                AggregateClosure.window_index == index)).mappings().first()
        return {key: utc(value) for key, value in row.items()} if row else None

    def entity_window(self, schedule_id, index):
        return self.entity_windows(schedule_id, index, index).get(index)

    def entity_windows(self, schedule_id, first_index, last_index):
        """A bounded page of canonical entity windows, including empty closures."""
        if (type(first_index) is not int or type(last_index) is not int
                or first_index < 0 or last_index < first_index
                or last_index - first_index >= 4096):
            raise DetectionError("resource_budget:warmup_windows")
        joined = AggregateClosure.__table__.outerjoin(WorkingWindowPoint.__table__,
            WorkingWindowPoint.id == AggregateClosure.origin_point_id)
        conditions = (AggregateClosure.schedule_id == schedule_id,
            AggregateClosure.window_index.between(first_index, last_index))
        size = self.session.scalar(select(func.coalesce(func.sum(
            func.coalesce(func.octet_length(WorkingWindowPoint.evidence_refs.cast(Text)), 0) + 4096), 0))
            .select_from(joined).where(*conditions))
        if size > 64 * 1024**2:
            raise DetectionError("resource_budget:warmup_input_bytes")
        rows = self.session.execute(select(AggregateClosure,
            WorkingWindowPoint.completeness, WorkingWindowPoint.completeness_reason,
            WorkingWindowPoint.evidence_refs, WorkingWindowPoint.event_count,
            WorkingWindowPoint.actual_started_at, WorkingWindowPoint.actual_completed_at)
            .select_from(joined).where(*conditions)
            .order_by(AggregateClosure.window_index)).all()
        result = {}
        for closure, completeness, reason, evidence, count, started, completed in rows:
            if closure.point_kind != "entity_window":
                raise DetectionError("detector_kind_mismatch")
            if (closure.payload_state == "present" and closure.calculation_status == "computed"
                    and started is None):
                raise DetectionError("working_point_gap")
            item = snapshot(closure)
            item.update({"id": closure.origin_point_id, "completeness": completeness,
                "completeness_reason": reason, "evidence_refs": deepcopy(evidence),
                "event_count": count, "actual_started_at": utc(started),
                "actual_completed_at": utc(completed)})
            result[closure.window_index] = item
        return result

    def entity_points(self, aggregate_id, index, after_key=None, limit=100):
        if type(limit) is not int or not 1 <= limit <= 256:
            raise DetectionError("entity_page_limit")
        query = select(EntityAggregatePoint).where(
            EntityAggregatePoint.aggregate_id == aggregate_id,
            EntityAggregatePoint.window_index == index)
        if after_key is not None:
            query = query.where(EntityAggregatePoint.entity_key > after_key)
        query = query.order_by(EntityAggregatePoint.entity_key).limit(limit)
        return self._entity_point_rows(query)

    def entity_points_range(self, aggregate_id, first_index, last_index, after=None, limit=256):
        if (type(limit) is not int or not 1 <= limit <= 256
                or type(first_index) is not int or type(last_index) is not int
                or first_index < 0 or last_index < first_index
                or last_index - first_index >= 4096):
            raise DetectionError("entity_page_limit")
        query = select(EntityAggregatePoint).where(
            EntityAggregatePoint.aggregate_id == aggregate_id,
            EntityAggregatePoint.window_index.between(first_index, last_index))
        if after is not None:
            if (not isinstance(after, tuple) or len(after) != 2 or
                    type(after[0]) is not int or not isinstance(after[1], str)):
                raise DetectionError("entity_page_cursor")
            query = query.where(or_(EntityAggregatePoint.window_index > after[0],
                (EntityAggregatePoint.window_index == after[0]) &
                (EntityAggregatePoint.entity_key > after[1])))
        return self._entity_point_rows(query.order_by(
            EntityAggregatePoint.window_index, EntityAggregatePoint.entity_key).limit(limit))

    def _entity_point_rows(self, query):
        # A page count bounds rows, not their JSON payload. Measure in SQL
        # before materializing any features in the application process.
        sizes = self.session.execute(query.with_only_columns(
            func.coalesce(func.octet_length(EntityAggregatePoint.features.cast(Text)), 0) +
            func.octet_length(EntityAggregatePoint.value_json) + 4096)).scalars()
        if sum(sizes) > 64 * 1024**2:
            raise DetectionError("resource_budget:warmup_input_bytes")
        rows = self.session.execute(query.options(
            defer(EntityAggregatePoint.event_time_min),
            defer(EntityAggregatePoint.event_time_max)).add_columns(
            func.timezone("UTC", EntityAggregatePoint.event_time_min),
            func.timezone("UTC", EntityAggregatePoint.event_time_max)))
        result = []
        for point, minimum, maximum in rows:
            value = deepcopy({column.key: getattr(point, column.key)
                for column in point.__table__.columns
                if column.key not in {"event_time_min", "event_time_max"}})
            value["event_time_min"] = minimum.replace(tzinfo=UTC) if minimum else None
            value["event_time_max"] = maximum.replace(tzinfo=UTC) if maximum else None
            result.append(value)
        return result

    def entity_state(self, detector_id, entity_key, *, lock=False):
        query = select(DetectorEntityState).where(
            DetectorEntityState.detector_id == detector_id,
            DetectorEntityState.entity_key == entity_key)
        row = self.session.scalar(query.with_for_update() if lock else query)
        return snapshot(row) if row else None

    def entity_states_page(self, detector_id, search=None, limit=50, offset=0, *,
                           order=None, history=False, descending=True):
        if (type(limit) is not int or not 1 <= limit <= 100
                or type(offset) is not int or offset < 0):
            raise DetectionError("entity_page_limit")
        aggregate_id = self.session.scalar(select(Detector.aggregate_id).where(
            Detector.id == detector_id))
        if aggregate_id is None:
            raise DetectionError("detector_context_not_found")
        conditions = [AggregateEntity.aggregate_id == aggregate_id]
        if search:
            conditions.append(or_(visible_value().icontains(search, autoescape=True),
                                  AggregateEntity.entity_key == search))
        total = self.session.scalar(select(func.count()).select_from(AggregateEntity).where(*conditions))
        join = AggregateEntity.__table__.outerjoin(DetectorEntityState.__table__,
            (DetectorEntityState.detector_id == detector_id) &
            (DetectorEntityState.entity_key == AggregateEntity.entity_key))
        weights = func.jsonb_each_text(literal(order or {}, type_=JSONB)).table_valued("key", "value")
        join = join.outerjoin(weights, weights.c.key == AggregateEntity.entity_key)
        metric = func.coalesce(weights.c.value.cast(Integer), 0)
        if history:
            metric = func.coalesce(func.jsonb_array_length(DetectorEntityState.state["recent"]), metric)
        headers = self.session.execute(select(AggregateEntity.entity_key,
            func.coalesce(func.octet_length(DetectorEntityState.state.cast(Text)), 0) +
            func.coalesce(func.octet_length(DetectorEntityState.last_outcome.cast(Text)), 0) +
            func.octet_length(AggregateEntity.value_json) + 4096)
            .select_from(join).where(*conditions).order_by(
                metric.desc() if descending else metric.asc(),
                AggregateEntity.value_json, AggregateEntity.entity_key)
            .limit(limit).offset(offset)).all()
        if sum(size for _, size in headers) > 16 * 1024**2:
            raise DetectionError("resource_budget:entity_page_bytes")
        keys = [key for key, _ in headers]
        if not keys:
            return [], total
        rows = self.session.execute(select(AggregateEntity.entity_key, AggregateEntity.value_type,
            AggregateEntity.value_json, DetectorEntityState.state,
            DetectorEntityState.last_outcome, DetectorEntityState.updated_at)
            .select_from(join).where(AggregateEntity.aggregate_id == aggregate_id,
                AggregateEntity.entity_key.in_(keys))).mappings()
        by_key = {row["entity_key"]: deepcopy(dict(row)) for row in rows}
        return [by_key[key] for key in keys], total

    def _bound_locks(self):
        transaction = self.session.get_transaction()
        if transaction is None or transaction is not getattr(self, "_bounded_transaction", None):
            self.session.execute(text("""SELECT set_config('lock_timeout','5000',true),
                set_config('statement_timeout','30000',true)"""))
            self._bounded_transaction = self.session.get_transaction()

    def check_owner(self, owner):
        import json
        parameters = _owner_parameters(owner)
        self._bound_locks()
        held = self.session.scalar(text(f"""
            WITH coordinator AS MATERIALIZED (
                SELECT owner_id,generation,backend_pid FROM logs.detector_coordinator
                WHERE id=1 FOR UPDATE
            )
            SELECT set_config('diploma.detector_owner', :authority, true) FROM coordinator c
            WHERE {_HELD}
            """), {**parameters,
                "authority": json.dumps({"id": str(owner.owner_id), "generation": owner.generation,
                                         "pid": owner.backend_pid})})
        if not held:
            raise StaleCandidate("ownership_lost")

    @staticmethod
    @lru_cache(maxsize=1)
    def _head_query():
        # Snapshot-only authorization. Never install a write authority here.
        # Publication still locks and fences the physical owner separately.
        coordinator = DetectorCoordinator.__table__.alias("c")
        return (select(coordinator.c.id, DetectorReplay).select_from(coordinator)
                .outerjoin(DetectorReplay, DetectorReplay.detector_id == bindparam("identity"))
                .where(coordinator.c.id == 1, text(_HELD)).execution_options(populate_existing=True))

    def working_head(self, detector_id, owner):
        parameters = {**_owner_parameters(owner), "identity": detector_id}
        row = self.session.execute(self._head_query(), parameters).first()
        if row is None:
            raise StaleCandidate("ownership_lost")
        return row[1]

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

    def last_result(self, detector_id, index, *, evaluated=False):
        if index is None:
            return None
        row = self.session.execute(select(Detector.consumed_index, Detector.evaluated_index,
            Detector.last_consumed_projection, Detector.last_evaluated_projection).where(Detector.id == detector_id)).one()
        result = (row.last_evaluated_projection if evaluated and index == row.evaluated_index else
                  row.last_consumed_projection if index == row.consumed_index else
                  row.last_evaluated_projection if index == row.evaluated_index else None)
        return deepcopy(result)

    def record_recovery(self, context, reason, generation):
        detector, schedule = context["detector"], context["schedule"]
        first = next_detector_index(detector)
        if first is None:
            return
        closure = (None if detector["evaluation_mode"] == "legacy"
                   else self.working_closure(schedule["id"], first))
        due = recovery_range(context, first, closure)
        if due:
            first, last = due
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

    @staticmethod
    @lru_cache(maxsize=3)
    def _context_query(lock, with_input):
        # Cache only the SQL expression trees. No UUID, session or value from a
        # transaction survives in the template. Both reads execute on every step.
        # A trigger derives the envelope on every change of the full copy.
        # A cold recovery still verifies that copy and the entire replay chain.
        omit = {"checkpoint", "checkpoint_header", "last_consumed_projection", "last_evaluated_projection"}
        columns = tuple(column.key for column in Detector.__table__.columns if column.key not in omit)
        header_sql = func.coalesce(Detector.checkpoint_header, func.jsonb_build_object(
            "checksum", Detector.checkpoint["sha256"].astext, "runtime", Detector.checkpoint["body"]["runtime"],
            "affine", Detector.checkpoint["body"]["affine"])).label("checkpoint_header")
        query = (select(*(getattr(Detector, key) for key in columns), header_sql,
            Aggregate, AggregateSchedule, func.clock_timestamp().label("now"))
            .select_from(Detector).join(Aggregate, Detector.aggregate_id == Aggregate.id)
            .join(AggregateSchedule, Aggregate.schedule_id == AggregateSchedule.id)
            .where(Detector.id == bindparam("identity")).execution_options(populate_existing=True))
        if lock:
            query = query.where(AggregateSchedule.id == bindparam("schedule")).with_for_update(of=Detector)
        if with_input:
            # The unique (schedule, index) identifies exactly one ordinary
            # input. Leave gaps, cleared points, entities and legacy searches
            # to their existing readers in this same read-only snapshot.
            point = WorkingWindowPoint
            coordinator = DetectorCoordinator.__table__.alias("c")
            index = func.coalesce(Detector.consumed_index + 1, Detector.evaluation_start_index)
            query = (query.add_columns(coordinator.c.id.label("authority"), DetectorReplay, point,
                func.timezone("UTC", point.event_time_min).label("minimum"),
                func.timezone("UTC", point.event_time_max).label("maximum"))
                .outerjoin(coordinator, (coordinator.c.id == 1) & text(_HELD))
                .outerjoin(DetectorReplay, DetectorReplay.detector_id == Detector.id)
                .outerjoin(point, (point.schedule_id == AggregateSchedule.id)
                    & (point.window_index == index) & (point.window_index >= Detector.evaluation_start_index)
                    & (Detector.kind == "general") & (Detector.evaluation_mode != "legacy"))
                .options(defer(point.event_time_min), defer(point.event_time_max)))
        return query, columns

    def _working_context(self, detector_id, lock, owner=None):
        # Acquire the schedule first. Re-read all three rows *after* waiting
        # for it, so a change of aggregate or schedule cannot cross the fence.
        parameters = {"identity": detector_id}
        if lock:
            self._bound_locks()
            schedule_id = self.session.scalar(select(AggregateSchedule.id)
                .select_from(Detector).join(Aggregate, Detector.aggregate_id == Aggregate.id)
                .join(AggregateSchedule, Aggregate.schedule_id == AggregateSchedule.id)
                .where(Detector.id == detector_id).with_for_update(of=AggregateSchedule))
            if schedule_id is None:
                raise DetectionError("detector_context_not_found")
            parameters["schedule"] = schedule_id
        if owner is not None:
            parameters.update(_owner_parameters(owner))
        query, columns = self._context_query(lock, owner is not None)
        row = self.session.execute(query, parameters).mappings().first()
        if row is None:
            raise DetectionError("detector_context_not_found")
        extra = {}
        if owner is not None:
            if row["authority"] is None:
                raise StaleCandidate("ownership_lost")
            point = row[WorkingWindowPoint]
            extra = {"head": row[DetectorReplay], "point": self._point_data(
                point, row["minimum"], row["maximum"]) if point is not None else None}
        if row["config"].get("adaptation_mode") == "fixed":
            data = snapshot(self._row(Detector, detector_id, lock))
        else:
            data = {k: utc(row[k]) for k in columns}
            header = row["checkpoint_header"] or {}
            data["checkpoint"] = CheckpointRef(header.get("checksum"), header.get("runtime"), header.get("affine"))
        return {"aggregate": snapshot(row[Aggregate]), "schedule": snapshot(row[AggregateSchedule]),
                "now": utc(row["now"]), "detector": data, **extra}

    def read_context(self, detector_id, *, working=False, owner=None):
        if working:
            return self._working_context(detector_id, False, owner)
        detector = self._row(Detector, detector_id)
        return {**self.aggregate_context(detector.aggregate_id), "detector": snapshot(detector)}

    @staticmethod
    @lru_cache(maxsize=3)
    def _worker_query(by_id, after_cursor):
        detector_fields = ("id", "state", "execution_state", "revision", "config_hash", "evaluation_mode",
            "consumed_index", "evaluated_index", "evaluation_start_index", "start_request_id",
            "active_attempt_id", "execution_generation", "kind", "consumed_entity_key")
        schedule_fields = ("anchor_utc", "duration_seconds", "online_start_index", "paused", "started", "active_cleanup_id")
        has_checkpoint = case((Detector.execution_state == "starting",
            Detector.checkpoint.is_not(None) & (Detector.checkpoint != JSON.NULL)), else_=False)
        # A bounded advisory page. Never fetch model states or input payloads.
        index = case((Detector.consumed_index.is_(None), Detector.evaluation_start_index),
            ((Detector.kind == "entity") & Detector.consumed_entity_key.is_not(None), Detector.consumed_index),
            else_=Detector.consumed_index + 1)
        present = select(WorkingWindowPoint.id).where(
            WorkingWindowPoint.schedule_id == AggregateSchedule.id,
            WorkingWindowPoint.window_index == index).correlate(Detector, AggregateSchedule).exists()
        query = (select(*(getattr(Detector, key) for key in detector_fields),
            *(getattr(AggregateSchedule, key) for key in schedule_fields),
            AggregateSchedule.execution_generation.label("schedule_generation"),
            AggregateSchedule.id.label("schedule_id"),
            Aggregate.execution_mode, Aggregate.skipped_ranges, DetectorWarmup.status.label("warmup_status"),
            AggregateClosure.close_not_before_at, AggregateClosure.origin_point_id,
            case((AggregateClosure.origin_point_id.is_(None), present), else_=False).label("point_without_closure"),
            has_checkpoint.label("has_checkpoint"), func.clock_timestamp().label("now"))
            .select_from(Detector)
            .join(Aggregate, Detector.aggregate_id == Aggregate.id)
            .join(AggregateSchedule, Aggregate.schedule_id == AggregateSchedule.id)
            .outerjoin(DetectorWarmup, Detector.active_attempt_id == DetectorWarmup.id)
            .outerjoin(AggregateClosure, (AggregateClosure.schedule_id == AggregateSchedule.id)
                       & (AggregateClosure.window_index == index)))
        if not by_id:
            query = query.where(Detector.execution_state.in_(("requested", "starting", "running")))
            if after_cursor:
                query = query.where(Detector.id > bindparam("cursor_id"))
            query = query.order_by(Detector.id).limit(bindparam("page_size"))
        else:
            query = query.where(Detector.id == bindparam("identity"))
        return query, detector_fields, schedule_fields

    def worker_context(self, detector_id):
        query, fields, schedule = self._worker_query(True, False)
        row = self.session.execute(query, {"identity": detector_id}).mappings().first()
        if row is None:
            raise DetectionError("detector_context_not_found")
        return self._worker_row(row, fields, schedule)

    def worker_page(self, after, limit):
        query, fields, schedule = self._worker_query(False, after is not None)
        rows = self.session.execute(query, {"cursor_id": after, "page_size": limit}).mappings()
        return [self._worker_row(row, fields, schedule) for row in rows]

    @staticmethod
    def _worker_row(row, detector_fields, schedule_fields):
        return {"detector": {key: row[key] for key in (*detector_fields, "has_checkpoint")},
                "schedule": {**{key: utc(row[key]) for key in schedule_fields},
                             "id": row["schedule_id"], "execution_generation": row["schedule_generation"]},
                "aggregate": {key: row[key] for key in ("execution_mode", "skipped_ranges")},
                "closure": ({"close_not_before_at": utc(row["close_not_before_at"])}
                            if row["origin_point_id"] is not None else None),
                "point_without_closure": row["point_without_closure"],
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

    def lock_context(self, detector_id, *, working=False):
        if working:
            return self._working_context(detector_id, True)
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
        return [self._point_data(*row) for row in rows]

    @staticmethod
    def _point_data(point, minimum, maximum):
        data = deepcopy({column.key: utc(getattr(point, column.key))
            for column in point.__table__.columns
            if column.key not in {"event_time_min", "event_time_max"}})
        data["event_time_min"] = minimum.replace(tzinfo=UTC) if minimum else None
        data["event_time_max"] = maximum.replace(tzinfo=UTC) if maximum else None
        return data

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
            Detector.consumed_entity_key, Detector.evaluation_start_index,
            Detector.execution_generation, Detector.execution_state)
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
        if isinstance(expected.get("checkpoint"), CheckpointRef):
            row = self.session.execute(select(Detector, func.clock_timestamp()).where(Detector.id == expected["id"])
                .options(defer(Detector.checkpoint), defer(Detector.last_consumed_projection),
                         defer(Detector.last_evaluated_projection)).with_for_update()
                .execution_options(populate_existing=True)).first()
            if row is None:
                raise StaleCandidate("stale_detector_candidate")
            detector, now = row
        else:
            detector = self._row(Detector, expected["id"], True)
            now = self.session.scalar(select(func.clock_timestamp()))
        return self._advance_revision(detector, expected, now, attempt_id)

    @staticmethod
    def _advance_revision(detector, expected, now, attempt_id=None):
        if (detector.revision != expected["revision"] or detector.config_hash != expected["config_hash"]
                or detector.consumed_index != expected["consumed_index"]
                or detector.consumed_entity_key != expected.get("consumed_entity_key")
                or detector.state == "stopped"
                or detector.execution_state not in {"starting", "running"}
                or detector.execution_generation != expected["execution_generation"]
                or detector.start_request_id != expected["start_request_id"]
                or detector.active_attempt_id != expected["active_attempt_id"]
                or attempt_id is not None and detector.active_attempt_id != attempt_id):
            raise StaleCandidate("stale_detector_candidate")
        detector.revision += 1
        detector.updated_at = now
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
        self._initialize_replay(detector)
        self.session.flush()

    @single_flush
    def save_entity_warmup(self, context, attempt_id, checkpoint, evaluation_start_index, states):
        detector = self._checked(context, attempt_id)
        if detector.kind != "entity":
            raise DetectionError("detector_kind_mismatch")
        attempt = self._row(DetectorWarmup, attempt_id, True)
        if attempt.status != "prepared" or digest(attempt.inputs) != attempt.inputs_hash:
            raise StaleCandidate("warmup_inputs_changed")
        if type(evaluation_start_index) is not int or evaluation_start_index < 0:
            raise DetectionError("warmup_plan_invalid")
        self.session.execute(delete(DetectorEntityState).where(
            DetectorEntityState.detector_id == detector.id))
        batch, size = [], 0
        for item in states:
            if (not isinstance(item, dict) or not isinstance(item.get("entity_key"), str)
                    or len(item["entity_key"]) != 64 or not isinstance(item.get("state"), dict)):
                raise DetectionError("entity_state_invalid")
            size += canonical_size(item) + 128
            if size > 64 * 1024**2:
                raise DetectionError("resource_budget:entity_state_bytes")
            batch.append({"detector_id": detector.id, "entity_key": item["entity_key"],
                          "state": item["state"], "last_outcome": None,
                          "updated_at": detector.updated_at})
            if len(batch) == 128:
                self.session.execute(DetectorEntityState.__table__.insert(), batch)
                batch = []
        if batch:
            self.session.execute(DetectorEntityState.__table__.insert(), batch)
        detector.checkpoint = checkpoint
        detector.state, detector.reason = "ready", None
        detector.evaluation_start_index = evaluation_start_index
        detector.consumed_index = None
        detector.consumed_entity_key = None
        detector.accelerated_used = detector.accelerated
        detector.execution_state, detector.failure_code = "running", None
        detector.execution_started_at = detector.updated_at
        attempt.status = "ready"
        self._initialize_replay(detector)
        self.session.flush()

    @staticmethod
    @lru_cache(maxsize=1)
    def _transition_query():
        # The service has already locked the schedule and then the detector.
        # Lock the journal head, re-read the input and check for recovery ranges
        # in one statement. An EXISTS keeps overlapping ranges from duplicating
        # the potentially large payload. Read details only if ranges exist.
        point = WorkingWindowPoint
        recovery = select(DetectorRecovery.id).where(
            DetectorRecovery.detector_id == Detector.id,
            DetectorRecovery.first_index <= point.window_index,
            DetectorRecovery.last_index >= point.window_index).correlate(Detector, point).exists()
        return (select(Detector, DetectorReplay, func.clock_timestamp().label("now"),
            point.schedule_id, point.window_index, point.features, point.completeness,
            point.evidence_refs, recovery.label("recovered"))
            .select_from(Detector).join(DetectorReplay, DetectorReplay.detector_id == Detector.id)
            .join(point, point.id == bindparam("point_id"))
            .where(Detector.id == bindparam("identity"))
            .options(defer(Detector.checkpoint), defer(Detector.last_consumed_projection),
                     defer(Detector.last_evaluated_projection))
            .with_for_update(of=(Detector, DetectorReplay)).execution_options(populate_existing=True))

    @single_flush
    def save_transition(self, context, point, checkpoint, outcome, finding):
        expected = context["detector"]
        cleared = point.get("payload_state") == "cleared"
        head, recovered = None, True
        if not cleared and isinstance(expected.get("checkpoint"), CheckpointRef):
            self.check_owner(context.get("ownership"))
            stored = self.session.execute(self._transition_query(),
                {"identity": expected["id"], "point_id": point["id"]}).one_or_none()
            if stored is None:
                raise StaleCandidate("stale_detector_candidate")
            detector = self._advance_revision(stored.Detector, expected, stored.now)
            head, recovered = stored.DetectorReplay, stored.recovered
        else:
            detector = self._checked(context)
            if cleared:
                stored = self.session.get(AggregateClosure, point["id"], populate_existing=True)
                if stored is None or stored.payload_state != "cleared":
                    raise StaleCandidate("input_identity_changed")
            else:
                stored = self._row(WorkingWindowPoint, point["id"])
        if detector.state != "ready" or detector.execution_state != "running":
            raise StaleCandidate("detector_not_ready")
        if stored.schedule_id != context["schedule"]["id"] or stored.window_index != point["window_index"]:
            raise StaleCandidate("input_identity_changed")
        if not cleared and (
                stored.features != point["features"] or stored.completeness != point["completeness"]
                or stored.evidence_refs != point["evidence_refs"]):
            raise StaleCandidate("input_identity_changed")
        if outcome["kind"] == "evaluated" and checkpoint is not None and detector.config.get("adaptation_mode") != "fixed":
            detector.checkpoint = checkpoint
        detector.consumed_index = point["window_index"]
        provenance = [snapshot(row) for row in self.session.scalars(select(DetectorRecovery).where(
            DetectorRecovery.detector_id == detector.id,
            DetectorRecovery.first_index <= point["window_index"],
            DetectorRecovery.last_index >= point["window_index"]))] if recovered else []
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
        self._record_transition(detector, context, outcome, point["id"], checkpoint, head=head)
        self.session.flush()

    @single_flush
    def save_entity_transition(self, context, window, point, checkpoint, state, outcome, finding, *,
                               complete_window=False):
        detector = self._checked(context)
        if detector.kind != "entity" or detector.state != "ready" or detector.execution_state != "running":
            raise StaleCandidate("detector_not_ready")
        if (not isinstance(window, dict) or type(window.get("window_index")) is not int
                or not isinstance(complete_window, bool)):
            raise DetectionError("entity_window_invalid")
        index = window["window_index"]
        if detector.consumed_index is None:
            expected_index = detector.evaluation_start_index
        elif detector.consumed_entity_key is None:
            expected_index = detector.consumed_index + 1
        else:
            expected_index = detector.consumed_index
        if index != expected_index:
            raise StaleCandidate("stale_entity_cursor")
        closure = self.session.get(AggregateClosure, window["id"], populate_existing=True)
        if (closure is None or closure.schedule_id != context["schedule"]["id"]
                or closure.aggregate_id != detector.aggregate_id or closure.window_index != index
                or closure.point_kind != "entity_window"
                or closure.payload_state != window["payload_state"]
                or closure.calculation_status != window["calculation_status"]):
            raise StaleCandidate("input_identity_changed")
        last_key = detector.consumed_entity_key if detector.consumed_index == index else None
        next_query = select(EntityAggregatePoint.entity_key).where(
            EntityAggregatePoint.closure_id == closure.origin_point_id)
        if last_key is not None:
            next_query = next_query.where(EntityAggregatePoint.entity_key > last_key)
        next_key = self.session.scalar(next_query.order_by(EntityAggregatePoint.entity_key).limit(1))
        if point is None:
            if not complete_window or state is not None or outcome is not None or finding is not None:
                raise DetectionError("entity_transition_invalid")
            if closure.payload_state != "present":
                raise StaleCandidate("input_identity_changed")
            if next_key is not None:
                raise StaleCandidate("entity_window_not_exhausted")
            detector.consumed_index = index
            detector.consumed_entity_key = None
            detector.last_consumed_projection = {
                "window": {"id": str(closure.origin_point_id), "window_index": index,
                           "start_utc": closure.start_utc.isoformat(),
                           "end_utc": closure.end_utc.isoformat()},
                "outcome": {"kind": "skipped", "reason": window.get("skip_reason") or
                            ("execution_budget_exceeded" if closure.calculation_status == "uncomputed"
                             else "entity_absent")}}
            self._record_transition(detector, context, {**detector.last_consumed_projection["outcome"],
                "data": {"start": closure.start_utc.isoformat(), "end": closure.end_utc.isoformat()}})
            self.session.flush()
            return
        if (not isinstance(point, dict) or point.get("entity_key") != next_key
                or outcome is None or outcome.get("kind") not in {"evaluated", "skipped"}):
            raise StaleCandidate("entity_point_order_changed")
        stored = self.session.get(EntityAggregatePoint, point["id"], populate_existing=True)
        if (stored is None or stored.closure_id != closure.origin_point_id
                or stored.aggregate_id != detector.aggregate_id or stored.window_index != index
                or stored.entity_key != point["entity_key"] or stored.features is None
                or stored.features != point.get("features") or closure.payload_state != "present"
                or closure.calculation_status != "computed"):
            raise StaleCandidate("input_identity_changed")
        if complete_window:
            following = self.session.scalar(select(EntityAggregatePoint.entity_key).where(
                EntityAggregatePoint.closure_id == closure.origin_point_id,
                EntityAggregatePoint.entity_key > stored.entity_key)
                .order_by(EntityAggregatePoint.entity_key).limit(1))
            if following is not None:
                raise StaleCandidate("entity_window_not_exhausted")
        if state is not None and not isinstance(state, dict):
            raise DetectionError("entity_state_invalid")
        if outcome["kind"] == "evaluated" and checkpoint is not None and detector.config.get("adaptation_mode") != "fixed":
            detector.checkpoint = checkpoint
        detector.consumed_index = index
        detector.consumed_entity_key = None if complete_window else stored.entity_key
        provenance = [snapshot(row) for row in self.session.scalars(select(DetectorRecovery).where(
            DetectorRecovery.detector_id == detector.id,
            DetectorRecovery.first_index <= index,
            DetectorRecovery.last_index >= index))]
        provenance = [{**r, "id": str(r["id"]), "detector_id": str(r["detector_id"]),
                       "started_at": r["started_at"].isoformat()} for r in provenance]
        outcome = {**outcome, "data": {**outcome["data"], "recovery": provenance,
                    "late": bool(provenance)}}
        def json_value(value):
            if isinstance(value, (datetime, UUID)):
                return value.isoformat() if isinstance(value, datetime) else str(value)
            if isinstance(value, dict):
                return {key: json_value(item) for key, item in value.items()}
            if isinstance(value, (list, tuple)):
                return [json_value(item) for item in value]
            return value
        # A window's evidence can be large and shared by thousands of values.
        # Keep only the identity and outcome in detector and personal cursors;
        # the finding carries its own durable full evidence snapshot.
        projection = json_value({"window": {key: window.get(key) for key in (
            "id", "window_index", "start_utc", "end_utc", "completeness",
            "completeness_reason", "time_basis", "origin")},
            "point": {key: point.get(key) for key in (
                "id", "closure_id", "entity_key", "window_index")},
            "outcome": {**outcome, "window_index": index}})
        saved_state = state if state is not None else {
            "version": 1, "entity_key": stored.entity_key, "recent": [],
            "initial": None, "last_sequence_index": None, "total_usable": 0}
        if canonical_size(saved_state) + canonical_size(projection) > 64 * 1024**2:
            raise DetectionError("resource_budget:entity_state_bytes")
        statement = pg_insert(DetectorEntityState).values(detector_id=detector.id,
            entity_key=stored.entity_key, state=saved_state,
            last_outcome=projection, updated_at=detector.updated_at)
        updates = {"last_outcome": statement.excluded.last_outcome,
                   "updated_at": statement.excluded.updated_at}
        if state is not None:
            updates["state"] = statement.excluded.state
        self.session.execute(statement.on_conflict_do_update(
            index_elements=[DetectorEntityState.detector_id, DetectorEntityState.entity_key],
            set_=updates))
        detector.last_consumed_projection = projection
        if outcome["kind"] == "evaluated":
            detector.evaluated_index = index
            detector.last_evaluated_projection = projection
        self.session.add(DetectorOutcome(id=uuid4(), detector_id=detector.id,
            working_point_id=closure.origin_point_id, entity_point_id=stored.id,
            window_index=index, revision=detector.revision, **outcome))
        if finding is not None:
            data = {**finding, "recovery": provenance, "late": bool(provenance),
                "evaluation_started_at": outcome["data"]["actual_started_at"],
                "evaluation_completed_at": outcome["data"]["actual_completed_at"]}
            self.session.add(Finding(id=uuid4(), detector_id=detector.id,
                working_point_id=closure.origin_point_id, entity_point_id=stored.id,
                created_at=detector.updated_at, late=bool(provenance), data=data))
        self._record_transition(detector, context, outcome, stored.id, checkpoint)
        self.session.flush()

    @single_flush
    def save_range_skip(self, context, first_index, last_index, start, end, reason):
        detector = self._checked(context)
        detector.consumed_index = last_index
        detector.consumed_entity_key = None
        data = {"first_index": first_index, "start": start.isoformat(), "end": end.isoformat(), "late": False}
        outcome = {"kind": "skipped", "reason": reason, "data": data}
        detector.last_consumed_projection = {"point": None, "outcome": {**outcome, "window_index": last_index}}
        self.session.add(DetectorOutcome(id=uuid4(), detector_id=detector.id, working_point_id=None,
            window_index=last_index, revision=detector.revision, **outcome))
        self._record_transition(detector, context, outcome)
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
