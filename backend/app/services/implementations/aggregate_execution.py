"""Bounded fair aggregate turns with generation-fenced candidate commits."""

from copy import deepcopy
from datetime import datetime, timedelta
from time import monotonic
from uuid import UUID, uuid5

from pydantic import ValidationError
from sqlalchemy.exc import DBAPIError

from ...adapters.aggregate_membership import membership_buffers
from ...adapters.aggregate_metrics import process_metrics
from ...aggregation.event_time import (
    EventTimeBudgetError,
    EventTimeRangeError,
    OperationBudget,
    bounds,
    close_deadline,
)
from ...aggregation.rules import AggregateRule, RuleError, compile_rule
from ...aggregation.time_policy import (
    FINALIZATION_SECONDS,
    RecoveryTimeError,
    execution_diagnostics,
    execution_policy,
    recovery_remaining,
)
from ...aggregation.worker_admission import FOREGROUND_BURST
from ...core.errors import DomainError
from ...db_deadline import DatabaseDeadlineExceeded, database_deadline
from ...models import AggregateClosure, EntityAggregatePoint, WorkingWindowPoint
from . import aggregate_runs as runs
from .aggregate_attempts import (
    AggregateAttemptService,
    CommitResolutionError,
    attempt_context,
    nontransient_database_error,
)
from .aggregate_snapshot import AggregateSnapshotService
from .delivery_history import refresh_history


def execution_allowed(aggregate, schedule):
    if aggregate.execution_mode == "retired":
        raise DomainError("aggregate_time_semantics_retired", "Прежний расчёт остановлен; создайте копию", 409)
    if schedule.active_cleanup_id:
        raise DomainError("cleanup_in_progress", "Очистка ещё не завершена", 409)
    return aggregate.state == "active" and schedule.started and not schedule.paused


class AggregateExecutionService:
    def __init__(self, repository, uow, catalog, limits, writer=None):
        self.writer = writer
        self.repository, self.uow, self.catalog, self.limits = repository, uow, catalog, limits
        self.current_operation_budget = None
        self.current_execution_generation = None
        self.current_window = None
        self._finalization_budget = None
        self.database_deadline_enabled = True

    def _budget(self, budget):
        self.current_operation_budget = budget
        return budget

    def _finalization_budget_once(self):
        if self._finalization_budget is None:
            self._finalization_budget = OperationBudget(FINALIZATION_SECONDS)
        return self._finalization_budget

    def _finalization(self):
        return self._budget(self._finalization_budget_once())

    def _remaining(self, attempt, reference):
        try:
            return recovery_remaining(attempt.started_at, attempt.deadline_at,
                attempt.hard_budget_seconds, reference)
        except RecoveryTimeError as error:
            raise DomainError("aggregate_recovery_required", "Не удалось восстановить время попытки", 503) from error

    def _locked(self, aggregate_id, budget):
        self.repository.read_budget(budget.milliseconds())
        aggregate = self.repository.get(aggregate_id)
        if aggregate is None:
            raise DomainError("aggregate_not_found", "Агрегат не найден", 404)
        self.repository.read_budget(budget.milliseconds())
        schedule = self.repository.schedule(aggregate.schedule_id, True)
        if self.current_execution_generation is None:
            self.current_execution_generation = schedule.execution_generation
        self.repository.read_budget(budget.milliseconds())
        self.repository.refresh(aggregate)
        return aggregate, schedule

    def _work_available(self, aggregate, schedule, budget, *, history=False):
        if aggregate.state != "active" or schedule.paused or aggregate.execution_mode != "current":
            return False
        self.repository.read_budget(budget.milliseconds())
        _, end = bounds(schedule.anchor_utc, schedule.duration_seconds, schedule.next_index)
        if self.repository.now() >= close_deadline(end, schedule.duration_seconds):
            return True
        return history and self.repository.history_candidate(aggregate.id, budget) is not None

    def _reserve_turn(self, aggregate, schedule, budget):
        if not execution_allowed(aggregate, schedule):
            turn = schedule.turn % FOREGROUND_BURST
            schedule.turn = (turn + 1) % FOREGROUND_BURST
            return "scan" if turn == 0 else "idle"
        block = FOREGROUND_BURST + 1
        phase = schedule.turn % (2 * block)
        history = phase >= block
        # Reserve attempts, not successful closures. The existing commit before
        # candidate work makes background debt survive failures and restarts.
        if phase % block < FOREGROUND_BURST and self._work_available(aggregate, schedule, budget):
            schedule.turn = phase + 1
            return "online"
        if history and phase % block < FOREGROUND_BURST:
            schedule.turn = phase + 1
        else:
            schedule.turn = 0 if history else block
        return "history" if history else "scan"

    def advance(self, aggregate_id, *, execution_started=None):
        self._finalization_budget = None
        self.database_deadline_enabled = True
        with database_deadline(lambda: self.current_operation_budget if self.database_deadline_enabled else None,
                on_deadline=self._finalization_budget_once):
            try:
                return self._advance(aggregate_id, execution_started=execution_started)
            except Exception:
                if self.database_deadline_enabled:
                    self._finalization()
                self.uow.rollback()
                raise

    def _advance(self, aggregate_id, *, execution_started=None):
        started = monotonic() if execution_started is None else execution_started
        budget = self._budget(OperationBudget(30, started=started))
        # Duration is immutable and can be read without waiting for the mutex.
        # Tighten the original job deadline before any reservation lock wait.
        self.repository.read_budget(budget.milliseconds())
        metadata = self.repository.get(aggregate_id)
        if metadata is None:
            raise DomainError("aggregate_not_found", "Агрегат не найден", 404)
        self.repository.read_budget(budget.milliseconds())
        plan = self.repository.schedule(metadata.schedule_id)
        if not plan.started and not plan.active_cleanup_id and metadata.state == "active":
            self.uow.rollback()
            return {"state": "not_started"}
        if metadata.state == "active" and metadata.execution_mode == "current" and not plan.active_cleanup_id:
            budget = self._budget(OperationBudget(execution_policy(plan.duration_seconds)["hard_budget_seconds"], started=started))
        attempts = AggregateAttemptService(self.repository, self.uow, self._locked)
        if metadata.last_error in runs.STORAGE_ERRORS and not plan.active_cleanup_id and not plan.paused:
            raise runs.blocked(metadata.last_error)
        preceding = self.repository.window_attempt(plan.id, budget)
        if preceding is not None and self.repository.run(preceding.attempt_id) is None:
            self.current_window = (preceding.schedule_id, preceding.window_index)
            self.repository.read_budget(budget.milliseconds())
            reference = self.repository.execution_now()
            remaining = self._remaining(preceding, reference)
            if remaining <= 0 or preceding.state == "finalizing":
                preceding = attempt_context(preceding)
                finalization = self._finalization()
                self.uow.rollback()
                return attempts.resolve(preceding, expired=True, budget=finalization)
            budget.deadline = min(budget.deadline, monotonic() + remaining)
        aggregate, schedule = self._locked(aggregate_id, budget)
        if schedule.active_cleanup_id:
            operation_id = schedule.active_cleanup_id
            self.database_deadline_enabled = False
            self.uow.rollback()
            from .aggregate_cleanup import AggregateCleanupService
            cleanup = AggregateCleanupService(self.repository, self.uow)
            try:
                return cleanup.advance(aggregate_id, operation_id)
            finally:
                self.current_operation_budget = cleanup.current_operation_budget
        # A concurrent cleanup may have released its fence since the first read.
        if not schedule.started and aggregate.state == "active":
            self.uow.rollback()
            return {"state": "not_started"}
        if aggregate.execution_mode == "retired":
            self.uow.rollback()
            return {"state": "retired"}
        if aggregate.last_error in runs.STORAGE_ERRORS and not schedule.paused:
            raise runs.blocked(aggregate.last_error)
        active = self.repository.window_attempt(schedule.id, budget)
        if active is not None:
            workspace = self.repository.run(active.attempt_id, lock=True)
            if workspace and schedule.paused:
                self.uow.rollback()
                return {"state": "paused"}
            if not attempts.matches(aggregate, schedule, active, budget):
                self.repository.revoke_window_attempt(schedule.id, budget)
                self.uow.commit()
                return {"state": "candidate_cancelled"}
            self.repository.read_budget(budget.milliseconds())
            reference = self.repository.execution_now()
            if workspace:
                return self._resume(attempt_context(active), workspace, reference, started)
            remaining = self._remaining(active, reference)
            active_row, active = active, attempt_context(active)
            # Map the persisted UTC deadline to this process's monotonic clock;
            # never compare a previous process's monotonic origin or renew T.
            budget = self._budget(OperationBudget(active.hard_budget_seconds,
                started=monotonic() - (active.hard_budget_seconds - remaining)))
            block = FOREGROUND_BURST + 1
            if remaining > 0 and schedule.turn % (2 * block) == FOREGROUND_BURST:
                # A retry is the same reservation, not a new quota turn. Keep
                # the already-owed diagnostic scan and the attempt's deadline.
                turn = self._reserve_turn(aggregate, schedule, budget)
                assert turn == "scan"
                source, identity = aggregate.source_identity, schedule.id
                generation, after = schedule.execution_generation, schedule.scan_after
                self.uow.commit()
                return self._scan(aggregate_id, source, identity, generation, after)
            if remaining <= 0 or active.state == "finalizing":
                finalization = self._finalization()
                self.uow.rollback()
                return attempts.resolve(active, expired=True, budget=finalization)
            if active.state != "retryable":
                self.uow.rollback()
                return {"state": "attempt_running"}
            active_row.state, active.state = "running", "running"
            self.repository.read_budget(budget.milliseconds())
            budget.check()
            self.uow.commit()
            return self._calculate(active, budget, started)
        turn = self._reserve_turn(aggregate, schedule, budget)
        generation = schedule.execution_generation
        identity = schedule.id
        source = aggregate.source_identity
        after = schedule.scan_after
        if turn == "scan":
            self.uow.commit()
            return self._scan(aggregate_id, source, identity, generation, after)
        if turn == "idle":
            self.uow.commit()
            return {"state": "paused" if schedule.paused else aggregate.state}
        origin, cohort, span_key = "online", None, None
        index = schedule.next_index
        if turn == "history":
            span = self.repository.history_candidate(aggregate_id, budget)
            if span is None:
                available = self._work_available(aggregate, schedule, budget)
                # The first full page left an unfinished initial pass. Keep
                # the durable turn sequence and online priority, but don't
                # signal worker idleness until that pass reaches the end.
                available = available or (not schedule.scan_cycle and schedule.scan_after is not None)
                self.uow.commit()
                return {"state": "history_waiting", "work_available": available}
            index, span_key = span.next_index, span.cohort_key
            cohort = {"load_start": span.load_start, "load_end": span.load_end, "coordinates": span.coordinates}
            origin = "initial_history"
        budget = self._budget(OperationBudget(execution_policy(schedule.duration_seconds)["hard_budget_seconds"], started=started))
        budget.check()
        self.repository.read_budget(budget.milliseconds())
        closed = self.repository.closure_at(identity, index)
        if closed:
            if origin == "initial_history":
                self.repository.read_budget(budget.milliseconds())
                self.repository.advance_history(aggregate_id, span_key, index)
            else:
                schedule.next_index += 1
            self.uow.commit()
            return {"state": "already_closed", "point_id": closed.origin_point_id}
        start, end = bounds(schedule.anchor_utc, schedule.duration_seconds, index)
        deadline = close_deadline(end, schedule.duration_seconds) if origin == "online" else end
        if self.repository.now() < deadline:
            available = self._work_available(aggregate, schedule, budget, history=True)
            self.uow.commit()
            return {"state": "waiting_close_deadline", "close_not_before_at": deadline, "work_available": available}
        rule, duration = deepcopy(aggregate.rule), schedule.duration_seconds
        entity_field = aggregate.entity_field
        attempt = attempts.reserve(aggregate, schedule, index, origin, span_key, start, end, budget)
        self.current_window = (attempt.schedule_id, attempt.window_index)
        self.repository.read_budget(budget.milliseconds())
        self.uow.commit()
        return self._calculate(attempt, budget, started, rule=rule, source=source,
            duration=duration, cohort=cohort, entity_field=entity_field)

    def _calculate(self, attempt, budget, started, *, rule=None, source=None, duration=None,
                   cohort=None, entity_field=None):
        attempts = AggregateAttemptService(self.repository, self.uow, self._locked)
        try:
            if rule is None:
                self.repository.read_budget(budget.milliseconds())
                aggregate = self.repository.get(attempt.aggregate_id)
                self.repository.read_budget(budget.milliseconds())
                schedule = self.repository.schedule(attempt.schedule_id)
                rule, source, duration = deepcopy(aggregate.rule), aggregate.source_identity, schedule.duration_seconds
                entity_field = aggregate.entity_field
                if attempt.origin == "initial_history":
                    cohort = self.repository.history_context(attempt.aggregate_id, attempt.cohort_key, budget)
                self.uow.rollback()
            if self.writer:
                refresh_history(self.repository, self.uow, source, budget)
            with membership_buffers() as buffers:
                snapshots = AggregateSnapshotService(self.repository, self.uow, self.catalog,
                                                     self.limits, buffers=buffers, page_limit=runs.FIRST_PAGE if self.writer else None)
                try:
                    candidate = snapshots.build(source, rule, attempt.start_utc, attempt.end_utc,
                        duration, attempt.origin, cohort, budget, **({"entity_field": entity_field} if entity_field else {}))
                except EventTimeBudgetError as error:
                    if not self.writer or error.factor != "total_memory":
                        raise
                    candidate = None
                if candidate is None:
                    aggregate, schedule = self._locked(attempt.aggregate_id, budget)
                    active = self.repository.window_attempt(schedule.id, budget)
                    if (not active or active.attempt_id != attempt.attempt_id
                            or not attempts.matches(aggregate, schedule, attempt, budget)):
                        self.uow.rollback()
                        return {"state": "candidate_cancelled"}
                    now = self.repository.execution_now()
                    workspace = runs.new_run(attempt.attempt_id, None, {}, now)
                    workspace.elapsed = attempt.hard_budget_seconds - budget.remaining()
                    self.repository.add_run(workspace)
                    self.uow.commit()
                    return {"state": "preparing", "work_available": True}
                return self._publish(attempt, candidate, budget, started)
        except CommitResolutionError as error:
            raise error.original
        except (EventTimeBudgetError, DBAPIError, DatabaseDeadlineExceeded) as error:
            finalization = self._finalization()
            self.uow.rollback()
            if failure := runs.storage_failure(error):
                attempts.reject(attempt, finalization, storage_error=failure)
                raise runs.blocked(failure) from error
            timed_out = (isinstance(error, DatabaseDeadlineExceeded)
                or isinstance(getattr(error, "orig", None), DatabaseDeadlineExceeded)
                or (getattr(error.orig, "sqlstate", None) in {"57014", "55P03"}
                    if isinstance(error, DBAPIError) else getattr(error, "factor", None) == "operation_seconds"))
            if budget.remaining() <= 0 and timed_out:
                return attempts.resolve(attempt, expired=True, budget=finalization)
            if isinstance(error, EventTimeBudgetError) and error.factor != "operation_seconds" or isinstance(error, DBAPIError) and nontransient_database_error(error):
                attempts.reject(attempt, finalization)
            else:
                attempts.retryable(attempt, finalization)
                if isinstance(error, EventTimeBudgetError):
                    raise DomainError("aggregate_retry_required", "Ранний отказ бюджета требует повторного чтения", 503) from error
            raise
        except (RuleError, ValidationError, EventTimeRangeError):
            finalization = self._finalization()
            self.uow.rollback()
            attempts.reject(attempt, finalization)
            raise
        except DomainError as error:
            finalization = self._finalization()
            self.uow.rollback()
            if failure := runs.storage_failure(error):
                attempts.reject(attempt, finalization, storage_error=failure)
            elif error.code == "source_unavailable":
                attempts.reject(attempt, finalization)
            elif error.code not in {"cleanup_in_progress", "aggregate_inactive", "aggregate_deleted", "aggregate_time_semantics_retired"}:
                attempts.retryable(attempt, finalization)
            raise
        except Exception:
            finalization = self._finalization()
            self.uow.rollback()
            attempts.retryable(attempt, finalization)
            raise

    def _resume(self, attempt, workspace, now, started):
        attempts = AggregateAttemptService(self.repository, self.uow, self._locked)
        self.current_window = (attempt.schedule_id, attempt.window_index)
        if workspace.error in runs.STORAGE_ERRORS:
            raise runs.blocked(workspace.error)
        if not runs.available(workspace, now):
            self.uow.rollback()
            return {"state": "attempt_running"}
        used = runs.elapsed(workspace, now)
        if used >= attempt.hard_budget_seconds or attempt.state == "finalizing":
            self.uow.rollback()
            return attempts.resolve(attempt, expired=True, budget=self._finalization())
        budget = self._budget(OperationBudget(attempt.hard_budget_seconds, started=started - used))
        ticket = runs.claim(workspace, now)
        attempt.owner = ticket.owner
        self.uow.commit()
        try:
            aggregate = self.repository.get(attempt.aggregate_id)
            source, field = aggregate.source_identity, aggregate.entity_field
            rule = deepcopy(aggregate.rule)
            duration = int((attempt.end_utc - attempt.start_utc).total_seconds())
            cohort = (self.repository.history_context(attempt.aggregate_id, attempt.cohort_key, budget)
                      if not ticket.proof and attempt.origin == "initial_history" else None)
            self.uow.rollback()
            if ticket.state == "complete":
                if not ticket.proof or not ticket.result or ticket.position != ticket.prepared:
                    raise ValueError("aggregate_incomplete")
                candidate = {**ticket.proof, "values": runs.decode(ticket.result["values"]),
                    "reference": datetime.fromisoformat(ticket.proof["reference"]), "manifest": (),
                    "ticket": ticket, "compiled": compile_rule(AggregateRule.model_validate(rule),
                                                                self.catalog, self.limits)}
                return self._publish(attempt, candidate, budget, started)
            service = runs.AggregateRunService(self.repository, self.uow, self.writer, self.catalog, self.limits)
            with runs.watch_owner(self.writer, ticket, budget):
                service.turn(ticket, source, rule, attempt.start_utc, attempt.end_utc,
                             duration, attempt.origin, cohort, field, budget)
            return {"state": "progress", "work_available": True}
        except CommitResolutionError as error:
            raise error.original
        except Exception as error:
            final = self._finalization()
            self.uow.rollback()
            self.repository.read_budget(final.milliseconds())
            run = self.repository.run(ticket.id, lock=True)
            if run is None or run.owner != ticket.owner:
                self.uow.rollback()
                if isinstance(error, DomainError) and error.code == "aggregate_turn_revoked":
                    return {"state": "candidate_cancelled"}
                # The last page may already be durable. Never replay it here.
                raise
            if (isinstance(error, (RuleError, ValidationError, EventTimeRangeError))
                    or isinstance(error, DomainError) and error.code == "source_unavailable"
                    or nontransient_database_error(error)):
                self.uow.rollback()
                attempts.reject(attempt, final)
                raise
            runs.release(run, self.repository.execution_now())
            run.elapsed = max(run.elapsed, budget.seconds - budget.remaining())
            run.error = getattr(error, "code", "aggregate_retry_required")
            if failure := runs.storage_failure(error):
                run.error = failure
                self.uow.commit()
                raise runs.blocked(failure) from error
            self.uow.commit()
            if budget.remaining() <= 0 and (isinstance(error, (DatabaseDeadlineExceeded, EventTimeBudgetError))
                    or isinstance(getattr(error, "orig", None), DatabaseDeadlineExceeded)
                    or getattr(getattr(error, "orig", None), "sqlstate", None) in {"57014", "55P03"}):
                return attempts.resolve(attempt, expired=True, budget=final)
            raise

    def _publish(self, attempt, candidate, budget, started):
        attempts = AggregateAttemptService(self.repository, self.uow, self._locked)
        save_started = monotonic()
        aggregate, schedule = self._locked(attempt.aggregate_id, budget)
        self.repository.read_budget(budget.milliseconds())
        saved = self.repository.closure_at(attempt.schedule_id, attempt.window_index)
        if saved:
            point_id = saved.origin_point_id
            self.uow.rollback()
            return {"state": "already_closed", "point_id": point_id}
        if schedule.active_cleanup_id:
            raise DomainError("cleanup_in_progress", "Очистка ещё не завершена", 409)
        active = self.repository.window_attempt(attempt.schedule_id, budget)
        if (active is None or active.attempt_id != attempt.attempt_id or active.state != "running"
                or not attempts.matches(aggregate, schedule, attempt, budget)):
            self.uow.rollback()
            return {"state": "candidate_cancelled"}
        ticket = candidate.get("ticket")
        if ticket:
            workspace = runs.checked(self.repository, ticket, expected=ticket.position)
            if workspace.state != "complete" or workspace.actor is not None or not workspace.result:
                raise ValueError("aggregate_incomplete")
            self.repository.limits(self.limits, False, budget)
        point_id = uuid5(attempt.schedule_id, "event-time-window:" + str(attempt.window_index))
        self.repository.read_budget(budget.milliseconds())
        now = self.repository.now()
        close_at = close_deadline(attempt.end_utc, schedule.duration_seconds) if attempt.origin == "online" else attempt.end_utc
        if now < close_at:
            self.uow.rollback()
            return {"state": "candidate_cancelled"}
        values = {k: v for k, v in candidate["values"].items() if k != "observed_rows"}
        if aggregate.kind == "entity":
            values["features"] = None  # The canonical window is not a fictitious entity point.
        point = WorkingWindowPoint(id=point_id, schedule_id=attempt.schedule_id, window_index=attempt.window_index,
            start_utc=attempt.start_utc, end_utc=attempt.end_utc, scheduled_at=attempt.end_utc, actual_started_at=candidate["reference"],
            actual_completed_at=now, **values, completeness=candidate["completeness"],
            completeness_reason=candidate["completeness_reason"],
            evidence_refs=candidate["metadata"], time_basis="event_time", calculation_status="computed")
        elapsed = max(0, attempt.hard_budget_seconds - budget.remaining())
        diagnostic = execution_diagnostics(attempt, attempt.started_at + timedelta(seconds=elapsed),
            elapsed, "computed", "before_commit", candidate["timings"])
        diagnostic.update(process_metrics(candidate["metadata"]["membership_count"]))
        if ticket:
            runs.measure(workspace)
            diagnostic.update(workspace.metrics)
            measured = self.repository.execution_now()
            diagnostic["measured_at"] = measured.isoformat()
            diagnostic["execution_deadline_at"] = (measured + timedelta(seconds=budget.remaining())).isoformat()
        closure = AggregateClosure(origin_point_id=point_id, aggregate_id=attempt.aggregate_id,
            schedule_id=attempt.schedule_id, source_identity=aggregate.source_identity,
            window_index=attempt.window_index, start_utc=attempt.start_utc, end_utc=attempt.end_utc,
            time_basis="event_time", origin=attempt.origin, snapshot_reference_at=candidate["reference"], closed_at=now,
            close_not_before_at=close_at,
            payload_state="present", point_kind="entity_window" if aggregate.kind == "entity" else "working",
            calculation_status="computed", execution=diagnostic)
        self.repository.add_event_point(point, closure, candidate["manifest"], candidate["metadata"], budget)
        if ticket:
            if aggregate.kind == "entity":
                groups = self.repository.groups(ticket.id, UUID(ticket.result["version"]))
                count, batch = 0, []
                for item in groups:
                    count += 1
                    decoded = runs.decode(item)
                    batch.append(EntityAggregatePoint(id=uuid5(point_id, item["entity_key"]),
                        closure_id=point_id, aggregate_id=aggregate.id, window_index=attempt.window_index,
                        **{k: decoded[k] for k in ("entity_key", "value_type", "value_json", "event_count",
                            "event_time_min", "event_time_max", "features")}))
                    if len(batch) == 128:
                        self.repository.add_entity_points(batch, point_id, (), budget)
                        batch = []
                if batch:
                    self.repository.add_entity_points(batch, point_id, (), budget)
                if count != ticket.result["entity_total"]:
                    raise ValueError("entity_membership_mismatch")
            self.repository.read_budget(budget.milliseconds())
            self.repository.publish_members(point_id, ticket, candidate["compiled"], aggregate.entity_field)
            workspace.state = "discard"
        elif aggregate.kind == "entity":
            points = [EntityAggregatePoint(id=uuid5(point_id, item["entity_key"]),
                closure_id=point_id, aggregate_id=aggregate.id, window_index=attempt.window_index,
                entity_key=item["entity_key"], value_type=item["value_type"],
                value_json=item["value_json"], event_count=item["event_count"],
                event_time_min=item["event_time_min"], event_time_max=item["event_time_max"],
                features=item["features"]) for item in candidate["entities"]]
            self.repository.add_entity_points(points, point_id,
                candidate["entity_membership"], budget)
        attempts.clear(schedule, attempt, budget)
        aggregate.last_error, aggregate.last_error_at = None, (measured if ticket else attempt.started_at + timedelta(seconds=elapsed))
        schedule.last_execution = diagnostic
        self.repository.read_budget(budget.milliseconds())
        budget.check()
        commit_started = monotonic()
        try:
            self.uow.commit()
        except Exception as error:
            finalization = self._finalization()
            self.uow.rollback()
            try:
                resolved = attempts.resolve(attempt, expired=budget.remaining() <= 0,
                    reject_absent=nontransient_database_error(error), rollback_proven=True, budget=finalization,
                    storage_error=runs.storage_failure(error))
            except (DBAPIError, EventTimeBudgetError, DomainError, DatabaseDeadlineExceeded) as resolution_error:
                raise CommitResolutionError(resolution_error) from error
            if resolved is not None:
                return resolved
            raise CommitResolutionError(error) from error
        committed = monotonic()
        # A commit started within T remains a success after a late ACK.
        return {"state": "closed", "point_id": point_id, "origin": attempt.origin,
            "calculation_status": "computed", "execution": diagnostic,
            "timings": {**candidate["timings"], "save": commit_started - save_started,
                "commit": committed - commit_started, "total": committed - (budget.started if ticket else started)}}

    def _scan(self, aggregate_id, source_id, schedule_id, generation, after):
        self.database_deadline_enabled = False
        budget = self._budget(OperationBudget(1))
        with self.uow.read_snapshot():
            self.repository.read_budget(budget.milliseconds())
            reference = self.repository.now()
            page = self.repository.coverage_page(aggregate_id, source_id, schedule_id,
                                                 generation, after, reference, budget)
        aggregate, schedule = self._locked(aggregate_id, budget)
        if (schedule.id != schedule_id or schedule.execution_generation != generation
                or schedule.active_cleanup_id or schedule.scan_after != after or schedule.scan_cycle != page.cycle):
            self.uow.rollback()
            return {"state": "scan_cancelled"}
        self.repository.publish_coverage(aggregate, schedule, page, reference, budget)
        available = self._work_available(aggregate, schedule, budget, history=True)
        self.repository.read_budget(budget.milliseconds())
        self.uow.commit()
        return {"state": "scanned", "records": len(page.rows), "work_available": available}
