"""Aggregate application scenarios, shared by HTTP and the permanent worker."""

import hashlib
import json
import logging
from datetime import UTC, datetime, timedelta
from functools import wraps
from time import monotonic
from types import SimpleNamespace
from uuid import uuid4

from sqlalchemy.exc import DBAPIError

from ...adapters.aggregate_metrics import process_metrics
from ...aggregation.budget import estimate
from ...aggregation.event_time import (
    EventTimeBudgetError,
    EventTimeRangeError,
    OperationBudget,
    bounds,
    close_deadline,
    index_at,
    online_start,
)
from ...aggregation.field_catalog import FieldCatalogLimits
from ...aggregation.rules import (
    OPERATORS,
    Limits,
    RuleError,
    compatible,
    compile_rule,
    field_support_reason,
    operator_catalog,
)
from ...aggregation.time_policy import FINALIZATION_SECONDS, execution_diagnostics, execution_policy
from ...core.errors import DomainError
from ...db_deadline import DatabaseDeadlineExceeded, database_deadline
from ...ecs import SUPPORTED_TYPES
from ...models import Aggregate, AggregateSchedule, EntityAggregatePoint, HistoricalAggregatePoint
from ...repositories.protocols import UnitOfWork
from ...repositories.protocols.aggregates import AggregateRepository, AggregateWriter
from ...schemas.aggregates import (
    AggregateCard,
    AggregatePreviewRequest,
    ComputedPointCard,
    CreateAggregateRequest,
    EntityPointCard,
    EntityPreviewResult,
    EntitySeriesWindow,
    PreviewResult,
    ScheduleInput,
    UncomputedPointCard,
    ValidateRequest,
    ValidationResult,
)
from . import aggregate_previews, aggregate_runs
from .aggregate_execution import AggregateExecutionService
from .aggregate_field_catalog import AggregateFieldCatalogService
from .aggregate_snapshot import AggregateSnapshotService
from .window_schedule import WindowSchedule

LOGGER = logging.getLogger(__name__)


def _creation_request_digest(body: CreateAggregateRequest) -> str:
    document = body.model_dump(mode="json")
    if body.preview_id is None:
        document.pop("preview_id")
    if body.kind == "general":
        document.pop("kind")
        document.pop("entity_field")
    if body.entity_key is None:
        document.pop("entity_key")
    if not body.auto_cleanup_enabled:
        document.pop("auto_cleanup_enabled")
    if body.time_basis is None:
        document["time_basis"] = "availability_at"
    # Preserve digests from before the extensions. Other legacy nullable fields
    # keep their original serialization.
    rule = document["aggregate_rule"]
    for feature in [*rule["features"], *rule.get("auxiliary", [])]:
        if feature.get("percentile") is None:
            feature.pop("percentile", None)
    return hashlib.sha256(json.dumps(document, ensure_ascii=False,
        sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def guarded(method):
    @wraps(method)
    def call(self, *args, **kwargs):
        try:
            return method(self, *args, **kwargs)
        except RuleError as error:
            self.uow.rollback()
            raise DomainError(error.code, "Правило агрегата не прошло проверку", 422,
                              {"path": error.path, "hint": error.hint}) from error
        except EventTimeRangeError as error:
            self.uow.rollback()
            raise DomainError("schedule_datetime_range", "Границы или срок закрытия выходят за допустимый диапазон дат", 422) from error
        except EventTimeBudgetError as error:
            self.uow.rollback()
            raise DomainError("resource_budget_exceeded", "Уменьшите окно или сложность правила", 422,
                {"factor": error.factor, "hint": "Уменьшите объём событий или сложность конфигурации"}) from error
        except DatabaseDeadlineExceeded as error:
            self.uow.rollback()
            raise DomainError("aggregate_retry_required", "Не удалось получить доступ к расчёту до срока", 503) from error
        except DBAPIError as error:
            self.uow.rollback()
            code = getattr(error.orig, "sqlstate", None)
            if code in {"53100", "53400"}:
                raise DomainError("aggregate_disk_unavailable", "Недостаточно места для временных данных расчёта", 503) from error
            safe = {"57014": "aggregate_timeout", "40001": "aggregate_retry_required",
                    "40P01": "aggregate_retry_required"}.get(code, "aggregate_database_error")
            raise DomainError(safe, "Расчёт не завершён; повторите запрос или уменьшите стоимость", 503) from error
        except Exception:
            self.uow.rollback()
            raise
    return call


def future_index(schedule, now):
    step = timedelta(seconds=schedule.duration_seconds)
    delta = now - schedule.anchor_utc
    if delta <= timedelta(0):
        return 0
    quotient, remainder = divmod(delta, step)
    return quotient + int(bool(remainder))


class AggregateService:
    def __init__(self, repository: AggregateRepository, windows, evidence, capture,
                 uow: UnitOfWork, catalog, limits: Limits = Limits(), *, detectors, writer: AggregateWriter | None = None,
                 field_catalog_limits: FieldCatalogLimits = FieldCatalogLimits()):
        self.repository, self.windows, self.evidence = repository, windows, evidence
        self.capture, self.uow, self.catalog, self.budget_limits = capture, uow, catalog, limits
        self.detectors = detectors
        self.writer = writer
        self.field_catalog_limits = field_catalog_limits
        self.current_operation_budget = None
        self.current_execution_generation = None
        self.current_window = None
        self.current_database_deadline = False

    def _source(self, source_id):
        source = self.repository.source(source_id)
        if source is None:
            raise DomainError("source_not_found", "Источник не найден", 404)
        if source.source_type != "kafka":
            raise DomainError("own_source_required", "Агрегат доступен только для собственного ECS-источника", 422)
        return source

    def _get(self, aggregate_id, lock=False, active=False):
        aggregate = self.repository.get(aggregate_id)
        if aggregate is None:
            raise DomainError("aggregate_not_found", "Агрегат не найден", 404)
        schedule = self.repository.schedule(aggregate.schedule_id, lock)
        if lock:
            self.repository.refresh(aggregate)
        if active and aggregate.state != "active":
            raise DomainError("aggregate_inactive", "Агрегат не принимает новые расчёты", 409)
        return aggregate, schedule

    def _window(self, schedule, start, latest):
        stored = WindowSchedule(schedule.anchor_utc, schedule.duration_seconds)
        start = start.astimezone(UTC)
        try:
            index = stored.index_at(start)
        except ValueError as error:
            raise DomainError("window_before_anchor", "Окно находится до UTC-якоря", 422) from error
        window = stored.window(index)
        if start != window.start:
            raise DomainError("window_not_aligned", "Начало окна должно совпадать с границей расписания", 422)
        if window.end > latest:
            raise DomainError("window_not_completed", "Доступно только завершённое окно", 422)
        return window

    def _cost(self, compiled, source_id, start, end, basis, duration, preview):
        self.repository.limits(self.budget_limits, preview)
        rows, total, width = self.repository.estimate_rows(source_id, start, end, basis)
        return estimate(compiled, rows, total, duration, self.budget_limits, preview, width, streaming=True)

    def _validate_entity_field(self, body, *, source_catalog=True):
        if body.kind != "entity":
            return
        definition = self.catalog.get(body.entity_field)
        if definition is None or definition.is_array or definition.type not in SUPPORTED_TYPES:
            raise DomainError("entity_field_unsupported", "Выберите одиночное ECS-поле пригодного типа", 422)
        if source_catalog:
            offset = 0
            while True:
                page = self.field_catalog(body.source_id, body.entity_field, 100, offset)
                if any(item["name"] == body.entity_field for item in page["items"]):
                    return
                offset += len(page["items"])
                if not page["items"] or offset >= page["total"]:
                    break
            raise DomainError("entity_field_unavailable", "Поле отсутствует в каталоге выбранного источника", 422)

    def _validate(self, body: ValidateRequest):
        self._source(body.source_id)
        compiled = compile_rule(body.aggregate_rule, self.catalog, self.budget_limits)
        self._validate_entity_field(body)
        now = self.repository.now()
        budget = self._cost(compiled, body.source_id,
                            now - timedelta(seconds=body.schedule.duration_seconds), now,
                            "event_time", body.schedule.duration_seconds, False)
        return ValidationResult(rule_hash=compiled.sha256, anchor_utc=body.schedule.anchor_utc,
            kind=body.kind, entity_field=body.entity_field,
            duration_seconds=body.schedule.duration_seconds,
            feature_keys=[f.key for f in compiled.rule.features], budget=budget)

    @guarded
    def validate(self, body: ValidateRequest):
        return self._validate(body)

    def _preview(self, body, entity_limit=50, entity_offset=0):
        self._preview_finalization_budget = None
        with database_deadline(lambda: self.current_operation_budget, on_deadline=self._preview_finalization_budget_once):
            try:
                return self._preview_calculate(body, entity_limit=entity_limit, entity_offset=entity_offset)
            except Exception:
                self._preview_finalization()
                self.uow.rollback()
                raise

    def _preview_finalization_budget_once(self):
        if self._preview_finalization_budget is None:
            self._preview_finalization_budget = OperationBudget(FINALIZATION_SECONDS)
        return self._preview_finalization_budget

    def _preview_finalization(self):
        self.current_operation_budget = self._preview_finalization_budget_once()
        return self.current_operation_budget

    def _preview_calculate(self, body, entity_limit, entity_offset):
        if body.time_basis != "event_time":
            raise DomainError("legacy_calculation_removed", "Укажите time_basis=event_time для нового расчёта", 422)
        started = monotonic()
        policy = execution_policy(body.schedule.duration_seconds)
        budget = OperationBudget(policy["hard_budget_seconds"], started=started)
        self.current_operation_budget = budget
        schedule = WindowSchedule(body.schedule.anchor_utc, body.schedule.duration_seconds)
        start = body.window_start_utc.astimezone(UTC)
        index = index_at(schedule.anchor_utc, schedule.duration_seconds, start)
        expected = schedule.anchor_utc + timedelta(seconds=index * schedule.duration_seconds)
        end = start + timedelta(seconds=schedule.duration_seconds)
        wall_started = datetime.now(UTC)
        context = SimpleNamespace(attempt_id=uuid4(), origin="preview", window_index=index,
            start_utc=start, end_utc=end, hard_budget_seconds=policy["hard_budget_seconds"],
            started_at=wall_started, deadline_at=wall_started + timedelta(seconds=policy["hard_budget_seconds"]))
        try:
            self.repository.read_budget(budget.milliseconds())
            self._source(body.source_id)
            self._validate_entity_field(body, source_catalog=False)
            if start != expected:
                raise DomainError("window_not_aligned", "Начало окна должно совпадать с границей расписания", 422)
            self.repository.read_budget(budget.milliseconds())
            reference = self.repository.now()
            if end > reference:
                raise DomainError("window_not_completed", "Доступно только завершённое окно", 422)
            candidate = AggregateSnapshotService(self.repository, self.uow, self.catalog, self.budget_limits,
                                                 collect_entity_members=False).build(
                body.source_id, body.aggregate_rule.model_dump(exclude_none=True), start, end,
                schedule.duration_seconds, "preview", None, budget, True,
                **({"entity_field": body.entity_field} if body.entity_field else {}))
            budget.check()
            elapsed = monotonic() - started
            diagnostic = execution_diagnostics(context, context.started_at + timedelta(seconds=elapsed),
                elapsed, "computed", "preview_complete", candidate["timings"])
            diagnostic.update(process_metrics(candidate["metadata"]["membership_count"]))
            payload = dict(rule_hash=candidate["rule_hash"], start_utc=start, end_utc=end,
            scheduled_at=end, **candidate["values"], completeness=candidate["completeness"],
            completeness_reason=candidate["completeness_reason"], time_basis="event_time",
            budget=candidate["budget"], snapshot_reference_at=candidate["reference"],
            close_not_before_at=close_deadline(end, schedule.duration_seconds),
            in_process=index >= 0, snapshot_metadata=candidate["metadata"], execution=diagnostic)
            if body.kind == "entity":
                entities = sorted(candidate["entities"], key=lambda item: item["entity_key"])
                selected = next((item for item in entities if item["entity_key"] == body.entity_key), None)
                payload["features"] = []
                result = EntityPreviewResult(**payload, kind="entity", entity_field=body.entity_field,
                    entity_total=len(entities), entity_limit=entity_limit, entity_offset=entity_offset,
                    entities=[{key: item[key] for key in ("entity_key", "value_type", "value_json", "event_count")}
                        for item in entities[entity_offset:entity_offset + entity_limit]],
                    excluded_values=candidate["entity_exclusions"],
                    selected_entity={key: selected[key] for key in ("entity_key", "value_type", "value_json",
                        "event_count", "event_time_min", "event_time_max", "features")}
                        if selected else None)
            else:
                result = PreviewResult(**payload)
            result.model_dump(mode="json")
            budget.check()
            return result
        except (EventTimeBudgetError, DBAPIError, DatabaseDeadlineExceeded) as error:
            self._preview_finalization()
            self.uow.rollback()
            timed_out = (isinstance(error, DatabaseDeadlineExceeded)
                or isinstance(getattr(error, "orig", None), DatabaseDeadlineExceeded)
                or (getattr(error.orig, "sqlstate", None) in {"57014", "55P03"}
                    if isinstance(error, DBAPIError) else getattr(error, "factor", None) == "operation_seconds"))
            if budget.remaining() <= 0 and timed_out:
                elapsed = monotonic() - started
                diagnostic = execution_diagnostics(context, context.started_at + timedelta(seconds=elapsed),
                    elapsed, "uncomputed", "finalization")
                raise DomainError("execution_budget_exceeded", "Окно не рассчитано: исчерпан бюджет времени", 422,
                    {"execution": diagnostic}) from error
            if isinstance(error, EventTimeBudgetError) and error.factor == "operation_seconds":
                raise DomainError("aggregate_retry_required", "Ранний отказ бюджета требует повторного чтения", 503) from error
            raise

    @guarded
    def start_preview(self, body, actor):
        return aggregate_previews.start(self, body, actor)

    @guarded
    def preview_status(self, identity, actor, action=None, limit=50, offset=0, key=None):
        if action:
            return aggregate_previews.status(self, identity, actor, action, limit, offset, key)
        with self.uow.read_snapshot():
            status = aggregate_previews.status(self, identity, actor, None, limit, offset, key)
        if status.get("_recover"):
            return aggregate_previews.status(self, identity, actor, "recover", limit, offset, key)
        if status.pop("_renew", False):
            run = self.repository.run(identity, lock=True)
            now = self.repository.execution_now()
            if (run and run.actor == actor and not run.owner and run.state == "queued"
                    and not aggregate_runs.expired(run, now)):
                run.expires = now + aggregate_runs.TTL
            self.uow.commit()
        return status

    def advance_preview(self, identity):
        return aggregate_previews.advance(self, identity)

    def preview_due(self, limit, excluded):
        if self.repository.sweep_runs(8192, aggregate_runs.STALL_SECONDS):
            self.uow.commit()
        return self.repository.preview_due(limit, excluded, aggregate_runs.STALL_SECONDS)

    @guarded
    def preview(self, body: AggregatePreviewRequest, entity_limit=50, entity_offset=0, *, actor=None):
        if actor is not None:
            self._validate_entity_field(body)
        result = self._preview(body, entity_limit, entity_offset)
        if actor is not None:
            aggregate_previews.receipt(self.repository, body, actor, result.rule_hash)
            self.uow.commit()
        return result

    @guarded
    def create(self, body, actor, key):
        self.repository.limits(self.budget_limits, True)
        if not key or len(key) > 200:
            raise DomainError("idempotency_key_required", "Укажите Idempotency-Key до 200 символов", 422)
        digest = _creation_request_digest(body)
        scoped_key = str(actor) + ":" + key
        self.repository.idempotency_lock(scoped_key)
        previous = self.repository.by_key(scoped_key)
        if previous:
            if previous.request_hash != digest:
                raise DomainError("idempotency_conflict", "Ключ уже использован для другого запроса", 409)
            return self.card(previous.id)
        if body.time_basis != "event_time":
            raise DomainError("legacy_calculation_removed", "Новый агрегат требует time_basis=event_time", 422)
        # Preserve exact replay above; reject new unrepresentable schedules.
        first = online_start(body.schedule.anchor_utc, body.schedule.duration_seconds, self.repository.now())
        _, first_end = bounds(body.schedule.anchor_utc, body.schedule.duration_seconds, first)
        close_deadline(first_end, body.schedule.duration_seconds)
        compiled = compile_rule(body.aggregate_rule, self.catalog, self.budget_limits)
        self._validate_entity_field(body, source_catalog=False)
        if compiled.sha256 != body.rule_hash:
            raise DomainError("rule_hash_mismatch", "Хэш не совпадает с проверенным правилом", 409)
        aggregate_previews.consume(self.repository, body, actor)
        if not self.windows.lock_source(body.source_id):
            raise DomainError("source_unavailable", "Источник удалён или больше не является собственным", 409)
        now = self.repository.now()
        source = self._source(body.source_id)
        schedule = AggregateSchedule(id=uuid4(), source_identity=source.id,
            anchor_utc=body.schedule.anchor_utc, duration_seconds=body.schedule.duration_seconds,
            semantic_basis="event_time", bootstrap_at=now, started=False, paused=False,
            online_start_index=online_start(body.schedule.anchor_utc, body.schedule.duration_seconds, now),
            execution_generation=0, scan_cycle=0, turn=0)
        _, first_end = bounds(schedule.anchor_utc, schedule.duration_seconds, schedule.online_start_index)
        close_deadline(first_end, schedule.duration_seconds)
        schedule.next_index = schedule.online_start_index
        aggregate = Aggregate(id=uuid4(), schedule_id=schedule.id, name=body.name,
            source_identity=source.id, source_name=source.name, source_type=source.source_type,
            rule=body.aggregate_rule.model_dump(exclude_none=True), rule_hash=compiled.sha256,
            original_boundary=body.schedule.boundary.isoformat(), timezone=body.schedule.timezone,
            created_at=now, created_by=actor, state="active", request_key=scoped_key,
            request_hash=digest, skipped_ranges=[], semantic_basis="event_time", execution_mode="current",
            kind=body.kind, entity_field=body.entity_field)
        self.repository.add(aggregate, schedule, body.auto_cleanup_enabled)
        self.uow.commit()
        return self.card(aggregate.id)

    @guarded
    def set_auto_cleanup(self, aggregate_id, enabled):
        self.repository.read_budget(5000)
        aggregate, _ = self._get(aggregate_id, lock=True)
        if aggregate.state == "deleted":
            raise DomainError("aggregate_inactive", "Удалённый агрегат недоступен для настройки", 409)
        state = self.repository.retention_state(aggregate.id, lock=True)
        if state is None:
            raise DomainError("retention_state_missing", "Настройка автоочистки недоступна", 409)
        if state.enabled != enabled:
            state.enabled = enabled
            state.next_check_at = self.repository.now()
            if state.pending_closure_id is None:
                state.status, state.reason = "scheduled", None
        self.uow.commit()
        return self.card(aggregate_id)

    def _card(self, aggregate, schedule, *, attempt=None):
        _, next_at = bounds(schedule.anchor_utc, schedule.duration_seconds, schedule.next_index)
        deadline = close_deadline(next_at, schedule.duration_seconds) if aggregate.execution_mode == "current" else None
        current = None
        last_error, last_error_at = aggregate.last_error, aggregate.last_error_at
        if attempt and attempt.execution_generation == schedule.execution_generation:
            current = {"state": attempt.state, "origin": attempt.origin, "window_index": attempt.window_index,
                       "started_at": attempt.started_at,
                       "elapsed_seconds": max(0, (self.repository.execution_now() - attempt.started_at).total_seconds())}
            workspace = self.repository.run(attempt.attempt_id)
            if workspace:
                now = self.repository.execution_now()
                if workspace.error in aggregate_runs.STORAGE_ERRORS:
                    last_error, last_error_at = workspace.error, workspace.touched
                phase = ("paused" if schedule.paused else "waiting" if not workspace.owner else
                         "stalled" if aggregate_runs.available(workspace, now) else
                         "publishing" if workspace.state == "complete" else
                         "calculating" if workspace.proof else "preparing")
                current.update(workspace.metrics)
                current.update(phase=phase, elapsed_seconds=aggregate_runs.elapsed(workspace, now),
                    total_events=workspace.prepared if workspace.proof else None,
                    queue_seconds=workspace.queued + (max(0, (now - workspace.touched).total_seconds())
                                                      if phase == "waiting" else 0))
        return AggregateCard(id=aggregate.id, name=aggregate.name, source_id=aggregate.source_identity,
            current_attempt=current,
            kind=aggregate.kind, entity_field=aggregate.entity_field,
            execution_policy=execution_policy(schedule.duration_seconds), last_execution=schedule.last_execution,
            source_name=aggregate.source_name, source_type=aggregate.source_type,
            aggregate_rule=aggregate.rule, rule_hash=aggregate.rule_hash,
            schedule_id=schedule.id, anchor_utc=schedule.anchor_utc, duration_seconds=schedule.duration_seconds,
            original_boundary=aggregate.original_boundary, timezone=aggregate.timezone,
            created_at=aggregate.created_at, created_by=aggregate.created_by, state=aggregate.state,
            archived_at=aggregate.archived_at, deleted_at=aggregate.deleted_at, deleted_by=aggregate.deleted_by,
            skipped_ranges=aggregate.skipped_ranges, next_index=schedule.next_index,
            next_scheduled_at=next_at, lag_seconds=max(0, (self.repository.now() - deadline).total_seconds()) if deadline and schedule.started and aggregate.state == "active" else 0,
            last_error=last_error, last_error_at=last_error_at,
            semantic_basis=aggregate.semantic_basis, execution_mode=aggregate.execution_mode,
            execution_reason="aggregate_time_semantics_retired" if aggregate.execution_mode == "retired" else None,
            bootstrap_at=schedule.bootstrap_at, online_start_index=schedule.online_start_index,
            started=schedule.started, paused=schedule.paused, execution_generation=schedule.execution_generation,
            active_cleanup_id=schedule.active_cleanup_id, next_close_not_before_at=deadline,
            diagnostics=self.repository.diagnostics(aggregate.id),
            auto_cleanup=self.repository.retention_summary(aggregate.id))

    @guarded
    def card(self, aggregate_id):
        aggregate, schedule = self._get(aggregate_id)
        attempt = self.repository.window_attempt(schedule.id, OperationBudget(5))
        return self._card(aggregate, schedule, attempt=attempt)

    @guarded
    def list(self, limit, offset, q=None, state=None, kind=None):
        items, total = self.repository.list(limit, offset, q.strip() if q else None, state, kind)
        return {"items": [self._card(a, self.repository.schedule(a.schedule_id)) for a in items], "total": total}

    def _point(self, aggregate, point):
        if isinstance(point, EntityAggregatePoint):
            closure = self.repository.closure_by_id(point.closure_id)
            window = self.repository.payload(closure)
            return EntityPointCard(id=point.id, aggregate_id=aggregate.id, kind="working",
                calculation_status="computed", execution=closure.execution,
                start_utc=window.start_utc, end_utc=window.end_utc,
                scheduled_at=window.end_utc, actual_started_at=window.actual_started_at,
                actual_completed_at=window.actual_completed_at, event_count=point.event_count,
                event_time_min=point.event_time_min, event_time_max=point.event_time_max,
                features=point.features, completeness=window.completeness,
                completeness_reason=window.completeness_reason,
                evidence_refs=window.evidence_refs, time_basis="event_time", origin=closure.origin,
                window_index=closure.window_index, snapshot_reference_at=closure.snapshot_reference_at,
                close_not_before_at=closure.close_not_before_at,
                snapshot_metadata=self.repository.snapshot_metadata(closure.origin_point_id),
                entity_key=point.entity_key, entity_field=aggregate.entity_field,
                value_type=point.value_type, value_json=point.value_json)
        historical = isinstance(point, HistoricalAggregatePoint)
        closure = self.repository.closure_by_id(point.id)
        uncomputed = closure is not None and closure.calculation_status == "uncomputed"
        card = UncomputedPointCard if uncomputed else ComputedPointCard
        return card(id=point.id, aggregate_id=aggregate.id, kind="historical" if historical else "working",
            calculation_status="uncomputed" if uncomputed else "computed",
            calculation_reason=closure.calculation_reason if closure else None,
            execution=closure.execution if closure else None,
            start_utc=point.start_utc, end_utc=point.end_utc, scheduled_at=point.end_utc,
            actual_started_at=point.actual_started_at, actual_completed_at=point.actual_completed_at,
            event_count=point.event_count, event_time_min=point.event_time_min, event_time_max=point.event_time_max,
            features=point.features, completeness=point.completeness, completeness_reason=point.completeness_reason,
            evidence_refs=point.evidence_refs, time_basis=point.time_basis,
            origin=closure.origin if closure else "legacy", window_index=closure.window_index if closure else None,
            snapshot_reference_at=closure.snapshot_reference_at if closure else None,
            close_not_before_at=closure.close_not_before_at if closure else None,
            snapshot_metadata=None if uncomputed else self.repository.snapshot_metadata(point.id))

    @guarded
    def points(self, aggregate_id, limit, offset, entity_key=None, hide_absent=False):
        aggregate, _ = self._get(aggregate_id)
        if aggregate.kind == "entity":
            if entity_key is None:
                raise DomainError("entity_key_required", "Выберите значение сущности", 422)
            rows, total = self.repository.entity_windows(aggregate.id, entity_key, limit, offset, hide_absent)
            items = []
            for closure, point in rows:
                if closure.calculation_status == "uncomputed":
                    state = "uncomputed"
                elif point is None:
                    state = "absent"
                elif closure.payload_state == "cleared":
                    state = "cleared"
                else:
                    state = "computed"
                window = self.repository.payload(closure) if closure.payload_state == "present" else None
                items.append(EntitySeriesWindow(closure_id=closure.origin_point_id,
                    point_id=point.id if point else None, aggregate_id=aggregate.id,
                    entity_key=entity_key, window_index=closure.window_index,
                    start_utc=closure.start_utc, end_utc=closure.end_utc,
                    origin=closure.origin, state=state,
                    calculation_reason=closure.calculation_reason,
                    completeness=window.completeness if window else None,
                    completeness_reason=window.completeness_reason if window else None,
                    cleared_at=closure.cleared_at, clear_reason=closure.clear_reason,
                    point=self._point(aggregate, point) if state == "computed" else None))
            return {"items": items, "total": total}
        else:
            items, total = self.repository.points(aggregate, limit, offset)
        return {"items": [self._point(aggregate, point) for point in items], "total": total}

    @guarded
    def entities(self, aggregate_id, q, limit, offset):
        aggregate, _ = self._get(aggregate_id)
        if aggregate.kind != "entity":
            raise DomainError("entity_aggregate_required", "Агрегат не группируется по сущностям", 422)
        items, total = self.repository.entity_values(aggregate.id, q.strip() if q else None,
            limit, offset)
        return {"items": [{"entity_key": row.entity_key, "value_type": row.value_type,
            "value_json": row.value_json} for row in items], "total": total}

    @guarded
    def copy(self, aggregate_id):
        aggregate, schedule = self._get(aggregate_id)
        if aggregate.state == "deleted" and aggregate.execution_mode != "retired":
            raise DomainError("aggregate_deleted", "Удалённый агрегат нельзя копировать", 409)
        return ValidateRequest(source_id=aggregate.source_identity, aggregate_rule=aggregate.rule,
            kind=aggregate.kind, entity_field=aggregate.entity_field,
            schedule=ScheduleInput(boundary=aggregate.original_boundary, timezone=aggregate.timezone,
                                   duration_seconds=schedule.duration_seconds))

    @guarded
    def lifecycle(self, aggregate_id, action, actor):
        self.repository.limits(self.budget_limits, False)
        aggregate, schedule = self._get(aggregate_id, lock=True)
        if schedule.active_cleanup_id:
            raise DomainError("cleanup_in_progress", "Очистка ещё не завершена", 409)
        if aggregate.execution_mode == "retired" and action != "delete":
            raise DomainError("aggregate_time_semantics_retired", "Прежний расчёт остановлен; создайте копию", 409)
        now = self.repository.now()
        if aggregate.state == "deleted":
            if action == "delete":
                return self._card(aggregate, schedule)
            raise DomainError("aggregate_deleted", "Агрегат удалён", 409)
        schedule.execution_generation += 1
        self.repository.revoke_window_attempt(schedule.id)
        if action == "archive" and aggregate.state == "active":
            aggregate.state, aggregate.archived_at = "archived", now
        elif action == "resume" and aggregate.state == "archived":
            next_index = (max(schedule.next_index, future_index(schedule, now))
                          if schedule.started else schedule.next_index)
            if next_index > schedule.next_index:
                spec = WindowSchedule(schedule.anchor_utc, schedule.duration_seconds)
                aggregate.skipped_ranges = [*aggregate.skipped_ranges,
                    {"start_utc": spec.window(schedule.next_index).start.isoformat(),
                     "end_utc": spec.window(next_index).start.isoformat(), "reason": "intentional_archive"}]
            schedule.next_index, aggregate.state, aggregate.archived_at = next_index, "active", None
        elif action == "delete":
            aggregate.state, aggregate.deleted_at, aggregate.deleted_by = "deleted", now, actor
            if aggregate.execution_mode == "current":
                self.detectors.stop_for_aggregate(aggregate.id, "aggregate_deleted", now)
        self.uow.commit()
        return self.card(aggregate_id)

    @guarded
    def fields(self, source_id, query, limit, offset):
        self._source(source_id)
        fields, total = self.catalog.list_fields(query, None, None, None, limit, offset)
        return {"items": [{"name": f.name, "type": f.type, "is_array": f.is_array,
                "description": f.description, "supported": field_support_reason(f, self.catalog) is None,
                "reason": field_support_reason(f, self.catalog),
                "operators": [op.name for op in OPERATORS.values()
                    if field_support_reason(f, self.catalog) is None and compatible(op, f)]}
                for f in fields], "total": total}

    def operators(self, include_extended=False):
        return operator_catalog(include_extended)

    def field_catalog(self, source_id, query, limit, offset):
        return AggregateFieldCatalogService(self.repository, self.uow, self.catalog,
            self.field_catalog_limits).read(source_id, query, limit, offset)

    def _execution_service(self):
        return AggregateExecutionService(self.repository, self.uow, self.catalog, self.budget_limits, self.writer)

    def aggregate_command(self, aggregate_id, actor, key, action, keep_last=None, operation_id=None):
        from .aggregate_cleanup import AggregateCleanupService
        return AggregateCleanupService(self.repository, self.uow).command(
            aggregate_id, actor, key, action, keep_last, operation_id)

    def cleanup_preview(self, aggregate_id, keep_last):
        from .aggregate_cleanup import AggregateCleanupService
        return AggregateCleanupService(self.repository, self.uow).preview(aggregate_id, keep_last)

    def cleanup_operation(self, aggregate_id, operation_id):
        from .aggregate_cleanup import AggregateCleanupService
        return AggregateCleanupService(self.repository, self.uow).operation(aggregate_id, operation_id)

    @guarded
    def due(self, limit: int = 1000, exclude_ids=()):
        return self.repository.due(limit, exclude_ids)

    def maintenance_due(self, limit=100, exclude_ids=()):
        from .aggregate_retention import AggregateRetentionService
        return AggregateRetentionService(self.repository, self.uow).due(limit, exclude_ids)

    def maintain(self, aggregate_id):
        from .aggregate_retention import AggregateRetentionService
        return AggregateRetentionService(self.repository, self.uow).maintain(aggregate_id)

    def record_worker_error(self, aggregate_id, code: str | None) -> None:
        # A standalone legacy caller has no prior operation. A worker always
        # reuses its actual compute/scan/finalization remainder, even after error.
        budget = self.current_operation_budget or OperationBudget(self.budget_limits.working_timeout_ms / 1000)
        with database_deadline(lambda: budget if self.current_database_deadline else None,
                on_deadline=lambda: budget):
            return self._record_worker_error(aggregate_id, code, budget)

    def _record_worker_error(self, aggregate_id, code, budget):
        try:
            self.uow.rollback()
            budget.check()
            execution = self._execution_service()
            aggregate, schedule = execution._locked(aggregate_id, budget)
            if (self.current_execution_generation is not None
                    and schedule.execution_generation != self.current_execution_generation):
                self.uow.rollback()
                return
            if self.current_window is not None:
                self.repository.read_budget(budget.milliseconds())
                if self.repository.closure_at(*self.current_window) is not None:
                    self.uow.rollback()
                    return
            self.repository.read_budget(budget.milliseconds())
            if aggregate.last_error in aggregate_runs.STORAGE_ERRORS:
                self.uow.rollback()
                return
            aggregate.last_error, aggregate.last_error_at = code, self.repository.execution_now()
            self.repository.read_budget(budget.milliseconds())
            budget.check()
            self.uow.commit()
        except (EventTimeBudgetError, DBAPIError, DomainError, DatabaseDeadlineExceeded):
            self.uow.rollback()
            LOGGER.warning("aggregate_worker_metadata_not_recorded", extra={"aggregate_id": str(aggregate_id)})
        except Exception:
            self.uow.rollback()
            LOGGER.exception("aggregate_worker_metadata_unconfirmed", extra={"aggregate_id": str(aggregate_id)})

    @guarded
    def advance(self, aggregate_id, *, execution_started=None):
        execution = self._execution_service()
        try:
            return execution.advance(aggregate_id, execution_started=execution_started)
        except EventTimeBudgetError as error:
            if error.factor == "operation_seconds":
                raise DomainError("aggregate_retry_required", "Служебное завершение требует повторного чтения", 503) from error
            raise
        finally:
            self.current_operation_budget = execution.current_operation_budget
            self.current_execution_generation = execution.current_execution_generation
            self.current_window = execution.current_window
            self.current_database_deadline = execution.database_deadline_enabled

    @guarded
    def historical(self, aggregate_id, body, entity_key=None):
        aggregate, schedule = self._get(aggregate_id)
        if aggregate.execution_mode == "retired":
            raise DomainError("aggregate_time_semantics_retired", "Прежний расчёт остановлен; сохранённые точки доступны для чтения", 409)
        window = self._window(schedule, body.window_start_utc, self.repository.now())
        return self.point_at(aggregate_id, index_at(schedule.anchor_utc, schedule.duration_seconds, window.start), entity_key)

    @guarded
    def point_at(self, aggregate_id, index, entity_key=None):
        # Materialize closure, payload, metadata and the complete DTO from one
        # snapshot while automatic GC may commit in another transaction.
        with self.uow.read_snapshot():
            aggregate, schedule = self._get(aggregate_id)
            closure = self.repository.closure_at(schedule.id, index)
            if closure is None:
                raise DomainError("canonical_point_not_ready", "Окно ещё не рассчитано", 409)
            if aggregate.kind == "entity":
                if entity_key is None:
                    raise DomainError("entity_key_required", "Выберите значение сущности", 422)
                if closure.calculation_status == "uncomputed":
                    return self._point(aggregate, self.repository.payload(closure))
                point = self.repository.entity_point_at(closure.origin_point_id, entity_key)
                if point is None:
                    raise DomainError("entity_absent_in_window", "В этом окне у сущности нет точки", 404,
                        {"window_index": index, "entity_key": entity_key})
                if closure.payload_state == "cleared":
                    return self._saved_point(aggregate, closure, point.id)
                return self._point(aggregate, point)
            return self._saved_point(aggregate, closure)

    @guarded
    def point_by_id(self, aggregate_id, point_id):
        with self.uow.read_snapshot():
            aggregate, _ = self._get(aggregate_id)
            if aggregate.kind == "entity":
                point = self.repository.entity_point_by_id(point_id)
                if point is None or point.aggregate_id != aggregate.id:
                    raise DomainError("aggregate_point_not_found", "Точка не найдена", 404)
                closure = self.repository.closure_by_id(point.closure_id)
                if closure.payload_state == "cleared":
                    return self._saved_point(aggregate, closure, point.id)
                return self._point(aggregate, point)
            closure = self.repository.closure_by_id(point_id)
            if closure is None or closure.aggregate_id != aggregate.id:
                raise DomainError("aggregate_point_not_found", "Точка не найдена", 404)
            return self._saved_point(aggregate, closure)

    def _saved_point(self, aggregate, closure, entity_point_id=None):
        if closure.payload_state == "cleared":
            raise DomainError("aggregate_point_cleared", "Данные точки очищены", 410,
                {"origin_point_id": str(closure.origin_point_id), "window_index": closure.window_index,
                 **({"point_id": str(entity_point_id)} if entity_point_id else {}),
                 "time_basis": closure.time_basis, "origin": closure.origin,
                 "cleared_at": closure.cleared_at.isoformat() if closure.cleared_at else None,
                 "clear_reason": closure.clear_reason, "clear_policy_version": closure.clear_policy_version})
        return self._point(aggregate, self.repository.payload(closure))
