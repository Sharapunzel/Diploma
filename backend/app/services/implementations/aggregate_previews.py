"""Owned diagnostic runs. Neither a schedule nor a canonical closure exists here."""

from datetime import UTC, timedelta
from functools import cache
from time import monotonic, sleep
from types import SimpleNamespace
from uuid import UUID, uuid4

from psycopg import OperationalError
from sqlalchemy.exc import DBAPIError

from ...aggregation.event_time import (
    EventTimeBudgetError,
    OperationBudget,
    close_deadline,
    index_at,
)
from ...aggregation.rules import RuleError, compile_rule
from ...aggregation.time_policy import FINALIZATION_SECONDS, execution_diagnostics, execution_policy
from ...core.errors import DomainError
from ...db_deadline import DatabaseDeadlineExceeded, database_deadline
from ...schemas.aggregates import AggregatePreviewRequest, EntityPreviewResult, PreviewResult
from . import aggregate_runs as runs


def definition(body):
    return body.model_dump(mode="json", include=set(AggregatePreviewRequest.model_fields) - {"entity_key"})


def receipt(repository, body, actor, rule_hash):
    """Compatibility for a successful, authenticated synchronous preview."""
    now = repository.execution_now()
    row = runs.new_run(uuid4(), actor, definition(body), now)
    row.state = "complete"
    row.result = {"receipt": True, "rule_hash": rule_hash}
    repository.add_run(row)


def consume(repository, body, actor):
    request = definition(body)
    row = (repository.run(body.preview_id, lock=True) if body.preview_id else
           repository.preview_receipt(actor, request))
    if (row is None or row.actor != actor or row.request != request or not row.result
            or (row.proof or row.result).get("rule_hash") != body.rule_hash
            or row.state not in {"queued", "complete", "paused"} or runs.expired(row, repository.execution_now())
            or row.state == "paused" and row.owner is not None):
        raise DomainError("preview_required", "Для этих настроек нужен действующий результат пробы", 409)
    row.state = "discard"


def start(service, body, actor):
    if body.time_basis != "event_time":
        raise DomainError("legacy_calculation_removed", "Выберите расчёт по времени события", 422)
    start = body.window_start_utc.astimezone(UTC)
    schedule = body.schedule
    index = index_at(schedule.anchor_utc, schedule.duration_seconds, start)
    if start != schedule.anchor_utc + timedelta(seconds=index * schedule.duration_seconds):
        raise DomainError("window_not_aligned", "Выберите начало окна на сетке", 422)
    if start + timedelta(seconds=schedule.duration_seconds) > service.repository.now():
        raise DomainError("window_not_completed", "Выберите завершённое окно", 422)
    service._source(body.source_id)
    compile_rule(body.aggregate_rule, service.catalog, service.budget_limits)
    service._validate_entity_field(body)
    now = service.repository.execution_now()
    run = runs.new_run(uuid4(), actor, definition(body), now)
    service.repository.add_run(run)
    identity = run.id
    service.uow.commit()
    return {"id": identity, "state": "queued", "processed_events": 0, "total_events": None, "result": None}


def _result(repository, run, limit, offset, key):
    body = AggregatePreviewRequest.model_validate(run.request)
    duration = body.schedule.duration_seconds
    start = body.window_start_utc.astimezone(UTC)
    end = start + timedelta(seconds=duration)
    index = index_at(body.schedule.anchor_utc, duration, start)
    seconds = execution_policy(duration)["hard_budget_seconds"]
    context = SimpleNamespace(attempt_id=run.id, origin="preview", window_index=index, start_utc=start,
        end_utc=end, hard_budget_seconds=seconds, started_at=run.created,
        deadline_at=run.created + timedelta(seconds=seconds + run.queued))
    proof = run.proof
    diagnostic = execution_diagnostics(context, run.touched, run.elapsed, "computed",
        "preview_complete" if run.state == "complete" else "preview_partial", proof["timings"])
    diagnostic.update(run.metrics)
    payload = dict(rule_hash=proof["rule_hash"], start_utc=start, end_utc=end, scheduled_at=end,
        **runs.decode(run.result["values"]), completeness=proof["completeness"],
        completeness_reason=proof["completeness_reason"], time_basis="event_time",
        budget=proof["budget"], snapshot_reference_at=proof["reference"],
        close_not_before_at=close_deadline(end, duration), in_process=index >= 0,
        snapshot_metadata=proof["metadata"], execution=diagnostic)
    if body.kind == "general":
        return PreviewResult(**payload)
    version = UUID(run.result["version"])
    page = repository.groups(run.id, version, limit=limit, offset=offset)
    fields = ("entity_key", "value_type", "value_json", "event_count")
    entities = [{k: item[k] for k in fields} for item in page]
    selected = repository.groups(run.id, version, key=key, limit=1).first() if key else None
    payload["features"] = []
    return EntityPreviewResult(**payload, kind="entity", entity_field=body.entity_field,
        entity_total=run.result["entity_total"], entity_limit=limit, entity_offset=offset, entities=entities,
        excluded_values=run.result["entity_exclusions"],
        selected_entity={k: selected[k] for k in (*fields, "event_time_min", "event_time_max", "features")}
        if selected else None)


class _CommandBudget(OperationBudget):
    # A timeout before COMMIT proves the command was never accepted. Once
    # COMMIT starts, only its acknowledgement proves durable acceptance.
    committing = False
    saved = False

    def commit(self, uow):
        self.committing = True
        uow.commit()
        self.saved = True


def status(service, identity, actor, action, limit, offset, key):
    if not action:
        return _status(service, identity, actor, action, limit, offset, key)
    command = _CommandBudget(3)
    try:
        with database_deadline(lambda: command, on_deadline=lambda: command):
            service.repository.read_budget(command.milliseconds())
            return _status(service, identity, actor, action, limit, offset, key, command)
    except (DatabaseDeadlineExceeded, EventTimeBudgetError, DBAPIError, OperationalError, ConnectionError) as error:
        if command.saved and action in {"pause", "cancel"}:
            raise DomainError("preview_stopping", "Ожидается подтверждение команды", 409) from error
        if command.committing or action == "recover":
            raise DomainError("preview_command_unknown", "Проверьте состояние пробы", 503) from error
        if isinstance(error, DBAPIError) and not (
                isinstance(error.orig, DatabaseDeadlineExceeded) or
                getattr(error.orig, "sqlstate", None) in {"57014", "55P03"}):
            raise
        raise DomainError("preview_command_not_saved", "Команда не сохранена. Повторите вручную", 409) from error


def _status(service, identity, actor, action, limit, offset, key, command=None):
    repository = service.repository
    run = repository.run(identity, lock=bool(action))
    now = repository.execution_now()
    if (run is None or run.actor != actor or runs.expired(run, now) or (run.state == "discard" and not run.owner)
            or (run.result or {}).get("receipt")):
        raise DomainError("preview_not_found", "Проба недоступна", 404)
    if run.owner and runs.available(run, now):
        if not action and run.state in {"paused", "discard"}:
            return {"_recover": True}
        if action and (action != "recover" or run.state in {"paused", "discard"}):
            runs.release(run, now)
    if run.state == "discard" and action not in {None, "cancel", "recover"}:
        raise DomainError("preview_not_found", "Проба недоступна", 404)
    if action == "resume" and run.state == "paused" and not run.owner:
        run.state = "queued"
        runs.release(run, now)
    if action == "cancel" or action == "pause" and run.state in {"queued", "paused"}:
        run.state = "discard" if action == "cancel" else "paused"
        if run.owner:
            # Commit the command first. Only the worker acknowledges release
            # after interruption, rollback and exit from its SQL/group loop.
            command.commit(service.uow)
            deadline = command.deadline
            while True:
                run = repository.run(identity)
                if not run and action == "cancel":
                    return {"id": identity, "state": "discard", "processed_events": 0,
                            "total_events": None, "result": None, "error": None}
                if not run:
                    raise DomainError("preview_not_found", "Проба недоступна", 404)
                if not run.owner:
                    break
                service.uow.rollback()
                if monotonic() + .05 >= deadline:
                    raise DomainError("preview_stopping", "Ожидается остановка расчёта", 409)
                sleep(.04)
        else:
            runs.release(run, now)
    stopping = run.owner and run.state in {"paused", "discard"}
    result = (_result(repository, run, limit, offset, key)
              if not stopping and run.result and run.state in {"queued", "complete", "paused"} else None)
    response = {"id": run.id, "state": "running" if run.owner else run.state,
        "processed_events": run.position, "total_events": run.prepared if run.proof else None,
        "error": "preview_stopping" if stopping else run.error, "result": result}
    if action:
        if command.saved:
            service.uow.rollback()  # Read-only acknowledgement poll.
        else:
            command.commit(service.uow)
    elif run.state == "queued" and not run.owner and run.expires - now < runs.TTL / 2:
        # A waiting administrator is still using the trial. A short CAS after
        # the read snapshot avoids holding a lock while reading entity pages.
        response["_renew"] = True
    return response


def advance(service, identity):
    repository, uow = service.repository, service.uow
    run = repository.run(identity, lock=True)
    now = repository.execution_now()
    if (not run or not run.actor or run.state != "queued" or runs.expired(run, now)
            or not runs.available(run, now)):
        uow.rollback()
        return {"state": "waiting"}
    ticket = runs.claim(run, now)
    body = AggregatePreviewRequest.model_validate(ticket.request)
    start = body.window_start_utc.astimezone(UTC)
    duration = body.schedule.duration_seconds
    seconds = execution_policy(duration)["hard_budget_seconds"]
    budget = runs.PreviewBudget(seconds)
    budget.deadline -= ticket.elapsed
    uow.commit()
    worker = runs.AggregateRunService(repository, uow, service.writer, service.catalog, service.budget_limits)
    @cache
    def finalization():
        return OperationBudget(FINALIZATION_SECONDS)

    try:
        with database_deadline(lambda: budget, on_deadline=finalization), runs.watch_owner(service.writer, ticket, budget):
            budget.check()
            worker.turn(ticket, body.source_id, body.aggregate_rule.model_dump(exclude_none=True),
                start, start + timedelta(seconds=duration), duration, "preview", None, body.entity_field, budget)
        return {"state": "progress"}
    except Exception as error:
        uow.rollback()
        run = repository.run(identity, lock=True)
        if not run or run.owner != ticket.owner:
            uow.rollback()
            return {"state": "superseded"}
        runs.release(run, repository.execution_now())
        run.elapsed = max(run.elapsed, seconds - budget.remaining())
        if run.state in {"paused", "discard"}:
            state = run.state
            run.error = None
            uow.commit()
            return {"state": state}
        run.error = getattr(error, "code", "preview_failed")
        if isinstance(error, DomainError) and error.code == "archive_busy":
            # Yield the slot. The scheduler retries this same queued run with
            # the remaining active budget, after its normal waiting interval.
            if run.elapsed < seconds:
                uow.commit()
                return {"state": "waiting"}
            run.error = "execution_budget_exceeded"
        if failure := runs.storage_failure(error):
            run.error, run.state = failure, "failed"
        if (isinstance(error, (EventTimeBudgetError, DatabaseDeadlineExceeded)) or
                isinstance(getattr(error, "orig", None), DatabaseDeadlineExceeded) or
                getattr(getattr(error, "orig", None), "sqlstate", None) == "57014") and not budget.remaining():
            run.error = "execution_budget_exceeded"
        if not isinstance(error, (DBAPIError, ConnectionError, OperationalError)) or not budget.remaining():
            run.state = "failed"
        uow.commit()
        if not isinstance(error, (DomainError, RuleError, EventTimeBudgetError, DatabaseDeadlineExceeded)):
            raise
        return {"state": "failed"}
