"""Candidate calculation outside locks; final CAS under the aggregate mutex."""

import time
from dataclasses import asdict
from datetime import datetime, timedelta
from functools import wraps
from uuid import uuid4

from sqlalchemy.exc import DBAPIError

from ...aggregation.event_time import EventTimeBudgetError, OperationBudget, close_deadline
from ...aggregation.rules import RuleError
from ...core.errors import DomainError
from ...detection.activity import activity_window
from ...detection.contracts import (
    DetectionError,
    ModelFactory,
    StaleCandidate,
    digest,
    feature_vector,
    no_values_default,
    validate_persisted_config,
)
from ...detection.execution import (
    REASONS,
    feature_error_info,
    reason_details,
    require_owner,
    safe_reason,
)
from ...detection.history import WARMUP_WAITING_REASONS, evaluation_start_index, warmup_summary
from ...detection.protection import prepared_boundary
from ...repositories.protocols import UnitOfWork
from ...repositories.protocols.detectors import DetectorRepository
from ...schemas.detectors import (
    CreateDetectorRequest,
    DetectorActivityPage,
    DetectorCard,
    DetectorHistoryCheck,
    DetectorPage,
    DetectorSummary,
)


def transaction(method):
    @wraps(method)
    def run(self, *args, **kwargs):
        try:
            return method(self, *args, **kwargs)
        except Exception:
            # No changed Java instance is retained or retried after rollback/commit uncertainty.
            self.uow.rollback()
            raise
    return run


def active(context):
    if context["aggregate"].get("execution_mode") == "retired":
        raise DetectionError("aggregate_time_semantics_retired")
    if context["schedule"].get("active_cleanup_id"):
        raise DetectionError("cleanup_in_progress")
    if context["schedule"].get("paused"):
        raise StaleCandidate("aggregate_paused")
    if context["aggregate"]["state"] != "active":
        raise DetectionError("aggregate_inactive")


def public_transaction(method):
    @wraps(method)
    def run(self, *args, **kwargs):
        try:
            return method(self, *args, **kwargs)
        except DetectionError as error:
            self.uow.rollback()
            code = str(error)
            if code == "detector_context_not_found":
                raise DomainError("detector_not_found", "Детектор или агрегат не найден.", 404) from None
            if code in {"aggregate_inactive", "aggregate_deleted", "aggregate_time_semantics_retired", "cleanup_in_progress", "detector_kind_mismatch"}:
                raise DomainError(code, REASONS[code], 409) from None
            if isinstance(error, StaleCandidate):
                raise DomainError("detector_conflict", "Состояние детектора изменилось. Прочитайте карточку перед новым действием.", 409) from None
            raise DomainError("invalid_detector", "Проверьте параметры детектора и ресурсный бюджет.",
                422, reason_details(code)) from None
        except DBAPIError as error:
            self.uow.rollback()
            code = getattr(error.orig, "sqlstate", "") or ""
            if error.connection_invalidated or code.startswith("08") or code in {"55P03", "57014", "57P01", "40001", "40P01"}:
                raise DomainError("detector_unavailable", REASONS["temporary_unavailable"], 503) from None
            raise
        except Exception:
            self.uow.rollback()
            raise
    return run


def public_reason(value, details=None):
    if not value:
        return None
    code = safe_reason(value)
    factor = reason_details(value).get("factor")
    if details:
        factor = reason_details("resource_budget:" + str(details.get("factor"))).get("factor") or factor
    return {"code": code, "message": REASONS[code], "factor": factor}


def unarchived_start(context, index):
    schedule = context["schedule"]
    left = schedule["anchor_utc"] + timedelta(seconds=index * schedule["duration_seconds"])
    for span in sorted(context["aggregate"]["skipped_ranges"], key=lambda s: s["start_utc"]):
        start, end = datetime.fromisoformat(span["start_utc"]), datetime.fromisoformat(span["end_utc"])
        if span["reason"] == "intentional_archive" and start <= left < end:
            left = max(left, end)
    return left


def window_start(schedule, index):
    return schedule["anchor_utc"] + timedelta(seconds=index * schedule["duration_seconds"])


class DetectorService:
    def __init__(self, repository: DetectorRepository, history, windows, capture,
                 uow: UnitOfWork, models: ModelFactory, owner=None):
        self.repository, self.history, self.windows = repository, history, windows
        self.capture, self.uow, self.models = capture, uow, models
        self.owner = owner
        self.transition_timings = None

    @public_transaction
    def command(self, action, actor, key, target=None, payload=None):
        if not isinstance(key, str) or not key.strip() or len(key) > 200:
            raise DomainError("invalid_idempotency_key", "Требуется непустой Idempotency-Key до 200 символов.", 422)
        if action not in {"create", "start", "stop"}:
            raise DomainError("invalid_detector_action", "Неизвестная команда детектора.", 422)
        normalized = {}
        body = None
        if action == "create":
            from pydantic import ValidationError
            try:
                body = CreateDetectorRequest.model_validate(payload)
            except ValidationError:
                raise DomainError("invalid_detector", "Проверьте параметры детектора.", 422) from None
            normalized = body.model_dump(mode="json")
            # Old create receipts hashed the numeric options only. Explicit
            # defaults and omitted defaults describe the same command.
            for field, default in (("adaptation_mode", "adaptive"), ("adaptation_speed", "standard")):
                if normalized["config"][field] == default:
                    del normalized["config"][field]
            # Preserve the receipts of requests accepted before history options existed.
            for field, default in (("history_mode", "automatic"), ("evaluation_mode", "after_warmup"),
                                   ("include_empty_windows", False), ("allow_empty_incomplete", False),
                                   ("allow_warmup_gaps", False),
                                   ("history_start_utc", None), ("history_end_utc", None),
                                   ("evaluation_start_utc", None)):
                if normalized.get(field) == default:
                    normalized.pop(field, None)
            target = body.aggregate_id
        elif payload:
            raise DomainError("invalid_detector", "Команда не принимает параметры конфигурации.", 422)
        fingerprint = digest({"target": str(target), "payload": normalized})
        stored = self.repository.command(actor, action, key)
        if stored is not None:
            if stored["fingerprint"] != fingerprint:
                raise DomainError("idempotency_conflict", "Ключ уже использован для другой команды.", 409)
            self.uow.rollback()
            return self._receipt(stored)
        if body is not None:
            if self.repository.deleted_create_key(actor, key):
                raise DomainError("detector_create_key_retired",
                    "Детектор, созданный этой командой, удалён. Для нового детектора отправьте новую команду.", 409)
            target = self._create(body.aggregate_id, actor, body.name, body.config.model_dump(),
                body.accelerated, body.step_seconds, **body.model_dump(include={
                    "history_mode", "history_start_utc", "history_end_utc",
                    "evaluation_mode", "evaluation_start_utc", "include_empty_windows",
                    "allow_empty_incomplete", "allow_warmup_gaps"}))
        elif action == "start":
            self._start(target)
        else:
            self._stop(target)
        receipt = self._receipt(self.repository.receipt(actor, action, key, fingerprint, target))
        try:
            self.uow.commit()
        except Exception as error:
            # The server cannot distinguish an unacknowledged commit from rollback.
            raise DomainError("detector_command_unconfirmed", "Результат команды не подтверждён. Прочитайте карточку и повторите тот же запрос с тем же ключом.",
                503, {"outcome": "unknown", "resolution": "read_card_and_retry_same_key"}) from error
        return receipt

    @public_transaction
    def delete(self, detector_id):
        self.repository.delete(detector_id)
        try:
            self.uow.commit()
        except Exception as error:
            raise DomainError("detector_deletion_unconfirmed",
                "Результат удаления не подтверждён. Повторите удаление того же детектора.", 503,
                {"outcome": "unknown", "resolution": "retry_delete"}) from error

    @staticmethod
    def _receipt(row):
        return {"operation_id": row["id"], **{key: row[key] for key in (
            "detector_id", "action", "recorded_at", "execution_generation", "start_request_id")}}

    @public_transaction
    def public_card(self, detector_id):
        with self.uow.read_snapshot():
            return DetectorCard.model_validate(self._public_projection(self.repository.public_context(detector_id)))

    @public_transaction
    def public_history_check(self, body):
        deadline = time.monotonic() + 5
        try:
            with self.uow.read_snapshot():
                self.history.aggregates.read_budget(5000)
                context = self.repository.aggregate_context(body.aggregate_id)
                aggregate, schedule = context["aggregate"], context["schedule"]
                if aggregate["execution_mode"] != "current":
                    raise DetectionError("aggregate_time_semantics_retired")
                if aggregate["state"] != "active":
                    raise DetectionError("aggregate_inactive")
                if schedule["active_cleanup_id"]:
                    raise DomainError("detector_unavailable", REASONS["cleanup_in_progress"], 503)
                model, keys, step = self.history.settings(context, body.config.model_dump(),
                                                          body.accelerated, body.step_seconds)
                context["detector"] = {**body.model_dump(), "config": asdict(model), "feature_keys": keys,
                                       "step_seconds": step, "start_requested_at": context["now"]}
                result = self.history.diagnose(context, deadline)
        except EventTimeBudgetError as error:
            if error.factor == "operation_seconds":
                raise DomainError("detector_unavailable", REASONS["temporary_unavailable"], 503) from error
            factor = {"overlap_input_bytes": "warmup_input_bytes",
                      "candidate_windows": "warmup_windows"}.get(error.factor, error.factor)
            raise DetectionError(f"resource_budget:{factor}") from error
        except RuleError as error:
            factor = error.path if error.code == "resource_budget_exceeded" else "warmup_input_bytes"
            raise DetectionError(f"resource_budget:{factor}") from error
        quality_message = result.pop("quality_message")
        result["reason"] = public_reason(result["reason"])
        if quality_message is not None and result["reason"]["code"] == "history_quality":
            result["reason"]["message"] = quality_message
        result["evaluation_reason"] = public_reason(result["evaluation_reason"])
        for item in result["exclusions"]:
            item["reason"] = public_reason(item["reason"])
            if message := item.pop("message", None):
                item["reason"]["message"] = message
        return DetectorHistoryCheck.model_validate(result)

    @public_transaction
    def public_list(self, limit=50, offset=0, aggregate_id=None, execution_state=None, name=None):
        if type(limit) is not int or not 1 <= limit <= 100 or type(offset) is not int or not 0 <= offset <= 100000:
            raise DomainError("invalid_detector_page", "Недопустимые границы страницы.", 422)
        if execution_state is not None and execution_state not in {
            "created", "requested", "starting", "running", "stopped", "failed", "terminated"}:
            raise DomainError("invalid_detector_state", "Неизвестное состояние исполнения.", 422)
        with self.uow.read_snapshot():
            contexts, total = self.repository.public_page(limit, offset, aggregate_id, execution_state,
                                                          name.strip() if name else None)
            return DetectorPage(items=[DetectorSummary.model_validate(self._public_projection(c, summary=True))
                for c in contexts], total=total, limit=limit, offset=offset)

    @public_transaction
    def public_activity(self, detector_id, start, end, feature, before, limit, *,
                        focus_at=None, include_finding_ids=False):
        if start >= end:
            raise DomainError("invalid_activity_period", "Начало периода должно быть раньше конца.", 422)
        with self.uow.read_snapshot():
            context = self.repository.activity_context(detector_id)
            keys, names = context["feature_keys"], context["feature_names"]
            feature = feature if feature is not None else keys[0]
            if feature not in keys:
                raise DomainError("detector_feature_not_found", "Признак детектора не найден.", 422)
            unit = timedelta(seconds=context["duration_seconds"])
            anchor = context["anchor_utc"]
            first = max(0, -((anchor - start) // unit))
            last = -((anchor - end) // unit) - 1
            cursor = int(before) if before is not None else None
            if cursor is None and focus_at is not None and start <= focus_at < end:
                cursor = (focus_at - anchor) // unit + 1
            rows = self.repository.activity_rows(detector_id, keys.index(feature), first, last,
                cursor, limit) if first <= last else []
        rule_names = {item["key"]: item["name"] for item in context["aggregate_features"] or []}
        options = [{"key": key, "name": name if name and name != key else rule_names.get(key, name) or key}
                   for key, name in zip(keys, names, strict=True)]
        return DetectorActivityPage(features=options,
            feature=feature, items=[activity_window(row, feature, include_finding_ids=include_finding_ids)
                                   for row in reversed(rows[:limit])],
            next_before=str(rows[limit - 1]["index"]) if len(rows) > limit else None)

    def _public_projection(self, context, summary=False):
        d, a, s = context["detector"], context["aggregate"], context["schedule"]
        index = d["consumed_index"] + 1 if d["consumed_index"] is not None else d["evaluation_start_index"]
        scheduled = (context["next_start"] + timedelta(seconds=s["duration_seconds"])) if index is not None else None
        nominal = scheduled
        if scheduled is not None and a["execution_mode"] == "current":
            scheduled = close_deadline(scheduled, s["duration_seconds"])
        point = None
        if index is not None:
            if d["evaluation_mode"] == "legacy":
                point = self.repository.public_next_point(s["id"], index)
            else:
                point = self.repository.working_closure(s["id"], index)
                if point is not None:
                    scheduled = point["close_not_before_at"] or nominal
        code = (d["failure_code"] if d["execution_state"] == "failed" else
            "manual_stop" if d["execution_state"] == "stopped" else
            "aggregate_time_semantics_retired" if a["execution_mode"] == "retired" else
            "aggregate_deleted" if d["execution_state"] == "terminated" else
            "warmup_required" if d["execution_state"] == "created" else
            "aggregate_inactive" if a["state"] != "active" else
            "cleanup_in_progress" if s["active_cleanup_id"] else
            "aggregate_paused" if s["paused"] else None)
        if code is None and d["execution_state"] == "running":
            code = ("waiting_close_deadline" if scheduled is not None and context["now"] < scheduled else
                "working_point_gap" if d["evaluation_mode"] != "legacy" and point is None
                    and index is not None and s["next_index"] > index else
                "working_point_pending" if point is None else
                "working_point_gap" if context["next_start"] < point["start_utc"] else
                "working_point_not_completed" if point["end_utc"] > context["now"] else None)
        if code is None and d["execution_state"] in {"requested", "starting"}:
            if d["execution_state"] == "starting" and d["reason"] in WARMUP_WAITING_REASONS:
                code = d["reason"]
            elif d["evaluation_start_index"] is None:
                code = "warmup_required"

        def window(value):
            if value is None:
                return None
            if value["kind"] == "skipped":
                value = {**value, "evaluation_started_at": None, "evaluation_completed_at": None}
            reason = public_reason(value["reason"])
            if reason and value.get("feature_error"):
                issue = value["feature_error"]
                reason["message"] = f'{issue["message"]} Признак «{issue["key"]}».'
            return {**value, "reason": reason, "late": bool(value["late"]),
                    "zeroed_features": value.get("zeroed_features") or []}

        result = {"id": d["id"], "name": d["name"][:200], "aggregate_id": d["aggregate_id"],
            "aggregate_name": a["name"][:200], "aggregate_state": a["state"],
            "aggregate_semantic_basis": a["semantic_basis"], "aggregate_execution_mode": a["execution_mode"],
            "aggregate_paused": s["paused"],
            "source_id": a["source_identity"], "source_name": a["source_name"][:200],
            "created_at": d["created_at"], "execution_state": d["execution_state"], "model_state": d["state"],
            "accelerated": d["accelerated"], "accelerated_used": d["accelerated_used"],
            "reason": public_reason(code, (d["last_failure"] or {}).get("details")
                if d["execution_state"] == "failed" else None),
            "last_consumed": window(self.repository.public_result(d["id"], d["consumed_index"])),
            "last_evaluated": window(self.repository.public_result(d["id"], d["evaluated_index"])),
            "backlog": (max(0, (context["now"] - scheduled) // timedelta(seconds=s["duration_seconds"]) + 1)
                if scheduled is not None else None),
            "lag_seconds": max(0, (context["now"] - scheduled).total_seconds()) if scheduled is not None else None}
        if summary:
            return result
        model = validate_persisted_config(d["config"])
        failure = d["last_failure"]
        warmup = self.repository.public_warmup(d["active_attempt_id"]) if d["active_attempt_id"] else None
        if warmup is not None and not warmup["inputs"] and (
                d["evaluation_mode"] == "legacy" or "evaluation_start_index" not in warmup["plan"]):
            warmup = None
        first_evaluation = d["evaluation_start_index"]
        if first_evaluation is None and warmup is not None:
            first_evaluation = warmup["plan"].get("evaluation_start_index")
        if warmup is not None:
            warmup = {**warmup_summary(warmup, d), "cutoff": warmup["cutoff"],
                "step_seconds": d["step_seconds"], "required_windows": model.minimum_inputs,
                "status": warmup["status"], "reason": public_reason(warmup["reason"] or d["reason"])}
        return {**result, "config": {**d["config"], "time_decay": model.sampling_decay}, "feature_keys": d["feature_keys"],
            "feature_names": [name[:200] for name in d["feature_names"]], "anchor_utc": s["anchor_utc"],
            "duration_seconds": s["duration_seconds"], "step_seconds": d["step_seconds"],
            **{key: d[key] for key in ("revision", "execution_generation", "start_request_id", "start_requested_at",
                "execution_started_at", "stopped_at", "updated_at", "history_mode", "history_start_utc",
                "history_end_utc", "evaluation_mode", "evaluation_start_utc", "include_empty_windows",
                "allow_empty_incomplete", "allow_warmup_gaps")},
            "first_evaluation_start_utc": s["anchor_utc"] + timedelta(seconds=first_evaluation * s["duration_seconds"])
                if first_evaluation is not None else None,
            "last_failure": {"reason": public_reason(failure.get("code"), failure.get("details")),
                "at": failure["at"], "start_request_id": failure.get("start_request_id")} if failure else None,
            "warmup": warmup, "recovery": self.repository.public_recovery(d["id"]),
            "next_scheduled_at": nominal, "next_close_not_before_at": scheduled,
            "waiting_for_point": point is None if index is not None else None}

    def _execution(self, context):
        require_owner(self.owner)
        self.repository.check_owner(self.owner)
        if context["detector"]["execution_state"] not in {"starting", "running"}:
            raise DetectionError("execution_not_authorized")
        context["ownership"] = self.owner
        self.uow.rollback()
        return context

    def _lock(self, context, attempt_id=None, *, failure=False):
        self.repository.check_owner(self.owner)
        current = self.repository.lock_context(context["detector"]["id"])
        if (current["schedule"]["execution_generation"] != context["schedule"]["execution_generation"]
                or current["schedule"]["paused"] or current["schedule"]["active_cleanup_id"]):
            raise StaleCandidate("aggregate_execution_fenced")
        if (not failure and context["detector"]["execution_state"] == "running"
                and current["aggregate"]["state"] == "archived"):
            # Archive invalidates this candidate, not the existing permission.
            raise StaleCandidate("aggregate_archived_during_execution")
        if not failure:
            active(current)
        old, new = context["detector"], current["detector"]
        if (new["revision"] != old["revision"] or new["config_hash"] != old["config_hash"]
                or new["consumed_index"] != old["consumed_index"]
                or new["execution_generation"] != old["execution_generation"]
                or new["start_request_id"] != old["start_request_id"]
                or new["active_attempt_id"] != old["active_attempt_id"]
                or new["execution_state"] not in ({"requested", "starting", "running"} if failure else {"starting", "running"})
                or attempt_id is not None and new["active_attempt_id"] != attempt_id):
            raise StaleCandidate("stale_detector_candidate")
        current["ownership"] = self.owner
        return current

    def _commit_candidate(self):
        # Recheck the physical session lock at the final transaction boundary,
        # including a connection lost after flush. The coordinator row remains
        # locked until commit, serializing this save against takeover publication.
        self.repository.check_owner(self.owner)
        self.uow.commit()

    @transaction
    def start(self, detector_id):
        self._start(detector_id)
        self.uow.commit()
        return self.state(detector_id)

    def _start(self, detector_id):
        context = self.repository.lock_context(detector_id)
        if context["aggregate"]["execution_mode"] == "retired":
            raise DetectionError("aggregate_time_semantics_retired")
        if (context["aggregate"]["state"] == "deleted" or context["detector"]["state"] == "stopped"
                or context["detector"]["execution_state"] == "terminated"):
            raise DetectionError("aggregate_deleted")
        active(context)
        detector = context["detector"]
        if detector["execution_state"] not in {"requested", "starting", "running"}:
            if detector["checkpoint"] is not None and detector["execution_state"] == "stopped":
                self.repository.record_recovery(context, "manual_resume", 0)
            if detector["checkpoint"] is not None or (
                    detector["evaluation_mode"] == "legacy" and not detector.get("allow_warmup_gaps", False)):
                self.repository.control(context, "requested", new_request=True)
            else:
                self._freeze_start(context)

    def _freeze_start(self, context):
        detector = context["detector"]
        attempt_id = detector["active_attempt_id"]
        previous = self.repository.attempt(attempt_id) if attempt_id else None
        if previous and (previous["status"] == "prepared" and digest(previous["inputs"]) == previous["inputs_hash"] or
                          previous["status"] == "preparing" and detector["execution_state"] == "stopped"):
            self.repository.control(context, "requested", new_request=True, preserve_attempt=True)
            return
        now = context["now"]
        planning = {**context, "detector": {**detector, "start_requested_at": now,
            "first_start_requested_at": detector["first_start_requested_at"] or now}}
        try:
            deadline = time.monotonic() + 5
            plan = (self.history.pending_sparse_plan(planning, deadline)
                    if detector.get("allow_warmup_gaps", False)
                    else self.history.plan(planning, deadline, snapshot=False))
        except EventTimeBudgetError as error:
            raise DomainError("detector_unavailable", REASONS["temporary_unavailable"], 503) from error
        except DetectionError:
            # Keep start asynchronous. A plan that could not be pinned is
            # retried and diagnosed by the worker using this accepted time.
            attempt = None
        else:
            attempt = {"id": uuid4(), "detector_id": detector["id"],
                "cutoff": datetime.fromisoformat(plan["cutoff"]), "plan": plan,
                "inputs": [], "inputs_hash": digest([]), "status": "preparing", "reason": None, "created_at": now}
        self.repository.control(context, "requested", new_request=True, attempt=attempt)

    @transaction
    def stop(self, detector_id):
        self._stop(detector_id)
        self.uow.commit()
        return self.state(detector_id)

    def _stop(self, detector_id):
        context = self.repository.lock_context(detector_id)
        if context["detector"]["execution_state"] not in {"stopped", "terminated"}:
            self.repository.control(context, "stopped", "manual_stop")

    @transaction
    def acquire_owner(self, owner_id, backend_pid):
        owner = self.repository.acquire_owner(owner_id, backend_pid)
        self.uow.commit()
        return owner

    @transaction
    def recover(self, detector_id):
        self.repository.check_owner(self.owner)
        try:
            context = self.repository.lock_context(detector_id)
        except DetectionError as error:
            if str(error) != "detector_context_not_found":
                raise
            self.uow.rollback()
            return
        state = context["detector"]["execution_state"]
        if (state == "starting" and not context["schedule"]["paused"]
                and context["detector"]["evaluation_mode"] == "legacy"):
            self.repository.control(context, "failed", "start_interrupted")
        elif state == "running":
            self.repository.record_recovery(context, "crash_recovery", self.owner.generation)
        self._commit_candidate()

    @transaction
    def begin_start(self, detector_id):
        self.repository.check_owner(self.owner)
        context = self.repository.lock_context(detector_id)
        active(context)
        if context["detector"]["execution_state"] != "requested":
            self.uow.rollback()
            return {"state": "unchanged"}
        self.repository.control(context, "starting")
        self._commit_candidate()
        return {"state": "starting"}

    @transaction
    def resume(self, detector_id):
        context = self._execution(self.repository.read_context(detector_id))
        detector = context["detector"]
        active(context)
        if detector["checkpoint"] is None:
            raise DetectionError("checkpoint_invalid")
        self.models.restore(detector["checkpoint"], detector["config"], detector["feature_keys"], detector["rule_hash"])
        current = self._lock(context)
        self.repository.record_recovery(current, "manual_resume", self.owner.generation)
        self.repository.control(current, "running")
        self._commit_candidate()
        return {"state": "running"}

    @transaction
    def fail(self, detector_id, reason, expected=None):
        context = expected or self._execution(self.repository.read_context(detector_id))
        current = self._lock(context, failure=True)
        if current["detector"]["execution_state"] in {"requested", "starting"}:
            self.repository.control(current, "failed", reason)
        else:
            self.repository.diagnose(current, "error", reason)
        self._commit_candidate()

    @transaction
    def candidates(self, after=None, limit=100):
        result = self.repository.candidates(after, limit)
        self.uow.rollback()
        return result

    def _model_error(self, context, reason):
        """Record a failure only if this candidate still owns the same revision."""
        self.uow.rollback()
        if str(reason) == "ownership_lost":
            return
        try:
            current = self._lock(context)
        except DetectionError:
            self.uow.rollback()
            return  # Deletion or a newer success/attempt wins over this diagnostic.
        self.repository.diagnose(current, "error", reason)
        self._commit_candidate()

    @transaction
    def create(self, aggregate_id, actor, name, config=None, accelerated=False, step=None, *,
               evaluation_mode="legacy", include_empty_windows=False):
        identity = self._create(aggregate_id, actor, name, config, accelerated, step,
                                evaluation_mode=evaluation_mode, include_empty_windows=include_empty_windows)
        self.uow.commit()
        return identity

    def _create(self, aggregate_id, actor, name, config=None, accelerated=False, step=None, *,
                history_mode="automatic", history_start_utc=None, history_end_utc=None,
                evaluation_mode="legacy", evaluation_start_utc=None, include_empty_windows=False,
                allow_empty_incomplete=False, allow_warmup_gaps=False):
        context = self.repository.aggregate_context(aggregate_id, True)
        active(context)
        aggregate = context["aggregate"]
        if aggregate.get("kind", "general") != "general":
            raise DetectionError("detector_kind_mismatch")
        features = aggregate["rule"]["features"]
        config, keys, step = self.history.settings(context, config, accelerated, step)
        if not isinstance(name, str) or not name.strip() or len(name) > 200:
            raise DetectionError("invalid_detector_name")
        if evaluation_start_utc is not None and evaluation_start_utc > context["now"]:
            raise DetectionError("evaluation_in_future")
        identity = uuid4()
        model_config = asdict(config)
        self.repository.create({"id": identity, "aggregate_id": aggregate_id, "name": name,
            "created_by": actor, "created_at": context["now"], "updated_at": context["now"],
            "config": model_config, "config_hash": digest(model_config), "feature_keys": keys,
            "feature_names": [f["name"] for f in features], "rule_hash": aggregate["rule_hash"],
            "state": "waiting", "reason": "warmup_required", "revision": 0,
            "history_mode": history_mode, "history_start_utc": history_start_utc, "history_end_utc": history_end_utc,
            "evaluation_mode": evaluation_mode, "evaluation_start_utc": evaluation_start_utc,
            "accelerated": accelerated, "step_seconds": step, "accelerated_used": False,
            "include_empty_windows": include_empty_windows,
            "allow_empty_incomplete": include_empty_windows and allow_empty_incomplete,
            "allow_warmup_gaps": allow_warmup_gaps})
        return identity

    @transaction
    def worker_state(self, detector_id):
        # Dispatch only needs lifecycle metadata. The selected action reads
        # its own checkpoint or warmup inputs under the existing fences.
        with self.uow.read_snapshot():
            context = self.repository.worker_context(detector_id)
        detector, schedule = context["detector"], context["schedule"]
        index = detector["consumed_index"] + 1 if detector["consumed_index"] is not None else detector["evaluation_start_index"]
        backlog = 0
        if index is not None:
            legacy = detector["evaluation_mode"] == "legacy"
            start = unarchived_start(context, index) if legacy else window_start(schedule, index)
            duration = schedule["duration_seconds"]
            end = start + timedelta(seconds=duration)
            if context["aggregate"]["execution_mode"] == "current" and (legacy or index >= schedule["online_start_index"]):
                end = close_deadline(end, duration)
            backlog = max(0, (context["now"] - end) // timedelta(seconds=duration) + 1)
        return {**context, "diagnostics": {"backlog": backlog}}

    @transaction
    def state(self, detector_id):
        with self.uow.read_snapshot():
            context = self.repository.read_context(detector_id)
            attempt_id = context["detector"]["active_attempt_id"]
            if attempt_id is not None:
                attempt = self.repository.attempt(attempt_id)
                context["warmup"] = {**attempt, "summary": warmup_summary(attempt, context["detector"])}
            context["recovery"] = self.repository.recovery(detector_id)
            detector, schedule = context["detector"], context["schedule"]
            index = (detector["consumed_index"] + 1 if detector["consumed_index"] is not None
                     else detector["evaluation_start_index"])
            exact = detector["evaluation_mode"] != "legacy"
            start = (window_start(schedule, index) if exact else unarchived_start(context, index)) if index is not None else None
            scheduled = start + timedelta(seconds=schedule["duration_seconds"]) if start is not None else None
            nominal = scheduled
            if scheduled is not None and context["aggregate"]["execution_mode"] == "current":
                scheduled = close_deadline(scheduled, schedule["duration_seconds"])
            code = detector["failure_code"] or ("manual_stop" if detector["execution_state"] == "stopped" else
                "aggregate_deleted" if detector["execution_state"] == "terminated" else
                "warmup_required" if detector["execution_state"] == "created" else None)
            point = (self.repository.next_working_point(schedule["id"], detector["consumed_index"],
                     detector["evaluation_start_index"], exact=exact) if index is not None else None)
            if exact and index is not None:
                closure = self.repository.working_closure(schedule["id"], index)
                if closure is not None:
                    scheduled = closure["close_not_before_at"] or nominal
            if code is None and context["aggregate"]["state"] != "active":
                code = "aggregate_inactive"
            if code is None and detector["execution_state"] == "running" and point is None:
                code = "working_point_gap" if exact and index is not None and schedule["next_index"] > index else "working_point_pending"
            if code is None and detector["execution_state"] == "running" and point is not None:
                if start < point["start_utc"]:
                    code = "working_point_gap"
                elif point["end_utc"] > context["now"]:
                    code = "working_point_not_completed"
            context["diagnostics"] = {"code": code, "message": REASONS.get(code),
                "last_failure": detector["last_failure"],
                "next_scheduled_at": nominal, "next_close_not_before_at": scheduled,
                "backlog": max(0, int((context["now"] - scheduled).total_seconds()) // schedule["duration_seconds"] + 1)
                           if scheduled is not None and context["now"] >= scheduled else 0,
                "lag_seconds": max(0, (context["now"] - scheduled).total_seconds()) if scheduled else None,
                "waiting_for_point": index is not None and point is None,
                "next_point": point,
                "last_consumed": self.repository.last_result(detector_id, detector["consumed_index"]),
                "last_evaluated": self.repository.last_result(detector_id, detector["evaluated_index"])}
        return context

    @transaction
    def prepare_warmup(self, detector_id):
        deadline = time.monotonic() + 30
        context = self._execution(self.repository.read_context(detector_id))
        active(context)
        detector = context["detector"]
        if detector["checkpoint"] is not None or detector["state"] == "stopped":
            raise DetectionError("warmup_already_completed_or_stopped")
        attempt = self.repository.attempt(detector["active_attempt_id"]) if detector["active_attempt_id"] else None
        if attempt is not None and attempt["status"] == "prepared" and digest(attempt["inputs"]) == attempt["inputs_hash"]:
            self.uow.rollback()
            return {"attempt_id": attempt["id"], "state": "prepared", "inputs": len(attempt["inputs"]), "plan": attempt["plan"]}
        if detector.get("allow_warmup_gaps", False):
            return self._prepare_sparse(context, deadline)
        # An interrupted preparation within the same accepted request keeps its
        # immutable cutoff and batch identity.
        reuse = (attempt is not None and attempt["status"] == "preparing"
                 and (detector["evaluation_mode"] != "legacy" or
                      attempt["created_at"] >= detector["start_requested_at"]))
        if reuse:
            plan, attempt_id = attempt["plan"], attempt["id"]
        else:
            try:
                plan = self.history.plan(context, deadline)
            except DetectionError as error:
                current = self._lock(context)
                self.repository.diagnose(current, "waiting", str(error))
                self._commit_candidate()
                return {"state": "waiting", "reason": str(error)}
            if detector["evaluation_mode"] != "legacy":
                plan["start_request_id"] = str(detector["start_request_id"])
            attempt_id = uuid4()
            attempt = {"id": attempt_id, "detector_id": detector_id,
                "cutoff": datetime.fromisoformat(plan["cutoff"]), "plan": plan,
                "inputs": [], "inputs_hash": digest([]), "status": "preparing", "reason": None,
                "created_at": context["now"]}
        self.uow.rollback()
        self.repository.check_owner(self.owner)
        owner = self.repository.aggregate_context(context["aggregate"]["id"], True)
        active(owner)
        current = self._lock(context)
        if not reuse:
            self.history.revalidate_plan(current, plan, deadline)
            self.repository.select_attempt(current, attempt)
        self._commit_candidate()
        context = self.repository.read_context(detector_id)
        self.uow.rollback()
        # Already saved working snapshots need no new WAL materialization.
        reason, inputs = None, []
        try:
            inputs, reason = self.history.materialize(context, attempt, deadline)
        except StaleCandidate:
            raise
        except DetectionError as error:
            reason = str(error)
        except EventTimeBudgetError as error:
            factor = {"operation_seconds": "preparation_seconds", "overlap_input_bytes": "warmup_input_bytes",
                "candidate_windows": "warmup_windows"}.get(error.factor, error.factor)
            reason = "resource_budget:" + factor
        except RuleError as error:
            # This attempt was already committed before materialization. Record
            # confirmed input/budget failures against that refreshed revision.
            reason = (f"resource_budget:{error.path}"
                      if error.code == "resource_budget_exceeded" else "history_quality")
        except DBAPIError as error:
            if getattr(error.orig, "sqlstate", None) not in {"57014", "55P03"}:
                raise  # Infrastructure uncertainty is resolved by re-election.
            reason = "resource_budget:preparation_seconds"
        self.uow.rollback()
        current = self._lock(context, attempt_id)
        self.repository.save_warmup_inputs(current, attempt_id, inputs,
                                           "waiting" if reason else "prepared", reason)
        self._commit_candidate()
        return {"attempt_id": attempt_id, "state": "waiting" if reason else "prepared",
                "reason": reason, "inputs": len(inputs), "plan": plan}

    def _prepare_sparse(self, context, deadline):
        detector = context["detector"]
        plan = inputs = None
        reason = None
        try:
            with self.uow.read_snapshot():
                selected = self.history.sparse_selection(context, deadline)
            plan, inputs, reason = selected.plan, selected.inputs, selected.reason
            if reason is None:
                plan["evaluation_start_index"] = evaluation_start_index(context, plan)
                plan["start_request_id"] = str(detector["start_request_id"])
        except DetectionError as error:
            reason = str(error)
        except EventTimeBudgetError as error:
            factor = {"operation_seconds": "preparation_seconds", "overlap_input_bytes": "warmup_input_bytes"}.get(
                error.factor, error.factor)
            reason = f"resource_budget:{factor}"
        except RuleError as error:
            reason = f"resource_budget:{error.path}" if error.code == "resource_budget_exceeded" else "history_quality"
        except DBAPIError as error:
            if getattr(error.orig, "sqlstate", None) not in {"57014", "55P03"}:
                raise
            reason = "resource_budget:preparation_seconds"
        self.repository.check_owner(self.owner)
        active(self.repository.aggregate_context(context["aggregate"]["id"], True))
        current = self._lock(context)
        if reason:
            retry = reason in WARMUP_WAITING_REASONS
            if not retry or detector["state"] != "waiting" or detector["reason"] != reason:
                self.repository.diagnose(current, "waiting", reason, retry=retry)
                self._commit_candidate()
            else:
                self.uow.rollback()
            return {"state": "waiting", "reason": reason}
        self.history.revalidate_plan(current, plan, deadline)
        identity = uuid4()
        budget = OperationBudget(max(0, deadline - time.monotonic()))
        attempt = {"id": identity, "detector_id": detector["id"], "cutoff": datetime.fromisoformat(plan["cutoff"]),
                   "plan": plan, "inputs": inputs, "inputs_hash": digest(inputs, check_budget=budget.check),
                   "status": "prepared", "reason": None, "created_at": context["now"]}
        self.repository.select_attempt(current, attempt)
        self._commit_candidate()
        return {"state": "prepared", "reason": None, "attempt_id": identity, "inputs": len(inputs), "plan": plan}

    @transaction
    def warmup(self, detector_id):
        context = self._execution(self.repository.read_context(detector_id))
        active(context)
        detector = context["detector"]
        if detector["checkpoint"] is not None:
            raise DetectionError("warmup_already_completed")
        if detector["active_attempt_id"] is None:
            raise DetectionError("warmup_inputs_required")
        attempt = self.repository.attempt(detector["active_attempt_id"])
        if attempt["status"] != "prepared" or digest(attempt["inputs"]) != attempt["inputs_hash"]:
            raise DetectionError("warmup_inputs_not_prepared")
        self.uow.rollback()
        if "window_starts" in attempt["plan"]:
            budget = OperationBudget(30)
            prepared_boundary(detector, context["schedule"], attempt, budget.check)
        rows = [feature_vector(item["features"], detector["feature_keys"], item["completeness"],
                               item.get("evidence"),
                               include_empty_windows=detector.get("include_empty_windows", True),
                               allow_empty_incomplete=detector.get("allow_empty_incomplete", False))
                for item in attempt["inputs"]]
        try:
            checkpoint = self.models.warmup(detector["config"], detector["feature_keys"], detector["rule_hash"], rows)
            if checkpoint["body"]["affine"] != attempt["inputs"][0]["affine"]:
                raise DetectionError("warmup_transform_mismatch")
        except StaleCandidate:
            raise
        except ValueError as error:
            current = self._lock(context, attempt["id"])
            self.repository.diagnose(current, "waiting", str(error))
            self._commit_candidate()
            return {"state": "waiting", "reason": str(error)}
        current = self._lock(context, attempt["id"])
        self.repository.save_warmup(current, attempt["id"], checkpoint, attempt["plan"]["evaluation_start_index"])
        self._commit_candidate()
        return {"state": "ready"}

    @transaction
    def advance_one(self, detector_id):
        started = time.monotonic()
        self.transition_timings = None
        context = self._execution(self.repository.read_context(detector_id))
        detector, schedule, aggregate = context["detector"], context["schedule"], context["aggregate"]
        if detector["execution_state"] != "running":
            raise DetectionError("execution_not_authorized")
        if (aggregate["state"] != "active" or detector["state"] != "ready" or schedule["paused"]
                or schedule["active_cleanup_id"] or aggregate["execution_mode"] == "retired"):
            self.uow.rollback()
            return {"state": "waiting", "reason": "inactive_or_not_ready"}
        exact = detector["evaluation_mode"] != "legacy"
        expected = (detector["consumed_index"] + 1 if detector["consumed_index"] is not None
                    else detector["evaluation_start_index"])
        with self.uow.read_snapshot():
            self.repository.validate_working_context(context)
            point = self.repository.next_working_point(schedule["id"], detector["consumed_index"],
                                                       detector["evaluation_start_index"], exact=exact)
            closure = self.repository.working_closure(schedule["id"], expected) if exact and point is None else None
        skip_reason = None
        if closure is not None and closure["payload_state"] == "cleared":
            skip_reason = "working_point_cleared"
            point = {**closure, "id": closure["origin_point_id"], "actual_started_at": closure["snapshot_reference_at"],
                     "actual_completed_at": closure["closed_at"], "features": None}
        if point is None:
            if exact and closure is None:
                start = window_start(schedule, expected)
                end = unarchived_start(context, expected)
                if end > start:
                    last = expected + (end - start) // timedelta(seconds=schedule["duration_seconds"]) - 1
                    current = self._lock(context)
                    self.repository.save_archive_skip(current, expected, last, start, end)
                    self._commit_candidate()
                    return {"state": "skipped", "reason": "intentional_archive", "point_id": None, "finding": None}
            if exact and (closure is not None or schedule["next_index"] > expected):
                return {"state": "waiting", "reason": "working_point_gap"}
            return {"state": "waiting", "reason": "working_point_pending"}
        if point["end_utc"] > context["now"]:
            return {"state": "waiting", "reason": "working_point_not_completed"}
        # Every missing index must be covered by an intentional archived range.
        if not exact and unarchived_start(context, expected) < point["start_utc"]:
            return {"state": "waiting", "reason": "working_point_gap"}
        reason, result, finding = None, None, None
        checkpoint = detector["checkpoint"]
        model_started = time.monotonic()
        if skip_reason or point.get("calculation_status", "computed") == "uncomputed":
            # A terminal computation refusal is still a canonical window.
            # Consume it without even restoring a model or inventing a vector.
            reason = skip_reason or "execution_budget_exceeded"
            current = self._lock(context)
            lock_completed = time.monotonic()
            self.repository.save_transition(current, point, checkpoint,
                {"kind": "skipped", "reason": reason,
                 "data": {"start": point["start_utc"].isoformat(), "end": point["end_utc"].isoformat(),
                          "actual_started_at": context["now"].isoformat(),
                          "actual_completed_at": current["now"].isoformat(),
                          "features": None, "result": None}}, None)
            self._commit_candidate()
            self.transition_timings = {"read_seconds": model_started - started, "model_seconds": 0,
                "final_lock_seconds": lock_completed - model_started,
                "commit_seconds": time.monotonic() - lock_completed}
            return {"state": "skipped", "reason": reason, "point_id": point["id"], "finding": None}
        try:
            values = feature_vector(point["features"], detector["feature_keys"], point["completeness"],
                                    point["evidence_refs"],
                                    include_empty_windows=detector.get("include_empty_windows", True),
                                    allow_empty_incomplete=detector.get("allow_empty_incomplete", False))
            # Always restore a fresh model; never reuse a process-mutated instance.
            model = self.models.restore(checkpoint, detector["config"], detector["feature_keys"], detector["rule_hash"])
            result = model.process(values)
            if detector["config"].get("adaptation_mode") != "fixed":
                checkpoint = model.checkpoint(str(point["id"]))
            zeroed_features = [item["key"] for item in point["features"] if no_values_default(item)]
            if result["grade"] > 0:
                finding = {**result, "exact_values": values, "feature_keys": detector["feature_keys"],
                    "feature_names": detector["feature_names"], "zeroed_features": zeroed_features,
                    "detector_name": detector["name"],
                    "aggregate_name": aggregate["name"], "source_name": aggregate["source_name"],
                    "source_id": str(aggregate["source_identity"]), "rule_hash": detector["rule_hash"],
                    "start": point["start_utc"].isoformat(), "end": point["end_utc"].isoformat(),
                    "event_time_min": point["event_time_min"].isoformat() if point["event_time_min"] else None,
                    "event_time_max": point["event_time_max"].isoformat() if point["event_time_max"] else None,
                    "event_count": point["event_count"],
                    "event_range_reason": ("empty_window" if point["event_count"] == 0 else
                        "unavailable" if point["event_time_min"] is None or point["event_time_max"] is None else None),
                    "accelerated_used": detector["accelerated_used"], "origin": point["evidence_refs"].get("origin", "online"),
                    "origin_point_id": str(point["id"]), "window_index": point["window_index"],
                    "time_basis": point["time_basis"], "model_config": detector["config"],
                    "aggregate_rule": aggregate["rule"],
                    "quality": {"completeness": point["completeness"], "reason": point["completeness_reason"],
                        "snapshot": point["evidence_refs"]},
                    "aggregation_started_at": point["actual_started_at"].isoformat(),
                    "aggregation_completed_at": point["actual_completed_at"].isoformat()}
        except ValueError as error:
            from ...detection.numeric import NumericQualityError
            if (isinstance(error, NumericQualityError)
                    or str(error).startswith(("coverage:", "feature_", "duplicate_feature"))
                    or str(error) == "empty_window_excluded"):
                reason = str(error)
            else:
                self._model_error(context, error)
                raise
        model_completed = time.monotonic()
        current = self._lock(context)
        lock_completed = time.monotonic()
        self.repository.save_transition(current, point, checkpoint,
            {"kind": "skipped" if reason else "evaluated", "reason": reason,
             "data": {"start": point["start_utc"].isoformat(), "end": point["end_utc"].isoformat(),
                      "actual_started_at": context["now"].isoformat(),
                      "actual_completed_at": current["now"].isoformat(),
                      "features": point["features"], "result": result,
                      "feature_error": feature_error_info(reason, point["features"]),
                      "zeroed_features": zeroed_features if reason is None else [],
                      "completeness_reason": point["completeness_reason"]
                          if point["completeness"] != "complete" else None}}, finding)
        self._commit_candidate()
        self.transition_timings = {"read_seconds": model_started - started,
            "model_seconds": model_completed - model_started,
            "final_lock_seconds": lock_completed - model_completed,
            "commit_seconds": time.monotonic() - lock_completed}
        transport = getattr(self.models, "transport", None)
        if reason is None and transport is not None:
            self.transition_timings["runtime"] = transport.last_timings
        return {"state": "skipped" if reason else "evaluated", "reason": reason,
                "point_id": point["id"], "finding": finding}
