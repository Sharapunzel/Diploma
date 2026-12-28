"""Candidate calculation outside locks; final CAS under the aggregate mutex."""

import time
from dataclasses import asdict
from datetime import datetime, timedelta
from functools import wraps
from uuid import uuid4

from sqlalchemy.exc import DBAPIError

from ...aggregation.event_time import EventTimeBudgetError, OperationBudget
from ...aggregation.rules import RuleError
from ...core.errors import DomainError
from ...detection import replay
from ...detection.activity import activity_window
from ...detection.contracts import (
    DetectionError,
    ModelFactory,
    StaleCandidate,
    digest,
    feature_vector,
    model_config_from_options,
    no_values_default,
    validate_persisted_config,
)
from ...detection.entity import EntityConfig, EntityPoint, EntityState, advance_entity, time_of_day
from ...detection.execution import (
    REASONS,
    feature_error_info,
    reason_details,
    require_owner,
    safe_reason,
)
from ...detection.history import WARMUP_WAITING_REASONS, evaluation_start_index, warmup_summary
from ...detection.numeric import NumericQualityError
from ...detection.protection import prepared_boundary
from ...detection.replay import verify_head
from ...detection.timing import historical_index, next_detector_index, queue_timing, window_start
from ...repositories.protocols import UnitOfWork
from ...repositories.protocols.detectors import DetectorRepository
from ...schemas.detectors import (
    CreateDetectorRequest,
    DetectorActivityPage,
    DetectorCard,
    DetectorHistoryCheck,
    DetectorPage,
    DetectorSummary,
    EntityStatusPage,
)
from .entity_detector_history import EntityDetectorHistoryService


def transaction(method):
    @wraps(method)
    def run(self, *args, **kwargs):
        try:
            return method(self, *args, **kwargs)
        except Exception:
            try:
                self.uow.rollback()
            finally:
                self._finish_model(False)
            raise
    return run


def active(context, *, creating=False):
    if context["aggregate"].get("execution_mode") == "retired":
        raise DetectionError("aggregate_time_semantics_retired")
    if context["schedule"].get("active_cleanup_id"):
        raise DetectionError("cleanup_in_progress")
    if context["schedule"].get("paused"):
        raise StaleCandidate("aggregate_paused")
    if context["aggregate"]["state"] != "active":
        raise DetectionError("aggregate_inactive")
    if not creating and context["schedule"].get("started") is False:
        raise DetectionError("aggregate_not_started")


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
            if code in {"aggregate_not_started", "aggregate_inactive", "aggregate_deleted", "aggregate_time_semantics_retired", "cleanup_in_progress", "detector_kind_mismatch"}:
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


def missing_reason(context, index):
    if historical_index(context, index):
        return "history_tail_pending"
    if context["detector"]["evaluation_mode"] != "legacy" and context["schedule"]["next_index"] > index:
        return "working_point_gap"
    return "working_point_pending"


def entity_keys(features, include_time_of_day):
    keys, names = [], []
    for feature in features:
        keys.extend((f'entity:current:{feature["key"]}', f'entity:initial:{feature["key"]}'))
        names.extend((f'{feature["name"]} · текущая норма', f'{feature["name"]} · начальная норма'))
    if include_time_of_day:
        keys.extend(("entity:time:sin:q6_v1", "entity:time:cos:q6_v1"))
        names.extend(("Время суток · sin", "Время суток · cos"))
    return keys, names


def entity_settings(context, config, accelerated, step, history_k, include_time_of_day):
    aggregate, schedule = context["aggregate"], context["schedule"]
    if aggregate["source_type"] != "kafka" or aggregate.get("kind") != "entity":
        raise DetectionError("detector_kind_mismatch")
    duration = schedule["duration_seconds"]
    if include_time_of_day and duration >= 21600:
        raise DetectionError("time_of_day_window_too_long")
    if type(history_k) is not int or not 1 <= history_k < 4096:
        raise DetectionError("resource_budget:entity_history_k")
    if type(accelerated) is not bool:
        raise DetectionError("invalid_warmup_mode")
    step = step if accelerated else duration
    if type(step) is not int or not 0 < step <= duration:
        raise DetectionError("invalid_warmup_step")
    features = aggregate["rule"]["features"]
    keys, names = entity_keys(features, include_time_of_day)
    model = model_config_from_options({"dimensions": len(keys)} | (config or {}))
    if model.dimensions != len(keys) or len(set(keys)) != len(keys):
        raise DetectionError("feature_order_or_dimension")
    EntityConfig(k=history_k, feature_keys=tuple(feature["key"] for feature in features),
        model_config=model, include_time_of_day=include_time_of_day,
        timezone_name=aggregate["timezone"], window_seconds=duration)
    if accelerated and 1 + (7 * duration + step - 1) // step > 4096:
        raise DetectionError("resource_budget:warmup_windows")
    return model, keys, names, step


def detector_warmup_summary(attempt, detector):
    if detector.get("kind") != "entity":
        return warmup_summary(attempt, detector)
    plan = attempt["plan"]
    selected = plan.get("selected_inputs", len(attempt["inputs"]))
    materialized = len({item["start"] for item in attempt["inputs"]})
    return {"planned_windows": plan["count"], "materialized_windows": materialized,
        "feature_valid_windows": materialized, "eligible_windows": materialized,
        "ineligible_windows": max(0, plan["count"] - materialized),
        "materialized_coverage_seconds": float(plan.get("coverage_seconds", 0)),
        "eligible_coverage_seconds": float(plan.get("coverage_seconds", 0)),
        "warnings": [], "zeroed_windows": sum(bool(item.get("zeroed_features"))
            for item in attempt["inputs"]), "readiness": detector["state"],
        "reason": detector["reason"], "selected_inputs": selected}


class DetectorService:
    def __init__(self, repository: DetectorRepository, history, windows, capture,
                 uow: UnitOfWork, models: ModelFactory, owner=None):
        self.repository, self.history, self.windows = repository, history, windows
        self.capture, self.uow, self.models = capture, uow, models
        self.owner = owner
        self.transition_timings = None
        self._pending_model = None

    def _entity_planner(self):
        return EntityDetectorHistoryService(self.repository, self.history, self.uow)

    def _entity_history_check(self, context, deadline, body):
        return self._entity_planner().plan(context, deadline,
            search=body.entity_search, limit=body.entity_limit,
            offset=body.entity_offset)["history_check"]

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
            normalized = body.model_dump(mode="json", exclude={
                "entity_search", "entity_limit", "entity_offset"})
            # Old create receipts hashed the numeric options only. Explicit
            # defaults and omitted defaults describe the same command.
            for field, default in (("adaptation_mode", "adaptive"), ("adaptation_speed", "standard")):
                if normalized["config"][field] == default:
                    del normalized["config"][field]
            # Preserve the receipts of requests accepted before history options existed.
            for field, default in (("history_mode", "automatic"), ("evaluation_mode", "after_warmup"),
                                   ("include_empty_windows", False), ("allow_empty_incomplete", False),
                                   ("allow_warmup_gaps", False),
                                   ("kind", "general"), ("history_k", None),
                                   ("include_time_of_day", False),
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
                    "allow_empty_incomplete", "allow_warmup_gaps", "kind",
                    "history_k", "include_time_of_day"}))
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
            context = self.repository.public_context(detector_id)
            result = self._public_projection(context)
            if context["detector"].get("kind") == "entity":
                result["entity_history"] = self._entity_public_summary(context, None, 20, 0)
            return DetectorCard.model_validate(result)

    @public_transaction
    def public_entities(self, detector_id, search=None, limit=20, offset=0, sort="share", direction="desc"):
        with self.uow.read_snapshot():
            context = self.repository.public_context(detector_id)
            if context["detector"].get("kind") != "entity":
                raise DetectionError("detector_kind_mismatch")
            return EntityStatusPage.model_validate(
                self._entity_public_summary(context, search, limit, offset, sort, direction)["page"])

    def _entity_public_summary(self, context, search, limit, offset, sort="share", direction="desc"):
        detector, aggregate, schedule = context["detector"], context["aggregate"], context["schedule"]
        attempt = (self.repository.public_warmup(detector["active_attempt_id"])
                   if detector["active_attempt_id"] else None)
        plan = attempt["plan"] if attempt else {}
        initial_statuses = {item["entity_key"]: item for item in plan.get("entity_statuses", [])}
        selections = {item["entity_key"]: item for item in plan.get("entity_selection", [])}
        summary = plan.get("entity_summary") or {}
        # The denominator of the training share is common to the entire detector.
        field = "selected" if sort == "share" else sort
        order = {key: int(entry.get(field, 0)) for key, entry in
                 (initial_statuses if field == "n" else {**initial_statuses, **selections}).items()}
        rows, total = self.repository.entity_states_page(detector["id"], search, limit, offset,
            order=order, history=field == "n", descending=direction == "desc")

        def phase_spans(selection, details, field, indices_field):
            if field in details:
                return details[field]
            starts = plan.get("window_starts", [])
            duration = timedelta(seconds=schedule["duration_seconds"])
            return [{"start_utc": (start := datetime.fromisoformat(starts[index])),
                     "end_utc": start + duration}
                    for index in selection.get(indices_field, []) if 0 <= index < len(starts)]

        model = model_config_from_options(detector["config"])
        config = EntityConfig(k=detector["history_k"],
            feature_keys=tuple(feature["key"] for feature in aggregate["rule"]["features"]),
            model_config=model, allow_gaps=detector["allow_warmup_gaps"],
            include_time_of_day=detector["include_time_of_day"],
            timezone_name=aggregate["timezone"], window_seconds=schedule["duration_seconds"])
        items = []
        for row in rows:
            key = row["entity_key"]
            saved = EntityState.from_dict(row["state"], config) if row["state"] else None
            previous = initial_statuses.get(key, {})
            selection = selections.get(key, previous)
            last = row.get("last_outcome") or {}
            outcome = last.get("outcome") or {}
            data = outcome.get("data") or {}
            evaluation = data.get("result") or {}
            original = data.get("original_values") or []
            prepared = data.get("prepared_input") or []
            initial = {}
            current = {}
            # The outcome explains the last score; the saved state already
            # includes that point and supplies the norm active for the next one.
            evaluation_current = data.get("current_norm_before") or data.get("current_norm") or {}
            if saved is not None:
                if saved.initial is not None:
                    initial = {"median": [str(x) for x in saved.initial.median],
                               "mad": [str(x) for x in saved.initial.mad],
                               "scale": [str(x) for x in saved.initial.scale]}
                latest = saved.current_norm(config)
                if latest is not None:
                    current = {"median": [str(x) for x in latest.median],
                               "mad": [str(x) for x in latest.mad],
                               "scale": [str(x) for x in latest.scale],
                               "period_start_utc": latest.window_start,
                               "period_end_utc": latest.window_end,
                               "quality_reasons": list(latest.quality_reasons)}

            norms = []
            for i, feature in enumerate(aggregate["rule"]["features"]):
                def at(obj, field, i=i):
                    values = obj.get(field) or []
                    return str(values[i]) if i < len(values) else None
                # Warmup/model status and quality accumulated across K samples
                # do not describe the quality of the latest source fact.
                quality = outcome.get("reason") if not original else None
                if original:
                    if feature["key"] in data.get("zeroed_features", []):
                        quality = "no_values"
                    else:
                        completeness = (last.get("window") or {}).get("completeness")
                        if completeness and completeness != "complete":
                            quality = data.get("completeness_reason") or f"coverage:{completeness}"
                norms.append({"feature_key": feature["key"], "feature_name": feature["name"],
                    "actual": str(original[i]) if i < len(original) else None,
                    "initial_median": at(initial, "median"), "initial_mad": at(initial, "mad"),
                    "initial_scale": at(initial, "scale"), "current_median": at(current, "median"),
                    "current_mad": at(current, "mad"), "current_scale": at(current, "scale"),
                    "evaluation_current_median": at(evaluation_current, "median"),
                    "evaluation_current_mad": at(evaluation_current, "mad"),
                    "evaluation_current_scale": at(evaluation_current, "scale"),
                    "deviation_current": str(prepared[2*i]) if 2*i < len(prepared) else None,
                    "deviation_initial": str(prepared[2*i+1]) if 2*i+1 < len(prepared) else None,
                    "quality": quality,
                    "period_start_utc": current.get("period_start_utc"),
                    "period_end_utc": current.get("period_end_utc"),
                    "evaluation_period_start_utc": evaluation_current.get("period_start_utc"),
                    "evaluation_period_end_utc": evaluation_current.get("period_end_utc")})
            selected = int(selection.get("selected", 0))
            candidates = int(selection.get("candidates", 0))
            status = ("ready" if saved.initial is not None else "learning") if saved else (
                selection.get("status") or "learning")
            items.append({"entity_key": key, "value_type": row["value_type"],
                "value_json": row["value_json"], "n": saved.progress if saved else int(previous.get("n", 0)),
                "k": detector["history_k"], "candidates": candidates, "selected": selected,
                "share": (float(selected / summary["selected_inputs"])
                          if summary.get("selected_inputs") else 0),
                "status": status, "reason": selection.get("reason"),
                "learning_windows": phase_spans(selection, previous, "learning_windows", "learning_indices"),
                "candidate_windows": phase_spans(selection, previous, "candidate_windows", "candidate_indices"),
                "selected_windows": phase_spans(selection, previous, "selected_windows", "selected_indices"),
                "norms": norms, "time_coordinates": data.get("time_coordinates") or
                previous.get("time_coordinates"),
                "prepared_input": data.get("prepared_input"),
                "ml_input": evaluation.get("ml_input"),
                "score": evaluation.get("score"), "grade": evaluation.get("grade"),
                "confidence": evaluation.get("confidence"),
                "last_outcome_kind": outcome.get("kind"),
                "last_outcome_reason": outcome.get("reason")})
        return {"k": detector["history_k"], "required_inputs": model.minimum_inputs,
            "selected_inputs": int(summary.get("selected_inputs", len(attempt["inputs"]) if attempt else 0)),
            "candidate_inputs": int(summary.get("candidate_inputs", 0)),
            "prepared_entities": int(summary.get("prepared_entities", 0)),
            "observed_entities": int(summary.get("observed_entities", total)),
            "actual_end_utc": summary.get("actual_end_utc"),
            "coverage_seconds": float(summary.get("coverage_seconds", 0)),
            "local_hours": summary.get("local_hours", []), "cohort": summary.get("cohort", []),
            "cohort_truncated": bool(summary.get("cohort_truncated", False)),
            "page": {"total": total, "limit": limit, "offset": offset, "items": items}}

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
                if schedule.get("started") is False:
                    raise DetectionError("aggregate_not_started")
                if body.kind == "entity":
                    model, keys, names, step = entity_settings(context, body.config.model_dump(),
                        body.accelerated, body.step_seconds, body.history_k, body.include_time_of_day)
                else:
                    if aggregate.get("kind", "general") != "general":
                        raise DetectionError("detector_kind_mismatch")
                    model, keys, step = self.history.settings(context, body.config.model_dump(),
                                                              body.accelerated, body.step_seconds)
                    names = [feature.get("name") or feature["key"]
                             for feature in aggregate["rule"]["features"]]
                context["detector"] = {**body.model_dump(), "config": asdict(model), "feature_keys": keys,
                                       "feature_names": names, "step_seconds": step,
                                       "start_requested_at": context["now"]}
                result = (self._entity_history_check(context, deadline, body)
                          if body.kind == "entity" else self.history.diagnose(context, deadline))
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
    def public_list(self, limit=50, offset=0, aggregate_id=None, execution_state=None, name=None, kind=None):
        if type(limit) is not int or not 1 <= limit <= 100 or type(offset) is not int or not 0 <= offset <= 100000:
            raise DomainError("invalid_detector_page", "Недопустимые границы страницы.", 422)
        if execution_state is not None and execution_state not in {
            "created", "requested", "starting", "running", "stopped", "failed", "terminated"}:
            raise DomainError("invalid_detector_state", "Неизвестное состояние исполнения.", 422)
        with self.uow.read_snapshot():
            contexts, total = self.repository.public_page(limit, offset, aggregate_id, execution_state,
                                                          name.strip() if name else None, kind)
            return DetectorPage(items=[DetectorSummary.model_validate(self._public_projection(c, summary=True))
                for c in contexts], total=total, limit=limit, offset=offset)

    @public_transaction
    def public_activity(self, detector_id, start, end, feature, before, limit, *,
                        entity_key=None, focus_at=None, include_finding_ids=False):
        if start >= end:
            raise DomainError("invalid_activity_period", "Начало периода должно быть раньше конца.", 422)
        with self.uow.read_snapshot():
            context = self.repository.activity_context(detector_id)
            if (context["kind"] == "entity") != bool(entity_key):
                raise DomainError("invalid_activity_entity", "Проверьте выбор сущности детектора.", 422)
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
                cursor, limit, entity_key) if first <= last else []
        rule_names = {item["key"]: item["name"] for item in context["aggregate_features"] or []}
        options = [{"key": key, "name": name if name and name != key else rule_names.get(key, name) or key}
                   for key, name in zip(keys, names, strict=True)]
        return DetectorActivityPage(features=options,
            feature=feature, items=[activity_window(row, feature, include_finding_ids=include_finding_ids)
                                   for row in reversed(rows[:limit])],
            next_before=str(rows[limit - 1]["index"]) if len(rows) > limit else None)

    def _public_projection(self, context, summary=False):
        d, a, s = context["detector"], context["aggregate"], context["schedule"]
        index = next_detector_index(d)
        point = None
        legacy = d["evaluation_mode"] == "legacy"
        if index is not None:
            point = (self.repository.public_next_point(s["id"], index) if legacy
                     else self.repository.working_closure(s["id"], index))
        nominal, scheduled, backlog, lag = queue_timing(context, index, context["next_start"],
                                                       None if legacy else point)
        code = (d["failure_code"] if d["execution_state"] == "failed" else
            "manual_stop" if d["execution_state"] == "stopped" else
            "aggregate_time_semantics_retired" if a["execution_mode"] == "retired" else
            "aggregate_deleted" if d["execution_state"] == "terminated" else
            "aggregate_not_started" if not s["started"] else
            "warmup_required" if d["execution_state"] == "created" else
            "aggregate_inactive" if a["state"] != "active" else
            "cleanup_in_progress" if s["active_cleanup_id"] else
            "aggregate_paused" if s["paused"] else None)
        if code is None and d["execution_state"] == "running":
            code = ("waiting_close_deadline" if scheduled is not None and context["now"] < scheduled else
                missing_reason(context, index) if point is None and index is not None else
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

        result = {"id": d["id"], "kind": d.get("kind", "general"),
            "name": d["name"][:200], "aggregate_id": d["aggregate_id"],
            "aggregate_name": a["name"][:200], "aggregate_state": a["state"],
            "aggregate_semantic_basis": a["semantic_basis"], "aggregate_execution_mode": a["execution_mode"],
            "aggregate_paused": s["paused"], "aggregate_started": s["started"],
            "source_id": a["source_identity"], "source_name": a["source_name"][:200],
            "created_at": d["created_at"], "execution_state": d["execution_state"], "model_state": d["state"],
            "accelerated": d["accelerated"], "accelerated_used": d["accelerated_used"],
            "reason": public_reason(code, (d["last_failure"] or {}).get("details")
                if d["execution_state"] == "failed" else None),
            "last_consumed": window(self.repository.public_result(d["id"], d["consumed_index"])),
            "last_evaluated": window(self.repository.public_result(d["id"], d["evaluated_index"], evaluated=True)),
            "backlog": backlog, "lag_seconds": lag}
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
            warmup = {**detector_warmup_summary(warmup, d), "cutoff": warmup["cutoff"],
                "step_seconds": d["step_seconds"], "required_windows": model.minimum_inputs,
                "status": warmup["status"], "reason": public_reason(warmup["reason"] or d["reason"])}
        return {**result, "config": {**d["config"], "time_decay": model.sampling_decay}, "feature_keys": d["feature_keys"],
            "feature_names": [name[:200] for name in d["feature_names"]], "anchor_utc": s["anchor_utc"],
            "history_k": d.get("history_k"), "include_time_of_day": d.get("include_time_of_day", False),
            "entity_field": a.get("entity_field"), "timezone": a.get("timezone"),
            "entity_history": None,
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
        identity = context["detector"]["id"]
        if isinstance(context["detector"].get("checkpoint"), replay.CheckpointRef):
            current = self.repository.lock_context(identity, working=True)
        else:
            current = self.repository.lock_context(identity)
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
                or any(k in old and old[k] != new.get(k) for k in (
                    "config", "feature_keys", "rule_hash", "evaluated_index", "evaluation_start_index"))
                or "checkpoint" in old and replay.checksum_of(old["checkpoint"]) != replay.checksum_of(new.get("checkpoint"))
                or new["consumed_index"] != old["consumed_index"]
                or new.get("consumed_entity_key") != old.get("consumed_entity_key")
                or new["execution_generation"] != old["execution_generation"]
                or new["start_request_id"] != old["start_request_id"]
                or new["active_attempt_id"] != old["active_attempt_id"]
                or new["execution_state"] not in ({"requested", "starting", "running"} if failure else {"starting", "running"})
                or attempt_id is not None and new["active_attempt_id"] != attempt_id):
            raise StaleCandidate("stale_detector_candidate")
        current["ownership"] = self.owner
        current["replay_checksum"] = context.get("replay_checksum")
        return current

    def _commit_candidate(self):
        # Recheck the physical session lock at the final transaction boundary,
        # including a connection lost after flush. The coordinator row remains
        # locked until commit, serializing this save against takeover publication.
        self.repository.check_owner(self.owner)
        self.uow.commit()
        self._finish_model(True)

    def _finish_model(self, committed):
        if self._pending_model is not None:
            model, self._pending_model = self._pending_model, None
            self._model_timings = model.transport.last_timings
            model.finish(committed)

    def _candidate(self, context, point, entity_key=None):
        detector = context["detector"]
        model = self.models.restore(detector["checkpoint"], detector["config"],
                                    detector["feature_keys"], detector["rule_hash"])
        if hasattr(model, "track"):
            model.track(detector, self.owner, context["schedule"]["execution_generation"], point, entity_key)
            if model.tracked:
                model.tracked["full"] = (context["evaluations"] + 1) % replay.SNAPSHOT_INTERVAL == 0
                model.load = lambda expected: self._load_model(context, expected)
            self._pending_model = model
        return model

    def _load_model(self, context, expected=None):
        detector = context["detector"]
        with self.uow.read_snapshot():
            self.repository.validate_working_context(context)
            head = self.repository.replay_head(detector["id"])
            verify_head(head, detector)
            checksum = head.checksum
            if "replay_checksum" in context and context["replay_checksum"] != checksum:
                raise StaleCandidate("stale_detector_candidate")
            plan = self.repository.replay_plan(detector, head)
        self.models.recover(detector, plan, expected=expected)
        self.repository.check_owner(self.owner)
        self.repository.validate_working_context(context)
        head = self.repository.replay_head(detector["id"])
        if head is None or head.checksum != checksum:
            raise StaleCandidate("stale_detector_candidate")
        self.uow.rollback()

    def _commit_transition(self, current):
        self._commit_candidate()
        if "skip_target" in current and hasattr(self.models, "skip"):
            self.models.skip(current, *current["skip_target"])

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
        if detector.get("kind") == "entity":
            # The worker pins a complete, revalidated two-phase plan before
            # training. Until then retention protects the unplanned history.
            self.repository.control(context, "requested", new_request=True)
            return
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
            # The coordinator, schedule and detector are already locked. Fixed
            # scores and skips never request an adaptive cache fill, so prove
            # the entire persisted path here, once per takeover, without RPC.
            detector = context["detector"]
            head = self.repository.replay_head(detector_id, lock=True)
            try:
                verify_head(head, detector)
                self.repository.replay_plan(detector, head)
            except StaleCandidate:
                raise
            except DetectionError as error:
                context["ownership"] = self.owner
                self.repository.diagnose(context, "error", error)
            else:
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
        if hasattr(self.models, "recover"):
            self._load_model(context)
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
        self._finish_model(False)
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
                allow_empty_incomplete=False, allow_warmup_gaps=False, kind="general",
                history_k=None, include_time_of_day=False):
        context = self.repository.aggregate_context(aggregate_id, True)
        active(context, creating=True)
        aggregate = context["aggregate"]
        if kind != aggregate.get("kind", "general"):
            raise DetectionError("detector_kind_mismatch")
        features = aggregate["rule"]["features"]
        if kind == "entity":
            if include_empty_windows or allow_empty_incomplete:
                raise DetectionError("detector_kind_mismatch")
            config, keys, names, step = entity_settings(context, config, accelerated, step,
                history_k, include_time_of_day)
        else:
            config, keys, step = self.history.settings(context, config, accelerated, step)
            names = [f["name"] for f in features]
        if not isinstance(name, str) or not name.strip() or len(name) > 200:
            raise DetectionError("invalid_detector_name")
        if evaluation_start_utc is not None and evaluation_start_utc > context["now"]:
            raise DetectionError("evaluation_in_future")
        identity = uuid4()
        model_config = asdict(config)
        self.repository.create({"id": identity, "aggregate_id": aggregate_id, "name": name,
            "created_by": actor, "created_at": context["now"], "updated_at": context["now"],
            "config": model_config, "config_hash": digest(model_config), "feature_keys": keys,
            "feature_names": names, "rule_hash": aggregate["rule_hash"],
            "kind": kind, "history_k": history_k, "include_time_of_day": include_time_of_day,
            "time_encoding_version": "quadrant_half_even_1e-6_v1" if include_time_of_day else None,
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
        with self.uow.read_snapshot():
            context = self.repository.worker_context(detector_id)
        return self._dispatch_state(context)

    @transaction
    def dispatch(self, after, limit):
        # One statement, one snapshot. This is only an advisory selection:
        # the chosen action reads and authorizes its own input from scratch.
        started = time.monotonic()
        contexts = self.repository.worker_page(after, limit)
        self.uow.rollback()
        page = [self._dispatch_state(context) for context in contexts]
        if page:
            page[0]["selection_seconds"] = time.monotonic() - started
        return page

    @staticmethod
    def _dispatch_state(context):
        detector, schedule = context["detector"], context["schedule"]
        index = next_detector_index(detector)
        exact = detector["evaluation_mode"] != "legacy"
        start = (window_start(schedule, index) if exact else unarchived_start(context, index)) if index is not None else None
        closure = context.get("closure") if exact else None
        _, _, backlog, _ = queue_timing(context, index, start, closure)
        # The next sweep will read this again. Never infer absence across
        # a historical tail, a cleared closure, or an intentional range.
        idle = (exact and index is not None and detector["execution_state"] == "running"
                and detector["state"] == "ready" and detector["kind"] == "general"
                and context["aggregate"]["execution_mode"] == "current"
                and not historical_index(context, index) and closure is None
                and not context["point_without_closure"] and not context["aggregate"]["skipped_ranges"])
        return {**context, "diagnostics": {"backlog": backlog or 0, "waiting_for_point": idle}}

    @transaction
    def state(self, detector_id):
        plan = None
        with self.uow.read_snapshot():
            context = self.repository.read_context(detector_id)
            attempt_id = context["detector"]["active_attempt_id"]
            if attempt_id is not None:
                attempt = self.repository.attempt(attempt_id)
                context["warmup"] = {**attempt, "summary": detector_warmup_summary(attempt, context["detector"])}
            context["recovery"] = self.repository.recovery(detector_id)
            detector, schedule = context["detector"], context["schedule"]
            index = next_detector_index(detector)
            exact = detector["evaluation_mode"] != "legacy"
            start = (window_start(schedule, index) if exact else unarchived_start(context, index)) if index is not None else None
            closure = self.repository.working_closure(schedule["id"], index) if exact and index is not None else None
            nominal, scheduled, backlog, lag = queue_timing(context, index, start, closure)
            code = detector["failure_code"] or ("manual_stop" if detector["execution_state"] == "stopped" else
                "aggregate_deleted" if detector["execution_state"] == "terminated" else
                "warmup_required" if detector["execution_state"] == "created" else None)
            point = (self.repository.entity_window(schedule["id"], index)
                     if index is not None and detector.get("kind") == "entity" else
                     self.repository.next_working_point(schedule["id"], detector["consumed_index"],
                         detector["evaluation_start_index"], exact=exact)
                     if index is not None else None)
            if not schedule["started"] and detector["execution_state"] == "created":
                code = "aggregate_not_started"
            if code is None and context["aggregate"]["state"] != "active":
                code = "aggregate_inactive"
            if code is None and detector["execution_state"] == "running":
                if scheduled is not None and context["now"] < scheduled:
                    code = "waiting_close_deadline"
                elif point is None:
                    code = missing_reason(context, index) if index is not None else "working_point_pending"
                elif start < point["start_utc"]:
                    code = "working_point_gap"
                elif point["end_utc"] > context["now"]:
                    code = "working_point_not_completed"
            context["diagnostics"] = {"code": code, "message": REASONS.get(code),
                "last_failure": detector["last_failure"],
                "next_scheduled_at": nominal, "next_close_not_before_at": scheduled,
                "backlog": backlog or 0, "lag_seconds": lag,
                "waiting_for_point": index is not None and point is None,
                "next_point": point,
                "last_consumed": self.repository.last_result(detector_id, detector["consumed_index"]),
                "last_evaluated": self.repository.last_result(detector_id, detector["evaluated_index"], evaluated=True)}
            if (detector["state"] == "ready" and detector["checkpoint"] is not None
                    and detector["config"].get("adaptation_mode") != "fixed"
                    and getattr(self.models, "transport", None) is not None):
                head = self.repository.replay_head(detector_id)
                if head and head.sequence != head.snapshot_sequence:
                    plan = self.repository.replay_plan(detector, head)
        if plan and plan[1]:
            detector["checkpoint"] = self.models.recover(detector, plan)
        return context

    @transaction
    def prepare_warmup(self, detector_id):
        deadline = time.monotonic() + 30
        context = self._execution(self.repository.read_context(detector_id))
        if context["detector"].get("kind") == "entity":
            return self._prepare_entity_warmup(detector_id, context, deadline)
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

    def _prepare_entity_warmup(self, detector_id, context, deadline):
        active(context)
        detector = context["detector"]
        if detector["checkpoint"] is not None or detector["state"] == "stopped":
            raise DetectionError("warmup_already_completed_or_stopped")
        if detector["active_attempt_id"] is not None:
            attempt = self.repository.attempt(detector["active_attempt_id"])
            if attempt["status"] == "prepared" and digest(attempt["inputs"]) == attempt["inputs_hash"]:
                self.uow.rollback()
                return {"state": "prepared", "attempt_id": attempt["id"],
                        "inputs": len(attempt["inputs"]), "plan": attempt["plan"]}
        try:
            with self.uow.read_snapshot():
                selected = self._entity_planner().plan(context, deadline)
        except StaleCandidate:
            raise
        except DetectionError as error:
            selected = {"reason": str(error)}
        except (EventTimeBudgetError, RuleError) as error:
            factor = getattr(error, "factor", None) or getattr(error, "path", None) or "preparation_seconds"
            selected = {"reason": f"resource_budget:{factor}"}
        reason = selected["reason"]
        self.uow.rollback()
        self.repository.check_owner(self.owner)
        active(self.repository.aggregate_context(context["aggregate"]["id"], True))
        current = self._lock(context)
        if reason:
            retry = reason in WARMUP_WAITING_REASONS
            self.repository.diagnose(current, "waiting", reason, retry=retry)
            self._commit_candidate()
            return {"state": "waiting", "reason": reason}
        plan = {**selected["plan"], "states": selected["states"],
                "start_request_id": str(detector["start_request_id"])}
        self.history.revalidate_plan(current, plan, deadline)
        inputs = selected["inputs"]
        budget = OperationBudget(max(0, deadline - time.monotonic()))
        attempt = {"id": uuid4(), "detector_id": detector_id,
                   "cutoff": datetime.fromisoformat(plan["cutoff"]), "plan": plan,
                   "inputs": inputs, "inputs_hash": digest(inputs, check_budget=budget.check),
                   "status": "prepared", "reason": None, "created_at": context["now"]}
        self.repository.select_attempt(current, attempt)
        self._commit_candidate()
        return {"state": "prepared", "attempt_id": attempt["id"],
                "inputs": len(inputs), "plan": plan}

    def _warmup_entity(self, context):
        active(context)
        detector = context["detector"]
        if detector["checkpoint"] is not None or detector["active_attempt_id"] is None:
            raise DetectionError("warmup_inputs_required")
        attempt = self.repository.attempt(detector["active_attempt_id"])
        if attempt["status"] != "prepared" or digest(attempt["inputs"]) != attempt["inputs_hash"]:
            raise DetectionError("warmup_inputs_not_prepared")
        plan = attempt["plan"]
        if plan.get("entity_input_version") != 1 or len(attempt["inputs"]) < (
                model_config_from_options(detector["config"]).minimum_inputs):
            raise DetectionError("warmup_inputs_not_prepared")
        rows = [item["exact"] for item in attempt["inputs"]]
        self.uow.rollback()
        try:
            checkpoint = self.models.warmup(detector["config"], detector["feature_keys"],
                                            detector["rule_hash"], rows)
            if attempt["inputs"][0].get("affine") != checkpoint["body"]["affine"]:
                raise DetectionError("warmup_transform_mismatch")
        except ValueError as error:
            current = self._lock(context, attempt["id"])
            self.repository.diagnose(current, "waiting", str(error))
            self._commit_candidate()
            return {"state": "waiting", "reason": str(error)}
        current = self._lock(context, attempt["id"])
        self.repository.save_entity_warmup(current, attempt["id"], checkpoint,
            plan["evaluation_start_index"], plan["states"])
        self._commit_candidate()
        return {"state": "ready"}

    @transaction
    def warmup(self, detector_id):
        context = self._execution(self.repository.read_context(detector_id))
        if context["detector"].get("kind") == "entity":
            return self._warmup_entity(context)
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

    def _missing_window(self, context, index):
        """Both worker paths may advance only across a durable range outcome."""
        schedule = context["schedule"]
        if context["detector"].get("consumed_entity_key") is not None:
            return {"state": "waiting", "reason": "working_point_gap"}
        start = window_start(schedule, index)
        end = unarchived_start(context, index)
        if end > start:
            reason = "intentional_archive"
            last = index + (end - start) // timedelta(seconds=schedule["duration_seconds"]) - 1
            current = self._lock(context)
        elif historical_index(context, index):
            # The scan cursor by itself is not a watermark. Read a consistent
            # candidate, then repeat under the publication and lifecycle fences.
            last = schedule["online_start_index"] - 1
            end = window_start(schedule, last + 1)
            budget = OperationBudget(5)
            waiting = {"state": "waiting", "reason": "history_tail_pending"}

            def empty(state, confirm):
                return self.history.aggregates.empty_history_tail(
                    state["aggregate"], state["schedule"], index, start, end, state["now"], budget,
                    confirm=confirm)

            try:
                with self.uow.read_snapshot():
                    if not empty(context, False):
                        return waiting
                current = self._lock(context)
                if (current["detector"]["state"] != "ready"
                        or current["detector"]["execution_state"] != "running"
                        or current["schedule"]["online_start_index"] != last + 1
                        or not empty(current, True)):
                    self.uow.rollback()
                    return waiting
                budget.check()
            except (EventTimeBudgetError, DBAPIError) as error:
                self.uow.rollback()
                if isinstance(error, DBAPIError) and getattr(error.orig, "sqlstate", "") not in {"55P03", "57014"}:
                    raise
                return waiting
            reason = "empty_history_tail"
        else:
            return {"state": "waiting", "reason": missing_reason(context, index)}
        self.repository.save_range_skip(current, index, last, start, end, reason)
        self._commit_transition(current)
        return {"state": "skipped", "reason": reason, "point_id": None, "finding": None}

    def _working_input(self, detector_id):
        """Read ownership, head, cursor and removable payload in a single RR snapshot."""
        with self.uow.read_snapshot():
            resident = getattr(self.models, "resident", False)
            if resident:
                require_owner(self.owner)
                context = self.repository.read_context(detector_id, working=True, owner=self.owner)
                head = context.pop("head")
                point = context.pop("point")
            else:
                context = self.repository.read_context(detector_id)
                head = self.repository.working_head(detector_id, self.owner)
            detector, schedule, aggregate = context["detector"], context["schedule"], context["aggregate"]
            context["ownership"] = self.owner
            if detector["execution_state"] != "running":
                raise DetectionError("execution_not_authorized")
            if (aggregate["state"] != "active" or detector["state"] != "ready" or schedule["paused"]
                    or schedule["active_cleanup_id"] or aggregate["execution_mode"] == "retired"):
                return None
            try:
                verify_head(head, detector)
            except DetectionError as error:
                # The read-only snapshot must be closed before a diagnosis.
                return context, error
            context["replay_checksum"] = head.checksum
            context["evaluations"] = head.evaluations
            index = next_detector_index(detector)
            if index is None:
                raise DetectionError("checkpoint_cursor_unavailable")
            if detector.get("kind") == "entity":
                window = self.repository.entity_window(schedule["id"], index)
                points = (self.repository.entity_points(aggregate["id"], index,
                          detector.get("consumed_entity_key"), 2)
                          if window is not None and window["payload_state"] == "present" else [])
                return context, (index, window, points)
            exact = detector["evaluation_mode"] != "legacy"
            if not resident or not exact:
                point = self.repository.next_working_point(schedule["id"], detector["consumed_index"],
                                                           detector["evaluation_start_index"], exact=exact)
            closure = self.repository.working_closure(schedule["id"], index) if exact and point is None else None
            return context, (index, point, closure)

    @transaction
    def advance_one(self, detector_id):
        started = time.monotonic()
        self.transition_timings = None
        candidate = self._working_input(detector_id)
        if candidate is None:
            return {"state": "waiting", "reason": "inactive_or_not_ready"}
        context, payload = candidate
        if isinstance(payload, DetectionError):
            self._model_error(context, payload)
            raise payload
        if context["detector"].get("kind") == "entity":
            return self._advance_entity_one(detector_id, context, started, *payload)
        detector, aggregate = context["detector"], context["aggregate"]
        exact = detector["evaluation_mode"] != "legacy"
        expected, point, closure = payload
        skip_reason = None
        if closure is not None and closure["payload_state"] == "cleared":
            skip_reason = "working_point_cleared"
            point = {**closure, "id": closure["origin_point_id"], "actual_started_at": closure["snapshot_reference_at"],
                     "actual_completed_at": closure["closed_at"], "features": None}
        if point is None:
            if exact and closure is None:
                return self._missing_window(context, expected)
            if exact:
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
            self._commit_transition(current)
            self.transition_timings = {"read_seconds": model_started - started, "model_seconds": 0,
                "final_lock_seconds": lock_completed - model_started,
                "commit_seconds": time.monotonic() - lock_completed}
            return {"state": "skipped", "reason": reason, "point_id": point["id"], "finding": None}
        try:
            values = feature_vector(point["features"], detector["feature_keys"], point["completeness"],
                                    point["evidence_refs"],
                                    include_empty_windows=detector.get("include_empty_windows", True),
                                    allow_empty_incomplete=detector.get("allow_empty_incomplete", False))
            model = self._candidate(context, point)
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
        if result is not None:
            current["replay_input"] = values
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
        self._commit_transition(current)
        self.transition_timings = {"read_seconds": model_started - started,
            "model_seconds": model_completed - model_started,
            "final_lock_seconds": lock_completed - model_completed,
            "commit_seconds": time.monotonic() - lock_completed}
        transport = getattr(self.models, "transport", None)
        if reason is None and transport is not None:
            self.transition_timings["runtime"] = getattr(self, "_model_timings", transport.last_timings)
        return {"state": "skipped" if reason else "evaluated", "reason": reason,
                "point_id": point["id"], "finding": finding}

    def _advance_entity_one(self, detector_id, context, started, index, window, points):
        detector, schedule, aggregate = context["detector"], context["schedule"], context["aggregate"]
        if window is None:
            return self._missing_window(context, index)
        if window["end_utc"] > context["now"]:
            return {"state": "waiting", "reason": "working_point_not_completed"}
        if window["payload_state"] != "present":
            return {"state": "waiting", "reason": "working_point_cleared"}
        if window["calculation_status"] != "computed" or not points:
            current = self._lock(context)
            reason = ("execution_budget_exceeded" if window["calculation_status"] != "computed"
                      else "window_complete" if detector.get("consumed_entity_key") is not None else "no_entities")
            self.repository.save_entity_transition(current, {**window, "skip_reason": reason},
                None, detector["checkpoint"], None, None, None, complete_window=True)
            self._commit_transition(current)
            return {"state": "skipped", "reason": reason, "point_id": None, "finding": None}
        point = points[0]
        if point["features"] is None or point["event_count"] is None:
            return {"state": "waiting", "reason": "working_point_cleared"}
        state_row = self.repository.entity_state(detector_id, point["entity_key"])
        config = EntityConfig(k=detector["history_k"],
            feature_keys=tuple(feature["key"] for feature in aggregate["rule"]["features"]),
            model_config=model_config_from_options(detector["config"]),
            allow_gaps=detector["allow_warmup_gaps"],
            include_time_of_day=detector["include_time_of_day"],
            timezone_name=aggregate["timezone"], window_seconds=schedule["duration_seconds"])
        old_state = EntityState.from_dict(state_row["state"], config) if state_row else None
        if old_state and old_state.last_sequence_index is not None:
            previous_window = old_state.recent[-1].window_index if old_state.recent else index - 1
            sequence = old_state.last_sequence_index + max(1, index - previous_window)
        else:
            sequence = index
        step = advance_entity(old_state, EntityPoint(point["entity_key"], index, sequence,
            window["start_utc"], window["end_utc"], point["features"],
            window["completeness"], point["event_count"], str(point["id"]),
            window["completeness_reason"]), config,
            known_gap=True)
        checkpoint, result, reason = detector["checkpoint"], None, step.reason
        new_state = step.state
        model_started = time.monotonic()
        if step.prepared is not None:
            try:
                model = self._candidate(context, point, None if len(points) == 1 else point["entity_key"])
                result = model.process([str(value) for value in step.prepared])
                if detector["config"].get("adaptation_mode") != "fixed":
                    checkpoint = model.checkpoint(str(point["id"]))
            except NumericQualityError as error:
                reason = str(error)
                new_state = old_state or EntityState(point["entity_key"])
            except ValueError as error:
                self._model_error(context, error)
                raise
        elif reason is None:
            reason = "personal_warmup"
        midpoint = window["start_utc"] + (window["end_utc"] - window["start_utc"]) / 2
        original = [str(value) for value in step.original_values] if step.original_values else None
        prepared = [str(value) for value in step.prepared] if step.prepared else None
        norm_before = step.current_before
        initial = step.state.initial

        def norm_data(value):
            if value is None:
                return None
            return {"median": [str(x) for x in value.median], "mad": [str(x) for x in value.mad],
                "scale": [str(x) for x in value.scale],
                "period_start_utc": value.window_start.isoformat(),
                "period_end_utc": value.window_end.isoformat(),
                "sample_refs": [[i, p] for i, p in value.sample_refs],
                "zeroed_features": list(value.no_values_keys),
                "quality_reasons": list(value.quality_reasons)}

        time_coordinates = None
        if detector["include_time_of_day"]:
            sine, cosine = time_of_day(midpoint, aggregate["timezone"])
            time_coordinates = {"sin": str(sine), "cos": str(cosine),
                "midpoint_utc": midpoint.isoformat(), "version": detector["time_encoding_version"]}
        finding = None
        if result is not None and result["grade"] > 0:
            expected = result.get("expected")
            attribution = result.get("attribution")
            finding = {"kind": "entity", "entity_key": point["entity_key"],
                "entity_field": aggregate["entity_field"], "entity_value_type": point["value_type"],
                "entity_value_json": point["value_json"], "source_id": str(aggregate["source_identity"]),
                "source_name": aggregate["source_name"], "aggregate_id": str(aggregate["id"]),
                "aggregate_name": aggregate["name"], "detector_id": str(detector_id),
                "detector_name": detector["name"], "feature_keys": detector["feature_keys"],
                "feature_names": detector["feature_names"], "original_feature_values": original,
                "original_features": point["features"], "initial_norm": norm_data(initial),
                "current_norm_before": norm_data(norm_before),
                "current_norm_after": norm_data(step.current_after),
                "prepared_input": prepared, "ml_input": result["ml_input"],
                "score": result["score"], "grade": result["grade"],
                "confidence": result["confidence"], "expected_model_coordinates": [
                    {"key": key, "value": expected[i], "origin": result["expected_origin"]}
                    for i, key in enumerate(detector["feature_keys"])] if expected is not None else None,
                "coordinate_attribution": [
                    {"key": key, "value": attribution[i], "origin": result["attribution_origin"]}
                    for i, key in enumerate(detector["feature_keys"])] if attribution is not None else None,
                "zeroed_features": list(step.no_values_keys),
                "start": window["start_utc"].isoformat(), "end": window["end_utc"].isoformat(),
                "timezone": aggregate["timezone"], "midpoint_utc": midpoint.isoformat(),
                "time_coordinates": time_coordinates,
                "event_time_min": point["event_time_min"].isoformat() if point["event_time_min"] else None,
                "event_time_max": point["event_time_max"].isoformat() if point["event_time_max"] else None,
                "event_count": point["event_count"], "origin_point_id": str(point["id"]),
                "closure_id": str(window["id"]), "window_index": index,
                "membership_provenance": {"closure_id": str(window["id"]),
                    "entity_key": point["entity_key"], "snapshot_reference_at":
                    window["snapshot_reference_at"].isoformat()},
                "quality": {"completeness": window["completeness"],
                    "reason": window["completeness_reason"], "snapshot": window["evidence_refs"]},
                "aggregate_rule": aggregate["rule"], "model_config": detector["config"],
                "accelerated_used": detector["accelerated_used"]}
            if "attribution_unavailable" in result:
                finding["attribution_unavailable"] = result["attribution_unavailable"]
        outcome = {"kind": "evaluated" if result is not None else "skipped", "reason": reason,
            "data": {"start": window["start_utc"].isoformat(), "end": window["end_utc"].isoformat(),
                "actual_started_at": context["now"].isoformat(),
                "features": point["features"], "original_values": original,
                "prepared_input": prepared, "result": result,
                "zeroed_features": list(step.no_values_keys), "personal_status": step.status,
                "initial_norm": norm_data(initial), "current_norm_before": norm_data(norm_before),
                "time_coordinates": time_coordinates,
                "completeness_reason": window["completeness_reason"]}}
        current = self._lock(context)
        current["replay_input"] = prepared
        outcome["data"]["actual_completed_at"] = current["now"].isoformat()
        self.repository.save_entity_transition(current, window, point, checkpoint,
            new_state.to_dict() if new_state else None, outcome, finding,
            complete_window=len(points) == 1)
        self._commit_transition(current)
        self.transition_timings = {"read_seconds": model_started - started,
            "model_seconds": time.monotonic() - model_started}
        return {"state": "evaluated" if result is not None else "skipped", "reason": reason,
                "point_id": point["id"], "finding": finding}
