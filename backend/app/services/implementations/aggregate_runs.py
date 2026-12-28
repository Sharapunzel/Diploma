"""Resume a single immutable input generation in bounded worker turns."""

import json
import logging
from contextlib import contextmanager
from datetime import datetime, timedelta
from threading import Event, Thread
from time import monotonic
from types import SimpleNamespace
from uuid import uuid4

from ...adapters.aggregate_metrics import process_metrics
from ...aggregation.budget import estimate
from ...aggregation.entities import entity_key
from ...aggregation.event_time import OperationBudget
from ...aggregation.results import interpret_result
from ...aggregation.rules import AggregateRule, compile_rule
from ...aggregation.time_policy import DISK_ERROR, STORAGE_ERRORS
from ...core.errors import DomainError
from ...db_deadline import database_deadline
from ...models import AggregateRun
from .aggregate_snapshot import AggregateSnapshotService
from .delivery_history import refresh_history

FIRST_PAGE = 8192
MAX_INPUT_BYTES = 8 * 1024**3
STALL_SECONDS = 300
TTL = timedelta(hours=24)

def storage_failure(error):
    if getattr(getattr(error, "orig", error), "sqlstate", None) in {"53100", "53400"}:
        return DISK_ERROR
    code = getattr(error, "code", None)
    return code if code in STORAGE_ERRORS else None


def blocked(code):
    return DomainError(code, "Восстановите доступ к данным и возобновите расчёт", 503)


def new_run(identity, actor, request, now):
    return AggregateRun(id=identity, actor=actor, request=request, generation=uuid4(), state="queued",
        created=now, touched=now, expires=now + TTL if actor else None, elapsed=0, queued=0,
        metrics={"queue_seconds": None, "processed_events": 0, "process_rss_bytes": None,
                 "process_peak_bytes": None} if actor else process_metrics(0),
        position=0, prepared=0, storage_bytes=0)


def elapsed(run, now):
    # A lease is not proof of work after the last confirmed heartbeat.
    if run.active_from is None:
        return run.elapsed
    through = run.touched if available(run, now) else now
    return run.elapsed + max(0, (through - run.active_from).total_seconds())


def available(run, now):
    return run.owner is None or now >= run.touched + timedelta(seconds=STALL_SECONDS)


def release(run, now, *, revoked=False):
    # Only the worker can confirm time since its last checkpoint. A command
    # fencing a dead or slow owner cannot infer CPU/SQL work from lease age.
    if revoked and run.active_from is not None:
        run.elapsed += max(0, (run.touched - run.active_from).total_seconds())
    else:
        run.elapsed = elapsed(run, now)
    run.owner = run.active_from = None
    run.touched = now
    if run.actor:
        run.expires = now + TTL


def expired(run, now):
    return run.expires is not None and run.expires <= now and available(run, now)


class PreviewBudget(OperationBudget):
    def __init__(self, seconds):
        super().__init__(seconds)
        self.interrupted = Event()

    def milliseconds(self):
        if self.interrupted.is_set():
            raise DomainError("aggregate_turn_revoked", "Проба остановлена", 409)
        return super().milliseconds()


@contextmanager
def watch_owner(writer, ticket, budget):
    """Keep live SQL accounted for, even when no batch has finished yet."""
    stopped = Event()

    def observe():
        while not stopped.wait(.1 if ticket.actor else 1):
            try:
                timeout = OperationBudget(1)
                def allowance(bound=timeout):
                    return bound

                with database_deadline(allowance, on_deadline=allowance), writer() as (target, uow):
                    target.read_budget(timeout.milliseconds())
                    row = target.observe_run(ticket.id)
                    if row is None:
                        continue  # Final save or an input page holds the row.
                    if row.owner != ticket.owner or row.generation != ticket.generation:
                        return
                    if ticket.actor and row.state != "queued":
                        budget.interrupted.set()
                        target.interrupt_run(ticket.owner)
                    else:
                        now = target.execution_now()
                        if available(row, now):
                            return
                        row.touched = now
                        if row.actor:
                            row.expires = now + TTL
                    uow.commit()
            except Exception:
                logging.getLogger(__name__).exception("aggregate_owner_check_failed")
                if stopped.wait(1):
                    return

    thread = Thread(target=observe, daemon=True)
    thread.start()
    try:
        yield
    finally:
        stopped.set()
        thread.join()


def measure(run):
    metrics = process_metrics(run.position)
    peaks = [p for p in (metrics["process_peak_bytes"], run.metrics["process_peak_bytes"]) if p is not None]
    metrics["process_peak_bytes"] = max(peaks, default=None)
    metrics["queue_seconds"] = run.queued
    run.metrics = metrics


def encode(values):
    return {**values, **{key: values[key].isoformat() if values[key] else None
        for key in ("event_time_min", "event_time_max")}}


def decode(values):
    return {**values, **{key: datetime.fromisoformat(values[key]) if values[key] else None
        for key in ("event_time_min", "event_time_max")}}


def claim(run, now):
    if run.active_from:
        run.error = "aggregate_stalled"
        release(run, now)
    else:
        run.queued += max(0, (now - run.touched).total_seconds())
    if not run.proof:
        # Never append to the preceding, incomplete repeatable-read generation.
        run.generation, run.prepared = uuid4(), 0
    run.owner, run.active_from, run.touched = uuid4(), now, now
    if run.actor:
        run.expires = now + TTL
    measure(run)
    return SimpleNamespace(**{column.key: getattr(run, column.key) for column in AggregateRun.__table__.columns})


def checked(repository, ticket, *, expected=None, lock=True):
    run = repository.run(ticket.id, lock=lock)
    if (run is None or run.owner != ticket.owner or run.generation != ticket.generation
            or run.position != ticket.position or run.state not in {"queued", "complete"}
            or expected is not None and run.prepared != expected):
        raise DomainError("aggregate_turn_revoked", "Расчёт уже остановлен или передан другому процессу", 409)
    return run


class AggregateRunService:
    def __init__(self, repository, uow, writer, catalog, limits):
        self.repository, self.uow, self.writer = repository, uow, writer
        self.catalog, self.limits = catalog, limits

    def prepare(self, ticket, source, start, end, duration, origin, cohort, compiled, field, budget):
        began = monotonic()
        repository = self.repository
        timings = {}
        if ticket.actor:
            refresh_history(repository, self.uow, source, budget, owner=ticket.owner)
            timings["history_refresh"] = monotonic() - began
        with self.uow.read_snapshot(), self.writer() as (target, transaction):
            if ticket.actor:
                repository.mark_run_query(ticket.owner)
            repository.limits(self.limits, False, budget)
            reference = repository.now()
            if repository.source(source) is None:
                raise DomainError("source_unavailable", "Источник больше недоступен", 409)
            if not repository.try_archive_read_lock(source):
                raise DomainError("archive_busy", "Архив занят", 503)
            _, coordinates, rows, width = repository.snapshot_events(source, start, end, reference,
                budget, preview=True, compact=True, timings=timings)
            total = repository.event_source_rows(source, budget)
            cost = estimate(compiled, rows, total, duration, self.limits, origin == "preview", width, streaming=True)
            snapshot = AggregateSnapshotService(repository, self.uow, self.catalog, self.limits)
            metadata, quality, reason = snapshot.quality(source, start, end, reference, origin,
                cohort, coordinates, rows, timings, budget)
            saved = 0
            phase = monotonic()
            paths = set(compiled.fields)
            if field:
                paths.add(field)
            for page, count in repository.input_pages(ticket.id, ticket.generation, source, start, end,
                                                       reference, budget, paths):
                target.read_budget(budget.milliseconds())
                if ticket.actor:
                    target.mark_run_query(ticket.owner)
                run = checked(target, ticket, expected=saved, lock=False)
                if run.storage_bytes + len(page) > MAX_INPUT_BYTES:
                    raise DomainError("aggregate_disk_unavailable", "Исчерпан диск служебного снимка", 503)
                # COPY can wait on a relation lock. Keep the command row
                # available to pause/cancel and the observer until COPY ends.
                target.append_input(page, count)
                budget.check()
                run = checked(target, ticket, expected=saved)
                run.storage_bytes += len(page)
                saved += count
                run.prepared, run.touched = saved, target.execution_now()
                measure(run)
                budget.check()
                transaction.commit()
            if saved != rows:
                raise DomainError("aggregate_input_incomplete", "Количество событий в снимке не совпало", 503)
            timings["manifest"] = monotonic() - phase
        # The source RR has ended. Only now may this generation become ready.
        timings["total"] = monotonic() - began
        return {"metadata": metadata, "completeness": quality, "completeness_reason": reason,
            "reference": reference.isoformat(), "budget": cost, "timings": timings, "rule_hash": compiled.sha256}

    def _entities(self, ticket, stop, compiled, duration, source, field, budget):
        excluded, groups = self.repository.run_entities(ticket, stop, compiled, field, budget)
        batch, size, total, members, storage = [], 0, 0, 0, 0
        for kind, raw, statistics in groups:
            key = entity_key(source, field, kind, raw)
            result = interpret_result(statistics, compiled, duration, check_budget=budget.check)
            item = {"entity_key": key, "value_type": kind, "value_json": raw, **encode(result)}
            batch.append(item)
            size += len(json.dumps(item, ensure_ascii=False).encode())
            total += 1
            members += result["event_count"]
            if len(batch) >= 128 or size >= 2**20:
                storage += size
                if storage + ticket.storage_bytes > MAX_INPUT_BYTES:
                    raise DomainError("aggregate_disk_unavailable", "Исчерпан диск расчёта", 503)
                self.repository.add_groups(ticket.id, ticket.owner, batch)
                batch, size = [], 0
        if batch:
            self.repository.add_groups(ticket.id, ticket.owner, batch)
        return {"entity_exclusions": excluded, "entity_total": total, "members": members,
                "version": str(ticket.owner), "bytes": storage + size}

    def turn(self, ticket, source, rule, start, end, duration, origin, cohort, field, budget):
        compiled = compile_rule(AggregateRule.model_validate(rule), self.catalog, self.limits)
        if not ticket.proof:
            if ticket.storage_bytes:
                # The claim was confirmed against the durable generation.
                # Remove one abandoned page before charging fresh input.
                self.repository.read_budget(budget.milliseconds())
                run = checked(self.repository, ticket, expected=0)
                if self.repository.drop_abandoned_input(run, 8192) == 8192:
                    release(run, self.repository.execution_now())
                    self.uow.commit()
                    return
                run.storage_bytes = 0
                self.uow.commit()
            proof = self.prepare(ticket, source, start, end, duration, origin, cohort, compiled, field, budget)
            ticket.prepared = proof["metadata"]["membership_count"]
            self._save(ticket, proof, None, 0, budget)
            return
        else:
            proof = ticket.proof
        if proof["rule_hash"] != compiled.sha256:
            raise DomainError("aggregate_input_changed", "Правило снимка изменилось", 409)
        self.repository.limits(self.limits, origin == "preview", budget)
        if ticket.actor:
            self.repository.mark_run_query(ticket.owner)
            budget.check()
        began = monotonic()
        # The immutable multiset is the lossless intermediate statistic for
        # non-additive operators. Reduce geometric prefixes, replacing (never
        # adding) the prior answer. Total rows visited are below 3*N.
        stop = min(ticket.prepared, max(FIRST_PAGE, ticket.position * 2))
        additive = not field and all(f.op == "count" for f in compiled.calculation_features)
        after = ticket.position if additive else 0
        statistics = self.repository.run_statistics(ticket, stop, compiled, after)
        if statistics.observed_rows != stop - after:
            raise ValueError("aggregate_progress_mismatch")
        values = interpret_result(statistics, compiled, duration, check_budget=budget.check)
        values.pop("observed_width")
        if after:
            previous = decode(ticket.result["values"])
            values["observed_rows"] += previous["observed_rows"]
            values["event_count"] += previous["event_count"]
            for name, operation in (("event_time_min", min), ("event_time_max", max)):
                values[name] = operation((d for d in (values[name], previous[name]) if d), default=None)
            for item, old in zip(values["features"], previous["features"], strict=True):
                item["valid_count"] += old["valid_count"]
                item["invalid_count"] += old["invalid_count"]
                if item["invalid_count"]:
                    item["reason"], item["value"] = "invalid_input_type", None
                else:
                    item["value"] += old["value"]
        result = {"values": encode(values)}
        if field:
            result.update(self._entities(ticket, stop, compiled, duration, source, field, budget))
            proof["metadata"].update(entity_field=field, entity_total=result["entity_total"],
                                      entity_exclusions=result["entity_exclusions"])
        timings = proof["timings"]
        timings["statistics"] = timings.get("statistics", 0) + monotonic() - began
        self._save(ticket, proof, result, stop, budget)

    def _save(self, ticket, proof, result, stop, budget):
        self.repository.read_budget(budget.milliseconds())
        run = checked(self.repository, ticket, expected=ticket.prepared)
        run.proof, run.result, run.position = proof, result, stop
        run.storage_bytes += (result or {}).get("bytes", 0)
        if run.storage_bytes > MAX_INPUT_BYTES:
            raise DomainError("aggregate_disk_unavailable", "Исчерпан диск расчёта", 503)
        release(run, self.repository.execution_now())
        run.elapsed = max(run.elapsed, budget.seconds - budget.remaining())
        run.error = None
        measure(run)
        if run.position == run.prepared and result:
            run.state = "complete"
        budget.check()
        self.uow.commit()
