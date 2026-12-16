"""PostgreSQL boundaries of private workspaces and early creation."""

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import func, select
from test_event_time_pipeline import context, migrated, write_event

from app.aggregate_composition import build_aggregate_service
from app.core.errors import DomainError
from app.models import (
    AggregateClosure,
    AggregateLateEvent,
    AggregateMembership,
    AggregateRun,
    AggregateRunEvent,
    EntityAggregateMembership,
    EntityAggregatePoint,
    WorkingWindowPoint,
)
from app.schemas.aggregates import AggregatePreviewRequest, CreateAggregateRequest
from app.services.implementations import aggregate_runs

__all__ = ["context", "migrated"]

pytestmark = pytest.mark.usefixtures("migrated", "context")


def sample(context, entity=True):
    start = (datetime.now(UTC) - timedelta(minutes=10)).replace(microsecond=0)
    for i in range(3):
        write_event(context, start.isoformat(), offset=i, value=i+1,
            ecs={"user": {"name": str(i)}})
    return AggregatePreviewRequest(source_id=context[2], kind="entity" if entity else "general",
        entity_field="user.name" if entity else None, time_basis="event_time",
        aggregate_rule={"features": [{"key": "total", "name": "Sum", "op": "sum", "field": "network.bytes"}]},
        schedule={"boundary": start, "timezone": "UTC", "duration_seconds": 60},
        window_start_utc=start)


@pytest.mark.parametrize("entity", [False, True])
def test_early_creation_and_atomic_publication(context, monkeypatch, entity):
    monkeypatch.setattr(aggregate_runs, "FIRST_PAGE", 2)
    database, catalog, _, _ = context
    actor, key, body = uuid4(), uuid4().hex, sample(context, entity)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        digest = api.validate(body).rule_hash
        request = CreateAggregateRequest(**body.model_dump(), name="Test", rule_hash=digest)
        with pytest.raises(DomainError, match="результат"):
            api.create(request, actor, key)
        identity = api.start_preview(body, actor)["id"]
        request.preview_id = identity
        with pytest.raises(DomainError, match="недоступна"):
            api.preview_status(identity, uuid4())
        api.advance_preview(identity)
        assert api.preview_status(identity, actor)["result"] is None
        with pytest.raises(DomainError, match="результат"):
            api.create(request, actor, key)
        api.advance_preview(identity)
        partial = api.preview_status(identity, actor, "pause")
        assert partial["state"] == "paused" and partial["processed_events"] == 2
        if entity:
            assert partial["result"].entity_total == 2
            selected = partial["result"].entities[0]
            assert api.preview_status(identity, actor, key=selected.entity_key)["result"].selected_entity
        else:
            assert partial["result"].features[0].value < 6
        with pytest.raises(DomainError, match="результат"):
            api.create(request.model_copy(update={"window_start_utc": body.window_start_utc + timedelta(minutes=1)}),
                       actor, key)
        monkeypatch.setattr(api, "_preview", lambda *_: pytest.fail("unexpected recalculation"))
        card = api.create(request, actor, key)
        api.aggregate_command(card.id, actor, str(uuid4()), "start")
        assert api.create(request, actor, key).id == card.id
        assert session.scalar(select(AggregateClosure).where(AggregateClosure.aggregate_id == card.id)) is None
        with pytest.raises(DomainError, match="недоступна"):
            api.preview_status(identity, actor)

    def advance():
        with database.session_factory() as session:
            return build_aggregate_service(session, catalog).advance(card.id)

    for _ in range(12):
        if advance()["state"] == "preparing":
            break
    else:
        pytest.fail("no staged historical reservation")
    assert advance()["state"] == "progress"
    assert advance()["state"] == "progress"
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        status = api.card(card.id).current_attempt
        assert status.processed_events == 2
        api.aggregate_command(card.id, actor, uuid4().hex, "pause")
        assert api.card(card.id).current_attempt.phase == "paused"
        assert session.scalar(select(AggregateClosure).where(AggregateClosure.aggregate_id == card.id)) is None
        api.aggregate_command(card.id, actor, uuid4().hex, "unpause")
    late = write_event(context, body.window_start_utc.isoformat(), offset=3, value=9, ecs={"user": {"name": "late"}})
    assert advance()["state"] == "progress"
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        commit = api.uow.commit

        def lost_reply():
            publishing = session.scalar(select(AggregateClosure).where(AggregateClosure.aggregate_id == card.id))
            commit()
            if publishing:
                raise RuntimeError("lost confirmation")

        monkeypatch.setattr(api.uow, "commit", lost_reply)
        assert api.advance(card.id)["state"] == "closed"
    for _ in range(4):
        if advance()["state"] == "scanned":
            break
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        point = session.scalar(select(WorkingWindowPoint).where(WorkingWindowPoint.schedule_id == card.schedule_id))
        assert point.event_count == 3
        members = set(session.scalars(select(AggregateMembership.event_id).where(
            AggregateMembership.closure_id == point.id)))
        assert len(members) == 3 and late not in members
        assert list(session.scalars(select(AggregateLateEvent.event_id).where(
            AggregateLateEvent.closure_id == point.id))) == [late]
        if entity:
            assert set(session.scalars(select(EntityAggregateMembership.event_id).where(
                EntityAggregateMembership.closure_id == point.id))) == members
            assert sorted(p.features[0]["value"] for p in session.scalars(select(EntityAggregatePoint).where(
                EntityAggregatePoint.closure_id == point.id))) == [1, 2, 3]
        else:
            assert point.features[0]["value"] == 6
        while api.repository.sweep_runs(2):
            api.uow.commit()
        assert session.scalar(select(func.count()).select_from(AggregateRunEvent).where(
            AggregateRunEvent.run_id == identity)) == 0


def test_preview_recovery_and_cancel(context, monkeypatch):
    monkeypatch.setattr(aggregate_runs, "FIRST_PAGE", 2)
    database, catalog, _, _ = context
    actor, body = uuid4(), sample(context)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        identity = api.start_preview(body, actor)["id"]
        api.advance_preview(identity)
        api.advance_preview(identity)
        api.preview_status(identity, actor, "pause")
        assert api.advance_preview(identity)["state"] == "waiting"
        api.preview_status(identity, actor, "resume")
        api.advance_preview(identity)
        result = api.preview_status(identity, actor, limit=1, offset=2)
        assert result["state"] == "complete" and result["processed_events"] == 3
        assert result["result"].entity_total == 3 and len(result["result"].entities) == 1
        api.preview_status(identity, actor, "cancel")
        assert session.get(AggregateRun, identity).state == "discard"


def test_generation_after_lost_source_and_stale_owner(context, monkeypatch):
    from app.repositories.sqlalchemy.aggregates import SqlAlchemyAggregateRepository

    database, catalog, _, _ = context
    body, actor = sample(context, False), uuid4()
    monkeypatch.setattr(aggregate_runs, "FIRST_PAGE", 2)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        identity = api.start_preview(body, actor)["id"]
        original = SqlAlchemyAggregateRepository.input_pages

        def interrupted(*args, **kwargs):
            yield from original(*args, **kwargs)
            raise ConnectionError("source disconnected")

        with monkeypatch.context() as patch:
            patch.setattr(SqlAlchemyAggregateRepository, "input_pages", interrupted)
            with pytest.raises(ConnectionError):
                api.advance_preview(identity)
        failed = api.repository.run(identity)
        assert failed.prepared == 3 and failed.proof is None
        previous = failed.generation
        assert failed.elapsed > 0
        write_event(context, body.window_start_utc.isoformat(), offset=3, value=10)
        api.advance_preview(identity)
        row = api.repository.run(identity, lock=True)
        assert row.generation != previous and row.prepared == 4 and row.proof
        ticket = aggregate_runs.claim(row, api.repository.execution_now())
        row.touched -= timedelta(seconds=aggregate_runs.STALL_SECONDS + 1)
        row.active_from -= timedelta(seconds=aggregate_runs.STALL_SECONDS + 1)
        api.uow.commit()
        api.advance_preview(identity)
        with pytest.raises(DomainError, match="передан"):
            aggregate_runs.checked(api.repository, ticket)
        api.uow.rollback()
        result = api.preview_status(identity, actor)
        assert result["processed_events"] == 2
        api.advance_preview(identity)
        result = api.preview_status(identity, actor)
        assert result["state"] == "complete" and result["result"].features[0].value == 16


def test_retry_after_commit_and_excluded_wait(context, monkeypatch):
    database, catalog, _, _ = context
    actor, body = uuid4(), sample(context, False)
    monkeypatch.setattr(aggregate_runs, "FIRST_PAGE", 2)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        identity = api.start_preview(body, actor)["id"]
        api.advance_preview(identity)
        commit = api.uow.commit
        with monkeypatch.context() as patch:
            def lost():
                commit()
                if session.get(AggregateRun, identity).position == 2:
                    raise RuntimeError("lost response")

            patch.setattr(api.uow, "commit", lost)
            api.advance_preview(identity)
        assert api.preview_status(identity, actor)["processed_events"] == 2
        api.preview_status(identity, actor, "pause")
        row = api.repository.run(identity, lock=True)
        elapsed = row.elapsed
        past = api.repository.execution_now() - timedelta(hours=2)
        row.created = row.touched = past
        api.uow.commit()
        api.preview_status(identity, actor, "resume")
        row = api.repository.run(identity, lock=True)
        assert row.elapsed == elapsed
        row.touched = past
        api.uow.commit()
        api.advance_preview(identity)
        result = api.preview_status(identity, actor)
        assert result["processed_events"] == 3
        assert result["result"].execution.queue_seconds >= 7200
        assert result["result"].features[0].value == 6


def test_single_slot_interleaves_long_and_empty_trials(context, monkeypatch):
    from threading import Event

    from app.services.implementations.aggregate_worker import AggregateWorker

    database, catalog, _, _ = context
    body = sample(context, False)
    monkeypatch.setattr(aggregate_runs, "FIRST_PAGE", 2)
    actor = uuid4()
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        long = api.start_preview(body, actor)["id"]
        empty = body.model_copy(update={"window_start_utc": body.window_start_utc - timedelta(minutes=1)})
        short = api.start_preview(empty, actor)["id"]
    worker = AggregateWorker(database.session_factory, build_aggregate_service, catalog, Event(), processes=1)
    worker.tick()
    worker.tick()
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        assert api.preview_status(long, actor)["processed_events"] == 2
        status = api.preview_status(short, actor)
        assert status["state"] == "complete" and not status["result"].in_process
        assert status["result"].event_count == 0
        assert status["result"].features[0].reason == "no_values"
        assert not worker.admission.active
    worker.tick()
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        assert api.preview_status(long, actor)["result"].features[0].value == 6


def test_staged_window_uses_active_time_after_long_queue(context, monkeypatch):
    from app.models import AggregateWindowAttempt

    database, catalog, _, _ = context
    body, actor = sample(context, False), uuid4()
    monkeypatch.setattr(aggregate_runs, "FIRST_PAGE", 2)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        digest = api.preview(body, actor=actor).rule_hash
        card = api.create(CreateAggregateRequest(**body.model_dump(), name="Budget", rule_hash=digest),
                          actor, uuid4().hex)
        api.aggregate_command(card.id, actor, str(uuid4()), "start")
        for _ in range(10):
            if api.advance(card.id)["state"] == "preparing":
                break
        attempt = session.get(AggregateWindowAttempt, card.schedule_id)
        identity, seconds = attempt.attempt_id, attempt.hard_budget_seconds
        assert api.advance(card.id)["state"] == "progress"
        clock = api.repository.execution_now
        api.repository.execution_now = lambda: clock() + timedelta(days=1)
        assert api.advance(card.id)["state"] == "progress"
        run = api.repository.run(identity, lock=True)
        assert run.position == 2 and run.elapsed < seconds and run.queued >= 86400
        run.elapsed = seconds
        api.uow.commit()
        terminal = api.advance(card.id)
        assert terminal["calculation_status"] == "uncomputed"
        assert terminal["execution"]["calculation_reason"] == "execution_budget_exceeded"
        assert terminal["execution"]["elapsed_seconds"] == seconds
        assert terminal["execution"]["processed_events"] == 2
        assert session.get(AggregateWindowAttempt, card.schedule_id) is None
        assert not session.scalar(select(AggregateMembership.event_id).where(
            AggregateMembership.closure_id == terminal["point_id"]))
        assert session.get(WorkingWindowPoint, terminal["point_id"]).features is None


def test_preview_rejects_mutated_inputs_and_revoked_response(context, monkeypatch):
    database, catalog, _, _ = context
    body, actor = sample(context), uuid4()
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        request = CreateAggregateRequest(**body.model_dump(), name="Entity", rule_hash=api.validate(body).rule_hash)
        identity = api.start_preview(body, actor)["id"]
        request.preview_id = identity
        api.advance_preview(identity)
        api.advance_preview(identity)
        for patch in ({"entity_field": "host.name"}, {"source_id": uuid4()},
                      {"kind": "general", "entity_field": None},
                      {"schedule": body.schedule.model_copy(update={"duration_seconds": 30})}):
            with pytest.raises(DomainError, match="результат"):
                api.create(request.model_copy(update=patch), actor, uuid4().hex)
        with pytest.raises(DomainError, match="результат"):
            api.create(request, uuid4(), uuid4().hex)
        api.preview_status(identity, actor, "cancel")
        with pytest.raises(DomainError, match="результат"):
            api.create(request, actor, uuid4().hex)
        monkeypatch.setattr(aggregate_runs, "MAX_INPUT_BYTES", 1)
        request.preview_id = api.start_preview(body, actor)["id"]
        assert api.advance_preview(request.preview_id)["state"] == "failed"
        assert api.preview_status(request.preview_id, actor)["error"] == "aggregate_disk_unavailable"
        with pytest.raises(DomainError, match="результат"):
            api.create(request, actor, uuid4().hex)


def staged_online(context, monkeypatch):
    from app.models import AggregateWindowAttempt

    monkeypatch.setattr(aggregate_runs, "FIRST_PAGE", 2)
    database, catalog, _, _ = context
    body, actor = sample(context, False), uuid4()
    start = body.window_start_utc
    body.schedule.boundary = start - timedelta(minutes=1)
    body.window_start_utc = body.schedule.boundary
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        digest = api.preview(body, actor=actor).rule_hash
        api.repository.now = lambda: start + timedelta(seconds=1)
        card = api.create(CreateAggregateRequest(**body.model_dump(), name="Online", rule_hash=digest),
                          actor, uuid4().hex)
        api.aggregate_command(card.id, actor, str(uuid4()), "start")
        assert card.next_index == 1
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        for _ in range(10):
            if api.advance(card.id)["state"] == "preparing":
                break
        attempt = session.get(AggregateWindowAttempt, card.schedule_id)
        assert attempt.origin == "online" and attempt.hard_budget_seconds == 48
        return actor, card, attempt.attempt_id, start


@pytest.mark.parametrize("fixture", ["pipeline", "service"])
def test_source_teardown_removes_only_owned_workspaces(context, monkeypatch, fixture):
    from contextlib import contextmanager

    from test_aggregate_projection import feature, request, trial
    from test_aggregate_service import source
    from test_event_time_pipeline import pipeline_context

    from app.models import AggregateRunGroup, Source

    database, catalog, _, _ = context
    other_body = sample(context)
    scope = (pipeline_context(cluster_identity=str(uuid4())) if fixture == "pipeline"
             else contextmanager(source.__wrapped__)(database))
    with pytest.raises(RuntimeError, match="interrupted fixture"), scope as owned:
        if fixture == "service":
            with database.session_factory() as session:
                owned = database, catalog, owned, session.get(Source, owned).connection_id
        actor, card, attempt, start = staged_online(owned, monkeypatch)
        body = request(owned[2], start, {"features": [feature("count")]}, entity=True)
        with owned[0].session_factory() as session:
            api = build_aggregate_service(session, catalog)
            for _ in range(4):
                result = api.advance(card.id)
            assert result["state"] == "closed"
            assert api.repository.run(attempt).state == "discard"
            other, *_ = trial(api, other_body, actor)
            complete, *_ = trial(api, body, actor)
            api.preview(body, actor=actor)
            failed = api.start_preview(body, actor)["id"]
            monkeypatch.setattr(aggregate_runs, "MAX_INPUT_BYTES", 1)
            assert api.advance_preview(failed)["state"] == "failed"
            ids = set(session.scalars(select(AggregateRun.id).where(
                AggregateRun.request["source_id"].astext == str(owned[2]))))
            assert {complete, failed} <= ids and len(ids) == 4  # Also two synchronous receipts.
            ids.add(attempt)
            # A previous generation can remain after an interrupted preparation.
            api.repository.run(attempt, lock=True).generation = uuid4()
            api.uow.commit()
        raise RuntimeError("interrupted fixture")
    with database.session_factory() as session:
        for key in (AggregateRun.id, AggregateRunEvent.run_id, AggregateRunGroup.run_id):
            assert set(session.scalars(select(key).where(key.in_(ids | {other})))) == {other}


@pytest.mark.parametrize("idle", [301, 60])
def test_lost_worker_after_claim_preserves_confirmed_time_and_input(context, monkeypatch, idle):
    from app.models import AggregateSchedule

    database, catalog, _, _ = context
    actor, card, identity, start = staged_online(context, monkeypatch)

    class ProcessLost(BaseException):
        pass

    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        assert api.advance(card.id)["state"] == "progress"
        assert api.advance(card.id)["state"] == "progress"
        row = api.repository.run(identity)
        used, generation = row.elapsed, row.generation
        assert used > 0 and row.position == 2
        api.uow.rollback()
        commit = api.uow.commit

        def crash():
            commit()
            raise ProcessLost

        monkeypatch.setattr(api.uow, "commit", crash)
        with pytest.raises(ProcessLost):
            api.advance(card.id)

    late = write_event(context, start.isoformat(), offset=3, value=9)
    with database.session_factory.begin() as session:
        from types import SimpleNamespace
        row = session.get(AggregateRun, identity)
        assert row.owner and row.position == 2 and row.generation == generation
        stale = SimpleNamespace(id=identity, owner=row.owner, generation=row.generation, position=2)
        row.touched -= timedelta(seconds=idle)
        row.active_from -= timedelta(seconds=idle)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        if idle == 60:
            for action in ("pause", "pause", "unpause", "unpause"):
                api.aggregate_command(card.id, actor, uuid4().hex, action)
                assert api.repository.run(identity).elapsed == pytest.approx(used)
        assert api.card(card.id).current_attempt.elapsed_seconds == pytest.approx(used)
        assert api.advance(card.id)["state"] == "progress"
        row = api.repository.run(identity)
        assert row.position == 3 and row.generation == generation and used <= row.elapsed < 48
        with pytest.raises(DomainError, match="передан"):
            aggregate_runs.checked(api.repository, stale)
        api.uow.rollback()
        result = api.advance(card.id)
        assert result["calculation_status"] == "computed"
        point = session.get(WorkingWindowPoint, result["point_id"])
        assert point.event_count == 3 and point.features[0]["value"] == 6
        assert session.get(AggregateSchedule, card.schedule_id).next_index == 2
        assert session.scalar(select(func.count()).select_from(AggregateClosure).where(
            AggregateClosure.schedule_id == card.schedule_id)) == 1
        assert late not in session.scalars(select(AggregateMembership.event_id).where(
            AggregateMembership.closure_id == point.id)).all()


@pytest.mark.parametrize(("cause", "exhausted"), [
    (aggregate_runs.DISK_ERROR, False), (aggregate_runs.DISK_ERROR, True),
    ("archive_unavailable", True), ("archive_corrupt", True),
])
def test_storage_failure_is_not_elapsed_time(context, monkeypatch, cause, exhausted):
    from app.models import AggregateSchedule

    database, catalog, _, _ = context
    actor, card, identity, _ = staged_online(context, monkeypatch)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        with monkeypatch.context() as patch:
            if cause == aggregate_runs.DISK_ERROR:
                patch.setattr(aggregate_runs, "MAX_INPUT_BYTES", 1)
            else:
                def unavailable(*args, **kwargs):
                    raise DomainError(cause, "archive", 503)
                patch.setattr(api.repository.archive, "aggregate_pages", unavailable)
            with pytest.raises(DomainError) as failure:
                api.advance(card.id)
            assert failure.value.code == cause
        api.record_worker_error(card.id, cause)
        row = api.repository.run(identity, lock=True)
        if exhausted:
            row.elapsed = 48
        used = row.elapsed
        api.uow.commit()
        for _ in range(2):
            with pytest.raises(DomainError) as blocked:
                api.advance(card.id)
            assert blocked.value.code == cause
        assert api.card(card.id).last_error == cause
        assert card.id not in api.due()
        assert api.repository.run(identity).elapsed == used
        assert session.get(AggregateSchedule, card.schedule_id).next_index == 1
        assert not session.scalar(select(AggregateClosure).where(AggregateClosure.schedule_id == card.schedule_id))
        assert not session.scalar(select(WorkingWindowPoint).where(WorkingWindowPoint.schedule_id == card.schedule_id))
        api.uow.rollback()
        api.aggregate_command(card.id, actor, uuid4().hex, "pause")
        api.aggregate_command(card.id, actor, uuid4().hex, "unpause")
        assert card.id in api.due()
        api.uow.rollback()
        for _ in range(10):
            result = api.advance(card.id)
            if result["state"] == "closed":
                break
        assert result["calculation_status"] == "computed"
        assert session.get(WorkingWindowPoint, result["point_id"]).event_count == 3
        assert session.get(AggregateSchedule, card.schedule_id).next_index == 2


def test_live_owner_outlasts_preview_ttl_and_abandoned_pause_expires(context, monkeypatch):
    database, catalog, _, _ = context
    actor, body = uuid4(), sample(context, False)
    monkeypatch.setattr(aggregate_runs, "FIRST_PAGE", 2)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        identity = api.start_preview(body, actor)["id"]
        api.advance_preview(identity)
        api.advance_preview(identity)
        row = api.repository.run(identity, lock=True)
        now = api.repository.execution_now()
        row.created = now - aggregate_runs.TTL
        ticket = aggregate_runs.claim(row, now)
        row.expires = now
        api.uow.commit()
        while api.repository.sweep_runs(2):
            api.uow.commit()
        assert api.preview_status(identity, actor)["processed_events"] == 2
        row = aggregate_runs.checked(api.repository, ticket)
        aggregate_runs.release(row, api.repository.execution_now())
        api.uow.commit()
        api.preview_status(identity, actor, "pause")
        row = api.repository.run(identity)
        assert row.expires == row.touched + aggregate_runs.TTL
        assert identity not in api.preview_due(50, set())
        api.preview_status(identity, actor, "resume")
        row = api.repository.run(identity, lock=True)
        row.expires = api.repository.execution_now() + timedelta(minutes=5)
        touched = row.touched
        api.uow.commit()
        assert api.preview_status(identity, actor)["state"] == "queued"
        row = api.repository.run(identity)
        assert row.touched == touched and row.expires > touched + timedelta(hours=23)
        assert identity in api.preview_due(50, set())
        api.advance_preview(identity)
        assert api.preview_status(identity, actor)["result"].features[0].value == 6
        row = api.repository.run(identity, lock=True)
        row.expires = api.repository.execution_now()
        api.uow.commit()
        with pytest.raises(DomainError, match="недоступна"):
            api.preview_status(identity, actor)
        assert api.repository.sweep_runs(2)
        api.uow.commit()
        assert session.scalar(select(func.count()).select_from(AggregateRunEvent).where(
            AggregateRunEvent.run_id == identity)) == 1
        while api.repository.sweep_runs(2):
            api.uow.commit()
        assert api.repository.run(identity) is None


@pytest.mark.parametrize("action", ["pause", "cancel"])
def test_locked_preview_command_is_not_accepted(context, action):
    from time import monotonic

    database, catalog, _, _ = context
    actor, body = uuid4(), sample(context, False)
    with database.session_factory() as session, database.session_factory() as holding:
        api = build_aggregate_service(session, catalog)
        identity = api.start_preview(body, actor)["id"]
        try:
            assert holding.get(AggregateRun, identity, with_for_update=True).state == "queued"
            started = monotonic()
            with pytest.raises(DomainError) as rejected:
                api.preview_status(identity, actor, action)
            assert monotonic() - started < 4
            assert rejected.value.code == "preview_command_not_saved"
        finally:
            holding.rollback()
        status = api.preview_status(identity, actor)
        assert status["state"] == "queued" and not status["error"]
        receipt = api.preview_status(identity, actor, action)
        assert receipt["state"] == ("paused" if action == "pause" else "discard")
        if action == "pause":
            assert api.preview_status(identity, actor)["state"] == "paused"
            api.preview_status(identity, actor, "cancel")
        else:
            with pytest.raises(DomainError, match="Проба недоступна"):
                api.preview_status(identity, actor)


@pytest.mark.parametrize("committed", [True, False])
def test_preview_unknown_commit_is_resolved_by_read(context, monkeypatch, committed):
    database, catalog, _, _ = context
    actor, body = uuid4(), sample(context, False)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        identity = api.start_preview(body, actor)["id"]
        commit = api.uow.commit

        def lost_reply():
            if committed:
                commit()
            raise ConnectionError("lost reply")

        with monkeypatch.context() as patch:
            patch.setattr(api.uow, "commit", lost_reply)
            with pytest.raises(DomainError) as uncertain:
                api.preview_status(identity, actor, "pause")
            assert uncertain.value.code == "preview_command_unknown"
        assert api.preview_status(identity, actor)["state"] == ("paused" if committed else "queued")
        # A queued preview outlives its source. Do not let the next worker
        # scenario pick up this fixture when the simulated commit failed.
        api.preview_status(identity, actor, "cancel")
        assert identity not in api.preview_due(100, set())


@pytest.mark.parametrize("command", ["pause", "cancel", "create", "pause_groups"])
def test_preview_stop_releases_only_slot_before_delayed_sql(context, monkeypatch, command):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from time import monotonic, sleep

    from sqlalchemy import text

    from app.repositories.sqlalchemy.aggregates import SqlAlchemyAggregateRepository
    from app.services.implementations.aggregate_worker import AggregateWorker

    database, catalog, _, _ = context
    actor, body = uuid4(), sample(context, command == "pause_groups")
    monkeypatch.setattr(aggregate_runs, "FIRST_PAGE", 2)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        identity = api.start_preview(body, actor)["id"]
        api.advance_preview(identity)
        api.advance_preview(identity)
        partial = api.preview_status(identity, actor)
        assert partial["processed_events"] == 2
        empty = body.model_copy(update={"window_start_utc": body.window_start_utc - timedelta(minutes=1)})
        short = api.start_preview(empty, actor)["id"]
        api.advance_preview(short)

    original = SqlAlchemyAggregateRepository.run_statistics
    group_rows = SqlAlchemyAggregateRepository.run_entities
    inside = Event()
    exited = Event()

    def delayed(repository, ticket, *args):
        if ticket.id == identity and not inside.is_set() and command != "pause_groups":
            inside.set()
            try:
                repository.session.execute(text("SELECT pg_sleep(15)"))
            finally:
                exited.set()
        return original(repository, ticket, *args)

    def groups(repository, ticket, stop, compiled, field, budget):
        excluded, rows = group_rows(repository, ticket, stop, compiled, field, budget)

        def waiting():
            try:
                inside.set()
                until = monotonic() + 15
                while monotonic() < until:
                    budget.check()
                    sleep(.01)
                yield from rows
            finally:
                exited.set()

        return (excluded, waiting()) if ticket.id == identity and not inside.is_set() else (excluded, rows)

    monkeypatch.setattr(SqlAlchemyAggregateRepository, "run_statistics", delayed)
    monkeypatch.setattr(SqlAlchemyAggregateRepository, "run_entities", groups)
    worker = AggregateWorker(database.session_factory, build_aggregate_service, catalog, Event(), processes=1)
    with ThreadPoolExecutor(max_workers=1) as executor, database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        worker.tick(executor)
        assert inside.wait(3)
        assert ("preview", short) in {job.aggregate_id for job in worker.admission.ready}
        # Allow several checks while the real SQL is running.
        sleep(.35)
        row = api.repository.run(identity)
        assert row.touched > row.active_from and row.position == 2
        api.uow.rollback()
        began = monotonic()
        if command == "create":
            request = CreateAggregateRequest(**body.model_dump(), name="Early", preview_id=identity,
                rule_hash=partial["result"].rule_hash)
            assert api.create(request, actor, uuid4().hex)
        else:
            state = api.preview_status(identity, actor, "cancel" if command == "cancel" else "pause")
            assert state["state"] == ("discard" if command == "cancel" else "paused")
            assert exited.is_set()
        worker.pending[("preview", identity)].result(timeout=3)
        assert exited.is_set()
        assert not session.scalar(text("""
            SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()
            AND state='active' AND query='SELECT pg_sleep(15)'
        """))
        worker.tick(executor)
        worker.pending[("preview", short)].result(timeout=3)
        assert api.preview_status(short, actor)["state"] == "complete"
        assert monotonic() - began < 6
        if command.startswith("pause"):
            after = api.preview_status(identity, actor)
            assert after["state"] == "paused" and after["processed_events"] == 2
            assert after["result"].features == partial["result"].features
            api.preview_status(identity, actor, "resume")
            api.advance_preview(identity)
            result = api.preview_status(identity, actor)
            assert result["state"] == "complete" and result["processed_events"] == 3
            if command == "pause":
                assert result["result"].features[0].value == 6
            else:
                assert result["result"].entity_total == 3
            api.preview_status(identity, actor, "cancel")
        while api.repository.sweep_runs(2):
            api.uow.commit()
        assert not api.repository.run(identity)
        assert not session.scalar(select(AggregateRunEvent.run_id).where(AggregateRunEvent.run_id == identity))


def test_long_live_query_exhausts_real_remaining_time(context, monkeypatch):
    from sqlalchemy import text

    database, catalog, _, _ = context
    _, card, identity, _ = staged_online(context, monkeypatch)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        assert api.advance(card.id)["state"] == "progress"
        row = api.repository.run(identity, lock=True)
        row.elapsed = 46.5
        api.uow.commit()
        entered = []

        def slow(*args):
            entered.append(True)
            session.execute(text("SELECT pg_sleep(8)"))
            pytest.fail("active query exceeded the remaining budget")

        monkeypatch.setattr(api.repository, "run_statistics", slow)
        try:
            result = api.advance(card.id)
        except DomainError as exc:
            # A server statement timeout can round down to the prior
            # millisecond. Reconciliation must keep the original attempt.
            assert exc.code in {"aggregate_timeout", "aggregate_retry_required"}
            assert api.repository.run(identity).elapsed >= 47.9
            api.uow.rollback()
            result = api.advance(card.id)
        assert entered
        assert result["calculation_status"] == "uncomputed"
        assert result["execution"]["calculation_reason"] == "execution_budget_exceeded"
        assert result["execution"]["elapsed_seconds"] >= 48


def test_abandoned_paused_preview_expires_but_live_owner_can_create(context, monkeypatch):
    database, catalog, _, _ = context
    actor, body = uuid4(), sample(context, False)
    monkeypatch.setattr(aggregate_runs, "FIRST_PAGE", 2)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        for abandoned in (True, False):
            identity = api.start_preview(body, actor)["id"]
            api.advance_preview(identity)
            api.advance_preview(identity)
            if abandoned:
                api.preview_status(identity, actor, "pause")
            row = api.repository.run(identity, lock=True)
            now = api.repository.execution_now()
            if not abandoned:
                aggregate_runs.claim(row, now)
            row.expires = now
            request = CreateAggregateRequest(**body.model_dump(), name="Expiry", preview_id=identity,
                rule_hash=row.proof["rule_hash"])
            api.uow.commit()
            if abandoned:
                with pytest.raises(DomainError, match="недоступна"):
                    api.preview_status(identity, actor, "resume")
                with pytest.raises(DomainError, match="результат"):
                    api.create(request, actor, uuid4().hex)
                while api.repository.sweep_runs(2):
                    api.uow.commit()
                assert api.repository.run(identity) is None
            else:
                assert api.create(request, actor, uuid4().hex)
                assert api.repository.run(identity).state == "discard"
                assert not api.repository.sweep_runs(2)


@pytest.mark.parametrize("finish", ["create", "resume"])
def test_pause_after_owner_lost_confirms_on_read(context, monkeypatch, finish):
    database, catalog, _, _ = context
    actor, body = uuid4(), sample(context, False)
    monkeypatch.setattr(aggregate_runs, "FIRST_PAGE", 2)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        identity = api.start_preview(body, actor)["id"]
        api.advance_preview(identity)
        api.advance_preview(identity)
        run = api.repository.run(identity, lock=True)
        ticket = aggregate_runs.claim(run, api.repository.execution_now())
        api.uow.commit()
        with pytest.raises(DomainError) as waiting:
            api.preview_status(identity, actor, "pause")
        assert waiting.value.code == "preview_stopping"
        pending = api.preview_status(identity, actor)
        assert pending["error"] == "preview_stopping" and pending["result"] is None
        row = api.repository.run(identity, lock=True)
        row.touched -= timedelta(seconds=301)
        row.active_from -= timedelta(seconds=301)
        api.uow.commit()
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        paused = api.preview_status(identity, actor)
        assert paused["state"] == "paused" and paused["processed_events"] == 2
        assert api.repository.run(identity).elapsed == ticket.elapsed
        with pytest.raises(DomainError):
            aggregate_runs.checked(api.repository, ticket)
        api.uow.rollback()
        if finish == "create":
            request = CreateAggregateRequest(**body.model_dump(), name="Restored",
                preview_id=identity, rule_hash=paused["result"].rule_hash)
            assert api.create(request, actor, uuid4().hex)
        else:
            api.preview_status(identity, actor, "resume")
            api.advance_preview(identity)
            assert api.preview_status(identity, actor)["result"].features[0].value == 6


@pytest.mark.parametrize("action", ["pause", "cancel"])
def test_preview_stop_interrupts_locked_input_copy(context, monkeypatch, action):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from time import monotonic

    from sqlalchemy import text

    from app.repositories.sqlalchemy.aggregates import SqlAlchemyAggregateRepository

    database, catalog, _, _ = context
    actor, body = uuid4(), sample(context, False)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        identity = api.start_preview(body, actor)["id"]
        short = api.start_preview(body.model_copy(update={
            "window_start_utc": body.window_start_utc - timedelta(minutes=1)}), actor)["id"]
        api.advance_preview(short)

    entered = Event()
    append = SqlAlchemyAggregateRepository.append_input

    def writing(*args):
        entered.set()
        return append(*args)

    def advance(key):
        with database.session_factory() as session:
            return build_aggregate_service(session, catalog).advance_preview(key)

    monkeypatch.setattr(SqlAlchemyAggregateRepository, "append_input", writing)
    with ThreadPoolExecutor(max_workers=1) as slot, database.session_factory() as holding:
        holding.execute(text("LOCK TABLE logs.aggregate_run_events IN SHARE MODE"))
        try:
            work = slot.submit(advance, identity)
            assert entered.wait(3)
            queued = slot.submit(advance, short)
            until = monotonic() + 2
            while not holding.scalar(text("""
                SELECT count(*) FROM pg_locks WHERE relation='logs.aggregate_run_events'::regclass
                AND mode='RowExclusiveLock' AND NOT granted
            """)):
                assert monotonic() < until
            with database.session_factory() as session:
                api = build_aggregate_service(session, catalog)
                began = monotonic()
                result = api.preview_status(identity, actor, action)
                assert monotonic() - began < 4
                assert result["state"] == ("paused" if action == "pause" else "discard")
                assert work.result(timeout=1)["state"] == result["state"]
                assert queued.result(timeout=3)["state"] == "progress"
                assert api.preview_status(short, actor)["state"] == "complete"
                assert not session.scalar(select(AggregateRunEvent.run_id).where(
                    AggregateRunEvent.run_id == identity))
        finally:
            holding.rollback()
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        if action == "pause":
            assert api.repository.run(identity).prepared == 0
            api.preview_status(identity, actor, "resume")
            advance(identity)
            advance(identity)
            assert api.preview_status(identity, actor)["result"].features[0].value == 6
            api.preview_status(identity, actor, "cancel")
        while api.repository.sweep_runs(2):
            api.uow.commit()
        assert api.repository.run(identity) is None
