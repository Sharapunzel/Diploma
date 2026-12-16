"""One ordered transition at the history/online boundary on a real PostgreSQL grid."""
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, text
from test_entity_detector_worker import FixedModels, add_window
from test_event_archive_db import bulk_service, context, copy_all, migrated, services, write_event

from app.adapters.detector_lock import DetectorSessionLock
from app.aggregate_composition import build_aggregate_service
from app.aggregation.entities import entity_key
from app.core.errors import DomainError
from app.detection.contracts import DetectionError, digest
from app.detector_composition import build_detector_service
from app.ecs import PackagedEcsCatalog
from app.models import (
    Aggregate,
    AggregateClosure,
    AggregateEntity,
    AggregateHistorySpan,
    AggregateSchedule,
    AggregateWindowAttempt,
    Detector,
    DetectorEntityState,
    DetectorOutcome,
    EventArchiveEvent,
    EventArchiveTombstone,
    Finding,
    ParsedLog,
    Source,
    SourceStorageTally,
)
from app.schemas.parsed_logs import ParsedLogBulkDeleteRequest

__all__ = ["context", "migrated"]


@pytest.fixture
def gap():
    return 1


@pytest.fixture
def chosen():
    return None


@pytest.fixture
def transition():
    return None


@pytest.fixture
def materialized():
    return True


@pytest.fixture(params=["general", "entity"])
def series(context, request, gap, chosen, transition, materialized):
    database, source, _, _ = context
    catalog = PackagedEcsCatalog.load()
    kind = request.param
    general = kind == "general"
    anchor = (datetime.now(UTC) - timedelta(days=12)).replace(microsecond=0)
    unit = timedelta(seconds=300)
    if transition is not None:
        anchor = transition - 2012 * unit
    schedule, aggregate = uuid4(), uuid4()
    key = entity_key(source, "user.name", "string", '"alice"')
    keys = {"source_id": source, "alice": key}
    keys["bob"] = entity_key(source, "user.name", "string", '"bob"')
    rule = {"features": [{"key": "bytes", "name": "Bytes", "op": "sum", "field": "network.bytes"}],
            "where": {"op": "eq", "field": "event.action", "value": "logout"}}
    online = 2012 + gap
    with database.session_factory.begin() as session:
        session.add(AggregateSchedule(id=schedule, source_identity=source, anchor_utc=anchor,
            duration_seconds=300, next_index=online + 2 if materialized else online, started=False, semantic_basis="event_time",
            bootstrap_at=anchor + online * unit, online_start_index=online))
        session.flush()
        saved = Aggregate(id=aggregate, schedule_id=schedule, name="Synthetic tail",
            source_identity=source, source_name="Source", source_type="kafka", rule=rule,
            rule_hash=digest(rule), original_boundary=anchor.isoformat(), timezone="UTC",
            created_at=anchor, created_by=UUID(int=1), state="active", request_key=uuid4().hex,
            request_hash=digest({"id": str(aggregate)}), semantic_basis="event_time",
            execution_mode="current", kind=kind, entity_field=None if general else "user.name")
        session.add(saved)
        session.flush()
        if not general:
            session.add(AggregateEntity(aggregate_id=aggregate, entity_key=keys["bob"],
                value_type="string", value_json='"bob"'))
            session.add(AggregateEntity(aggregate_id=aggregate, entity_key=key,
                value_type="string", value_json='"alice"'))
        build_aggregate_service(session, catalog).repository.add_retention_state(saved, anchor, enabled=False)
        session.flush()

    def close(index, name="alice"):
        with database.session_factory.begin() as session:
            closure, points = add_window(session, aggregate, schedule, anchor, keys, index, (name,) if name else (),
                duration=300, online=online, general=general)
            return closure if general or not name else points[name]

    lock = DetectorSessionLock(database.engine.url.render_as_string(hide_password=False))
    pid = lock.acquire()
    assert pid
    models = FixedModels()
    try:
        with database.session_factory() as session:
            owner = build_detector_service(session, catalog).acquire_owner(uuid4(), pid)

        def restart():
            nonlocal owner
            next_pid = lock.acquire()
            assert next_pid
            with database.session_factory() as session:
                owner = build_detector_service(session, catalog).acquire_owner(uuid4(), next_pid)
                service(session).recover(identity)

        def service(session):
            return build_detector_service(session, catalog, owner, models=models)

        with database.session_factory() as session:
            api = service(session)
            identity = api.command("create", UUID(int=1), uuid4().hex, payload={
                "aggregate_id": str(aggregate), "name": "History tail", "kind": kind,
                **({"evaluation_mode": "custom", "evaluation_start_utc": (anchor + chosen * unit).isoformat()}
                   if chosen is not None else {}),
                "history_k": None if general else 2, "history_mode": "manual",
                "history_start_utc": (anchor + (2007 if general else 2005) * unit).isoformat(),
                "history_end_utc": (anchor + 2011 * unit).isoformat(),
                "config": {"trees": 4, "sample_size": 2, "output_after": 2, "seed": 42,
                           "adaptation_mode": "fixed"}})["detector_id"]
            with pytest.raises(DetectionError, match="aggregate_not_started"):
                api.start(identity)
            build_aggregate_service(session, catalog).aggregate_command(aggregate, UUID(int=1), uuid4().hex, "start")
            for i in range(2005, 2012):
                close(i)
            following = [close(online), close(online + 1)] if materialized else []
            api.start(identity)
            api.begin_start(identity)
            prepared = api.prepare_warmup(identity)
            assert prepared["state"] == "prepared", prepared
            assert prepared["plan"]["evaluation_start_index"] == (chosen or 2011)
            assert api.warmup(identity)["state"] == "ready"
            if chosen is None:
                assert api.advance_one(identity)["state"] == "evaluated"
            assert api.advance_one(identity)["reason"] == "history_tail_pending"
        yield SimpleNamespace(db=database, source=source, schedule=schedule, aggregate=aggregate,
            restart=restart, unit=unit, api=service, identity=identity, following=following, online=online, close=close, models=models,
            key=None if general else key, start=anchor + 2012 * unit, end=anchor + online * unit)
    finally:
        lock.close()


def advance(s):
    with s.db.session_factory() as session:
        return s.api(session).advance_one(s.identity)


def progress(s, **values):
    with s.db.session_factory.begin() as session:
        schedule = session.get(AggregateSchedule, s.schedule)
        for key, value in values.items():
            setattr(schedule, key, value)


def snapshot(s):
    with s.db.session_factory() as session:
        detector = session.get(Detector, s.identity)
        states = session.scalars(select(DetectorEntityState.state).where(
            DetectorEntityState.detector_id == s.identity)).all()
        findings = session.scalars(select(Finding.id).where(Finding.detector_id == s.identity)).all()
        return detector.checkpoint, states, findings, s.models.restores


@pytest.mark.parametrize("gap", [1, 4])
def test_pending_work_then_single_atomic_skip_and_ordered_restart(series, gap):
    s = series
    assert s.online == 2012 + gap
    before = snapshot(s)
    progress(s, scan_cycle=1, scan_after=uuid4())
    assert advance(s)["reason"] == "history_tail_pending"
    progress(s, scan_after=None)
    with s.db.session_factory.begin() as session:
        session.add(AggregateHistorySpan(aggregate_id=s.aggregate, cohort_key="f" * 64, first_index=2011,
            last_index=2011, next_index=2011, load_start=s.start, load_end=s.end, coordinates={}))
    assert advance(s)["reason"] == "history_tail_pending"
    with s.db.session_factory.begin() as session:
        session.get(AggregateHistorySpan, (s.aggregate, "f" * 64)).next_index = 2012
        session.add(AggregateWindowAttempt(schedule_id=s.schedule, aggregate_id=s.aggregate,
            execution_generation=0, attempt_id=uuid4(), window_index=2012, origin="initial_history",
            start_utc=s.start, end_utc=s.end, started_at=s.start, deadline_at=s.start + timedelta(seconds=10),
            hard_budget_seconds=10, state="retryable"))
    assert advance(s)["reason"] == "history_tail_pending"
    with s.db.session_factory.begin() as session:
        session.delete(session.get(AggregateWindowAttempt, s.schedule))
        session.get(Aggregate, s.aggregate).last_error = "temporary_unavailable"
    assert advance(s)["reason"] == "history_tail_pending"
    with s.db.session_factory.begin() as session:
        session.get(Aggregate, s.aggregate).last_error = None
    progress(s, paused=True)
    assert advance(s)["state"] == "waiting"
    progress(s, paused=False)
    assert advance(s) == {"state": "skipped", "reason": "empty_history_tail", "point_id": None, "finding": None}
    assert snapshot(s) == before
    with s.db.session_factory() as session:
        api = s.api(session)
        card = api.public_card(s.identity)
        assert card.last_evaluated.index == 2011
        skipped = card.last_consumed
        assert skipped.origin == skipped.reason.code == "empty_history_tail"
        assert (skipped.start_utc, skipped.end_utc) == (s.start, s.end)
        assert api.public_list(aggregate_id=s.aggregate).items[0].last_consumed == skipped
        assert api.state(s.identity)["diagnostics"]["last_consumed"]["outcome"]["reason"] == skipped.origin
        activity = api.public_activity(s.identity, s.start, s.end, None, None, 100, entity_key=s.key)
        assert len(activity.items) == 1
        item = activity.items[0]
        assert item.kind == "skipped" and item.reason == skipped.reason.message and item.empty_window
        assert item.actual is item.expected is item.finding_id is None
        assert not session.scalar(select(AggregateClosure.origin_point_id).where(
            AggregateClosure.schedule_id == s.schedule, AggregateClosure.window_index == 2012))
    for point in s.following:
        result = advance(s)
        assert result["point_id"] == point and result["state"] == "evaluated"
    assert advance(s)["state"] == "waiting"
    with s.db.session_factory() as session:
        rows = session.scalars(select(DetectorOutcome).where(
            DetectorOutcome.detector_id == s.identity).order_by(DetectorOutcome.revision)).all()
        assert [row.window_index for row in rows] == [2011, s.online - 1, s.online, s.online + 1]
        assert rows[1].working_point_id is None and rows[1].data["first_index"] == 2012


def test_event_in_hot_overlap_archive_and_missing_coordinates_blocks_skip(series, context):
    s = series
    progress(s, scan_cycle=1)
    identity = write_event(context, s.start, action="login")
    assert advance(s)["state"] == "waiting"
    session, archive, _, _ = services(context, allow_release=True)
    with session:
        assert copy_all(archive, s.source) == 1
        assert advance(s)["state"] == "waiting"
        assert archive.release_hot(s.source, 1) == 1
    assert advance(s)["state"] == "waiting"
    with s.db.session_factory.begin() as session:
        assert session.get(ParsedLog, identity) is None
        session.get(EventArchiveEvent, identity).backend_processed_at = None
    assert advance(s)["state"] == "waiting"
    with s.db.session_factory() as session:
        assert session.get(Detector, s.identity).consumed_index == 2011


def test_deleted_interval_and_manual_stop_never_advance(series):
    s = series
    progress(s, scan_cycle=1)
    with s.db.session_factory.begin() as session:
        session.add(EventArchiveTombstone(event_id=uuid4(), source_identity=s.source, event_time=s.start))
    assert advance(s)["state"] == "waiting"
    with s.db.session_factory() as session:
        assert session.get(Detector, s.identity).consumed_index == 2011
    with s.db.session_factory() as session:
        api = s.api(session)
        api.stop(s.identity)
    with pytest.raises(DetectionError, match="execution_not_authorized"):
        advance(s)
    with s.db.session_factory() as session:
        assert session.get(Detector, s.identity).execution_state == "stopped"


@pytest.mark.parametrize("concurrent", ["event", "closure"])
def test_rechecks_evidence_at_publication(series, context, monkeypatch, concurrent):
    s = series
    progress(s, scan_cycle=1)
    write_event(context, s.end)
    with s.db.session_factory() as session:
        api = s.api(session)
        original = api._lock
        published = []

        def race(*args, **kwargs):
            published.append(s.close(2012) if concurrent == "closure" else write_event(context, s.start))
            return original(*args, **kwargs)

        monkeypatch.setattr(api, "_lock", race)
        assert api.advance_one(s.identity)["state"] == "waiting"
    assert len(published) == 1
    if concurrent == "closure":
        assert advance(s)["point_id"] == published[0]
    else:
        assert advance(s)["state"] == "waiting"


@pytest.mark.parametrize("gap", [4])
@pytest.mark.parametrize("chosen", [2014, 2015])
def test_custom_start_consumes_only_selected_suffix(series, chosen):
    s = series
    progress(s, scan_cycle=1)
    before = snapshot(s)
    assert advance(s)["reason"] == "empty_history_tail"
    assert snapshot(s) == before
    with s.db.session_factory() as session:
        card = s.api(session).public_card(s.identity)
        assert card.last_evaluated is None
        assert card.last_consumed.index == 2015
        assert (card.last_consumed.start_utc, card.last_consumed.end_utc) == (
            s.start + (chosen - 2012) * s.unit, s.end)
    s.restart()
    for point in s.following:
        assert advance(s)["point_id"] == point
    assert advance(s)["state"] == "waiting"
    with s.db.session_factory() as session:
        rows = session.scalars(select(DetectorOutcome).where(
            DetectorOutcome.detector_id == s.identity).order_by(DetectorOutcome.revision)).all()
        assert [row.window_index for row in rows] == [2015, 2016, 2017]
        assert rows[0].data["first_index"] == chosen


def bulk_remove(s, **bounds):
    with s.db.session_factory() as session:
        result = bulk_service(session).delete_many(ParsedLogBulkDeleteRequest(source_id=s.source, **bounds))
        assert result.deleted_count == 1


@pytest.mark.parametrize("gap", [4])
def test_bulk_loss_keeps_cursor(series, context):
    s = series
    event = write_event(context, s.start, action="logout", extra_ecs={"user": {"name": "alice"}})
    bulk_remove(s, timestamp_from=s.start, timestamp_to=s.end)
    with s.db.session_factory() as session:
        assert session.get(ParsedLog, event) is None
    progress(s, scan_cycle=1)
    assert advance(s)["reason"] == "history_tail_pending"
    with s.db.session_factory() as session:
        assert session.get(Detector, s.identity).consumed_index == 2011
        assert session.get(EventArchiveTombstone, event).event_time == s.start


@pytest.mark.parametrize("gap", [4])
@pytest.mark.parametrize("series", ["entity"], indirect=True)
def test_late_closure_inside_consumed_range_does_not_invent_entity_absence(series):
    s = series
    progress(s, scan_cycle=1)
    assert advance(s)["reason"] == "empty_history_tail"
    before = snapshot(s)
    s.close(2013, "bob")
    with s.db.session_factory() as session:
        api = s.api(session)
        for start, end in [(s.start, s.end), (s.start + s.unit, s.end - s.unit)]:
            page = api.public_activity(s.identity, start, end, None, None, 100, entity_key=s.key)
            assert [item.index for item in page.items] == [2015]
            assert page.next_before is None
    assert snapshot(s) == before
    for point in s.following:
        assert advance(s)["point_id"] == point
    s.close(2018, "bob")
    advance(s)
    with s.db.session_factory() as session:
        api = s.api(session)
        before = None
        indices = []
        while True:
            page = api.public_activity(s.identity, s.start, s.end + 3 * s.unit, None, before, 1, entity_key=s.key)
            assert len(page.items) == 1
            indices.append(page.items[0].index)
            if indices == [2018]:
                assert "отсутствовала" in page.items[0].reason
            if page.next_before is None:
                break
            assert len(indices) < 5
            before = page.next_before
        assert indices == [2018, 2017, 2016, 2015]


@pytest.mark.parametrize("reason", ["crash_recovery", "manual_resume", "aggregate_resume"])
def test_recovery_at_historical_deadline_covers_late_finding(series, reason):
    s = series
    with s.db.session_factory() as session:
        api = s.api(session)
        assert session.scalar(select(Finding.late).where(Finding.detector_id == s.identity)) is False
        session.rollback()
        now = s.end + timedelta(seconds=60) if reason == "crash_recovery" else s.end
        read = api.repository.lock_context
        api.repository.lock_context = lambda key: {**read(key), "now": now}
        if reason == "aggregate_resume":
            aggregates = build_aggregate_service(session, PackagedEcsCatalog.load())
            aggregates.repository.now = lambda: now
            for action in ("pause", "unpause"):
                aggregates.aggregate_command(s.aggregate, UUID(int=1), uuid4().hex, action)
        elif reason == "manual_resume":
            api.stop(s.identity)
            api.start(s.identity)
            api.begin_start(s.identity)
            api.resume(s.identity)
        else:
            api.recover(s.identity)
        rows = api.repository.recovery(s.identity)
        assert {(row["first_index"], row["last_index"], row["reason"]) for row in rows} == {
            (2012, 2012, reason)}
    s.close(2012)
    assert advance(s)["state"] == "evaluated"
    with s.db.session_factory() as session:
        card = s.api(session).public_card(s.identity)
        assert card.last_evaluated.late
        finding = session.scalar(select(Finding).where(
            Finding.detector_id == s.identity, Finding.late.is_(True)))
        assert finding and finding.data["recovery"][0]["reason"] == reason


@pytest.mark.parametrize("case", ["right", "other", "unknown", "processed", "legacy", "baseline", "release"])
def test_loss_proof_is_specific_to_source_and_event_time(series, context, case):
    s = series
    now = datetime.now(UTC)
    if case in {"legacy", "baseline"}:
        with s.db.session_factory.begin() as session:
            session.add(SourceStorageTally(source_id=s.source, deleted_events=int(case == "legacy"),
                baseline_complete=case != "baseline"))
    elif case == "other":
        other = uuid4()
        with s.db.session_factory.begin() as session:
            session.add(Source(id=other, connection_id=context[2], name="Other",
                topic_name=str(other), is_enabled=True))
        write_event((s.db, other, *context[2:]), s.start)
        with s.db.session_factory() as session:
            assert bulk_service(session).delete_many(ParsedLogBulkDeleteRequest(source_id=other)).deleted_count == 1
    elif case == "release":
        event = write_event(context, s.end)
        session, archive, _, _ = services(context, allow_release=True)
        with session:
            assert copy_all(archive, s.source) == 1
            assert archive.release_hot(s.source, 1) == 1
            assert session.get(EventArchiveEvent, event)
            assert session.get(EventArchiveTombstone, event) is None
    else:
        stamp = {"right": s.end, "unknown": None, "processed": s.start}[case]
        event = write_event(context, stamp)
        bulk_remove(s, processed_from=now, processed_to=now + s.unit)
        with s.db.session_factory() as session:
            assert session.get(EventArchiveTombstone, event).event_time == stamp
            assert session.get(SourceStorageTally, s.source).deleted_events == 1
    progress(s, scan_cycle=1)
    expected = "empty_history_tail" if case in {"right", "other", "release"} else "history_tail_pending"
    assert advance(s)["reason"] == expected


def test_bulk_rollback_and_final_proof_lock(series, context, monkeypatch):
    s = series
    progress(s, scan_cycle=1)
    event = write_event(context, s.end)
    with s.db.session_factory() as session:
        service = bulk_service(session)

        def fail_commit():
            assert session.get(ParsedLog, event) is None
            assert session.get(EventArchiveTombstone, event).event_time == s.end
            raise RuntimeError("rollback")

        monkeypatch.setattr(service.unit_of_work, "commit", fail_commit)
        with pytest.raises(DomainError) as error:
            service.delete_many(ParsedLogBulkDeleteRequest(source_id=s.source))
        assert error.value.code == "internal_error"
        assert session.get(ParsedLog, event)
        assert session.get(EventArchiveTombstone, event) is None
        assert session.get(SourceStorageTally, s.source) is None
        assert service.archive.try_bulk_lock()
        try:
            assert advance(s)["reason"] == "history_tail_pending"
        finally:
            service.archive.unlock_bulk()
    assert advance(s)["reason"] == "empty_history_tail"


@pytest.mark.parametrize("gap", [4])
@pytest.mark.parametrize("chosen", [2014])
def test_custom_start_rechecks_earlier_loss_at_publication(series, context, monkeypatch):
    s = series
    progress(s, scan_cycle=1)
    with s.db.session_factory() as session:
        api = s.api(session)
        lock = api._lock

        def race(*args, **kwargs):
            write_event(context, s.start)
            bulk_remove(s)
            return lock(*args, **kwargs)

        monkeypatch.setattr(api, "_lock", race)
        assert api.advance_one(s.identity)["reason"] == "history_tail_pending"
        assert session.get(Detector, s.identity).consumed_index is None
    assert advance(s)["reason"] == "history_tail_pending"

@pytest.fixture(params=["UTC", "America/New_York"])
def zoned_session(series, request):
    with series.db.engine.connect() as connection:
        change = text("SELECT set_config('TimeZone', :zone, false)")
        previous = connection.scalar(text("SHOW TIME ZONE"))
        try:
            connection.execute(change, {"zone": request.param})
            assert connection.scalar(text("SHOW TIME ZONE")) == request.param
            connection.commit()
            with series.db.session_factory(bind=connection) as session:
                yield session
        finally:
            connection.rollback()
            connection.execute(change, {"zone": previous})
            assert connection.scalar(text("SHOW TIME ZONE")) == previous
            connection.commit()


# A five-minute closure ends exactly at the forward/backward jump in New York.
TRANSITIONS = [datetime(2026, 3, 8, 7, tzinfo=UTC), datetime(2026, 11, 1, 6, tzinfo=UTC)]


@pytest.mark.parametrize("transition", TRANSITIONS)
@pytest.mark.parametrize("gap", [4])
@pytest.mark.parametrize("chosen", [2014])
def test_custom_tail_across_offset_change(series, zoned_session):
    s = series
    api = s.api(zoned_session)
    progress(s, scan_cycle=1)
    before = snapshot(s)
    assert api.advance_one(s.identity)["reason"] == "empty_history_tail"
    assert snapshot(s) == before
    card = api.public_card(s.identity)
    assert card.last_evaluated is None
    assert (card.last_consumed.index, card.last_consumed.start_utc, card.last_consumed.end_utc) == (
        2015, s.start + 2 * s.unit, s.end)
    for point in s.following:
        assert api.advance_one(s.identity)["point_id"] == point
    assert api.advance_one(s.identity)["state"] == "waiting"
    rows = zoned_session.scalars(select(DetectorOutcome).where(
        DetectorOutcome.detector_id == s.identity).order_by(DetectorOutcome.revision)).all()
    assert [row.window_index for row in rows] == [2015, 2016, 2017]
    assert rows[0].data["first_index"] == 2014


@pytest.mark.parametrize("transition", TRANSITIONS)
@pytest.mark.parametrize("materialized", [False, True])
def test_queue_and_recovery_across_offset_change(series, zoned_session):
    s, session = series, zoned_session
    api = s.api(session)
    aggregates = build_aggregate_service(session, PackagedEcsCatalog.load())

    def database_instant(instant):
        stamp = session.scalar(text("SELECT CAST(:instant AS timestamptz)"), {"instant": instant})
        session.rollback()
        assert stamp.astimezone(UTC) == instant
        return stamp

    for name in ("read_context", "public_context", "worker_context", "lock_context"):
        read = getattr(api.repository, name)

        def fixed(key, read=read):
            return {**read(key), "now": now}

        setattr(api.repository, name, fixed)
    aggregates.repository.now = lambda: now
    online_deadline = s.end + 2 * s.unit
    for deadline, prior in [(s.end, 0), (online_deadline, 1)]:
        for delta in (-1, 0, 1):
            now = database_instant(deadline + timedelta(microseconds=delta))
            card = api.public_card(s.identity)
            summary = api.public_list(aggregate_id=s.aggregate).items[0]
            worker = api.worker_state(s.identity)["diagnostics"]
            assert card.backlog == summary.backlog == worker["backlog"] == prior + int(delta >= 0)
            diagnostics = api.state(s.identity)["diagnostics"]
            assert card.next_close_not_before_at == diagnostics["next_close_not_before_at"] == s.end
    now = database_instant(s.end + timedelta(minutes=1))
    for action in ("pause", "unpause"):
        aggregates.aggregate_command(s.aggregate, UUID(int=1), uuid4().hex, action)
    api.recover(s.identity)
    api.stop(s.identity)
    api.start(s.identity)
    api.begin_start(s.identity)
    api.resume(s.identity)
    rows = api.repository.recovery(s.identity)
    assert {(r["first_index"], r["last_index"], r["reason"]) for r in rows} == {
        (2012, 2012, reason) for reason in ("crash_recovery", "manual_resume", "aggregate_resume")}
    session.rollback()
    s.close(2012)
    assert api.advance_one(s.identity)["state"] == "evaluated"
    assert api.public_card(s.identity).last_evaluated.late
    now = database_instant(online_deadline)
    if s.following:
        point = s.following[0]
    else:
        point = s.close(s.online)
        progress(s, next_index=s.online + 1)
    assert api.advance_one(s.identity)["point_id"] == point
    assert not api.public_card(s.identity).last_evaluated.late
    finding = session.scalar(select(Finding).join(AggregateClosure,
        Finding.working_point_id == AggregateClosure.origin_point_id).where(
            Finding.detector_id == s.identity, AggregateClosure.window_index == s.online))
    assert finding and not finding.late and finding.data["recovery"] == []


@pytest.mark.parametrize("series", ["entity"], indirect=True)
def test_entity_card_explains_empty_window_and_first_observation(series):
    s = series
    s.close(2012, None)
    assert advance(s)["reason"] == "no_entities"
    with s.db.session_factory() as session:
        card = s.api(session).public_card(s.identity)
        assert card.last_evaluated.index == 2011
        assert card.last_consumed.index == 2012 and card.last_consumed.reason.code == "no_entities"
    for point in s.following:
        assert advance(s)["point_id"] == point
    s.close(2015, "bob")
    assert advance(s)["reason"] == "personal_warmup"
    with s.db.session_factory() as session:
        card = s.api(session).public_card(s.identity)
        assert card.last_evaluated.index == 2014
        assert card.last_consumed.index == 2015 and card.last_consumed.reason.code == "personal_warmup"
