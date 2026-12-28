"""Cross-check real RCF decisions on the same small event grid in four storage modes."""

import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from test_event_archive_db import copy_all, services
from test_event_time_pipeline import create, write_event

from app.adapters.detector_lock import DetectorSessionLock
from app.adapters.model_runtime import ModelRuntime
from app.aggregate_composition import build_aggregate_service
from app.config import settings
from app.detection.model_process import BoundedModelFactory
from app.detector_composition import build_detector_service
from app.ecs import PackagedEcsCatalog
from app.models import (
    AggregateClosure,
    AggregateMembership,
    DetectorOutcome,
    EventArchiveEvent,
    Finding,
    KafkaConnection,
    ParsedLog,
    Source,
    WorkingWindowPoint,
)
from app.repositories.sqlalchemy.findings import SqlAlchemyFindingRepository
from app.schemas.events import EventSearchRequest


@pytest.fixture(scope="module")
def observed():
    results = {}
    yield results
    for mode, value in results.items():
        assert value == next(iter(results.values())), mode


@pytest.mark.parametrize("mode", ["hot", "archive", "mixed", "moving"])
def test_storage_parity(
    mode, isolated_migration_database, tmp_path, monkeypatch, request, observed
):
    url, db = isolated_migration_database
    source, connection = UUID(int=801), UUID(int=802)
    with db.session_factory.begin() as s:
        s.add(
            KafkaConnection(
                id=connection,
                name="control",
                bootstrap_servers=["kafka:9092"],
                cluster_identity="control",
            )
        )
        s.flush()
        s.add(
            Source(
                id=source,
                connection_id=connection,
                name="control",
                topic_name=str(source),
                is_enabled=True,
            )
        )
    monkeypatch.setattr(settings, "archive_root", tmp_path)
    catalog = PackagedEcsCatalog.load()
    context = db, catalog, source, connection
    # Keep the grid identical across runs, including timestamp ties and both boundaries.
    anchor = (datetime.now(UTC) - timedelta(days=1)).replace(microsecond=0)
    step = timedelta(seconds=120)
    members = {}

    def add(k, count, first=0):
        start = anchor + k * step
        for j in range(first, first + count):
            ordinal = k if k < 16 else 16 + k - index
            identity = UUID(int=1000 + ordinal * 100 + j)
            stamp = start + timedelta(seconds=j % 5)
            write_event(
                context, stamp.isoformat(), offset=identity.int, event_id=identity, value=j + 1
            )
            members[identity] = stamp

    def transfer(keep=0):
        session, archive, _, _ = services((db, source, connection, tmp_path), allow_release=True)
        with session:
            assert copy_all(archive, source) == len(members)
            hot = set(session.scalars(select(ParsedLog.id)))
            n = len(hot) - keep
            assert n > 0 and archive.release_hot(source, n) == n
            assert len(list(session.scalars(select(ParsedLog.id)))) == keep
            assert set(session.scalars(select(EventArchiveEvent.event_id))) == members.keys()

    for k in range(16):
        add(k, 1 + k % 3)
    if mode == "archive":
        transfer()
    elif mode == "mixed":
        transfer(10)
    card, _ = create(context, anchor, step.seconds)
    # Archive windows use a persisted multi-step calculation. Wait for actual
    # closures, since a fixed number of scheduler turns covers fewer windows.
    closed = select(AggregateClosure.window_index).where(AggregateClosure.aggregate_id == card.id)
    for _ in range(256):
        with db.session_factory() as session:
            build_aggregate_service(session, catalog).advance(card.id)
            published = set(session.scalars(closed))
            if published == set(range(16)):
                break
    else:
        pytest.fail(f"Incomplete warmup grid {published}")
    runtime = ModelRuntime()
    request.addfinalizer(runtime.close)
    models = BoundedModelFactory(transport=runtime)
    lock = DetectorSessionLock(url)
    request.addfinalizer(lock.close)
    pid = lock.acquire()
    assert pid is not None
    with db.session_factory() as session:
        owner = build_detector_service(session, catalog).acquire_owner(uuid4(), pid)
        detector = build_detector_service(session, catalog, owner, models=models)
        identity = detector.create(
            card.id,
            UUID(int=1),
            "control",
            config={"sample_size": 8, "output_after": 8, "trees": 20},
        )
        detector.start(identity)
        detector.begin_start(identity)
        preparation = detector.prepare_warmup(identity)
        assert preparation["state"] == "prepared", preparation.get("reason")
        assert detector.warmup(identity)["state"] == "ready"
    index = card.online_start_index
    assert index >= 16
    add(index, 23 if mode == "mixed" else 24)
    if mode == "archive":
        transfer()
    if mode == "mixed":
        transfer(12)
        add(index, 1, first=23)
    add(index + 1, 2)
    if mode == "archive":
        transfer()
    if mode == "mixed":
        with db.session_factory() as session:
            h = set(session.scalars(select(ParsedLog.id)))
            a = set(session.scalars(select(EventArchiveEvent.event_id)))
            current = {i for i in members if i.int // 100 == 26}
            assert (h - a) & current and h & a & current and (a - h) & current
    decisions = []
    moved = []

    def during_snapshot(fn):
        def capture(*args, **kwargs):
            rows = fn(*args, **kwargs)
            if not moved:
                transfer(2)
                moved.append(True)
            return rows

        return capture

    for k in (index, index + 1, index + 2):
        clock = anchor + (k + 2) * step + timedelta(seconds=1)
        query = select(AggregateClosure.origin_point_id).where(
            AggregateClosure.aggregate_id == card.id, AggregateClosure.window_index == k
        )
        for _ in range(24):
            with db.session_factory() as session:
                api = build_aggregate_service(session, catalog)
                api.repository.now = lambda at=clock: at
                if mode == "moving" and k == index + 1:
                    repo = api.repository
                    repo.snapshot_events = during_snapshot(repo.snapshot_events)
                api.advance(card.id)
                if session.scalar(query):
                    break
        else:
            pytest.fail("No publication")
        with db.session_factory() as session:
            detector = build_detector_service(session, catalog, owner, models=models)
            read = detector.repository.read_context
            detector.repository.read_context = lambda target, f=read, at=clock, **kw: {
                **f(target, **kw),
                "now": at,
            }
            result = detector.advance_one(identity)
            if k == index + 2:
                assert (
                    result["state"] == "skipped" and result["reason"] == "empty_window_excluded"
                ), result
            else:
                assert result["state"] == "evaluated", result
            assert detector.advance_one(identity)["state"] == "waiting"
            outcome = session.scalars(
                select(DetectorOutcome).where(
                    DetectorOutcome.detector_id == identity, DetectorOutcome.window_index == k
                )
            ).one()
            decisions.append((outcome.kind, outcome.reason, outcome.data["result"]))
    session, _, events, _ = services((db, source, connection, tmp_path))
    with session:
        if mode == "archive":
            assert not session.scalar(select(ParsedLog.id))
        if mode == "moving":
            assert moved
            assert len(list(session.scalars(select(ParsedLog.id)))) == 2
        grid = session.execute(
            select(
                WorkingWindowPoint.window_index,
                WorkingWindowPoint.features,
                WorkingWindowPoint.completeness,
                WorkingWindowPoint.completeness_reason,
            )
            .where(WorkingWindowPoint.schedule_id == card.schedule_id)
            .order_by(WorkingWindowPoint.window_index)
        ).all()
        assert [row[0] for row in grid] == [*range(16), index, index + 1, index + 2]
        for (_, features, _, _), n in zip(
            grid, [*(1 + i % 3 for i in range(16)), 24, 2, 0], strict=True
        ):
            assert [feature["value"] for feature in features] == [
                n,
                n * (n + 1) // 2 if n else None,
            ]
        rows = session.execute(
            select(
                AggregateMembership.event_id,
                AggregateMembership.event_time,
                AggregateClosure.window_index,
            )
            .join(AggregateClosure)
            .order_by(AggregateMembership.event_time.desc(), AggregateMembership.event_id.desc())
        ).all()
        assert all((t - anchor) // step == k for _, t, k in rows)
        links = [(i, t) for i, t, _ in rows]
        assert links == sorted(members.items(), key=lambda row: (row[1], row[0]), reverse=True)
        saved = session.scalars(
            select(Finding).where(Finding.detector_id == identity).order_by(Finding.created_at)
        ).all()
        assert saved and len(saved) == sum(r[2]["grade"] > 0 for r in decisions if r[2] is not None)
        events.findings = SqlAlchemyFindingRepository(session)
        finding = saved[0]
        lower = anchor + index * step
        upper = lower + step
        expected = [i for i, t in links if lower <= t < upper]
        assert len(expected) == 24
        page = events.search(
            source,
            EventSearchRequest(
                finding_id=finding.id,
                timestamp_from=lower,
                timestamp_to=lower + timedelta(seconds=4, microseconds=1),
                limit=100,
            ),
        )
        assert [events.ids.decode(item.id) for item in page.items] == expected
        assert all(item.participation == "participant" for item in page.items)
        evidence = []
        for row in saved:
            data = dict(row.data)
            for key in ("start", "end", "event_time_min", "event_time_max"):
                data[key] = datetime.fromisoformat(data[key]) - lower
            data["window_index"] -= index
            data["quality"] = {k: v for k, v in data["quality"].items() if k != "snapshot"}
            for key in (
                "origin_point_id",
                "aggregation_started_at",
                "aggregation_completed_at",
                "evaluation_started_at",
                "evaluation_completed_at",
            ):
                data.pop(key, None)
            evidence.append((row.late, data))
        observed[mode] = (
            [tuple(row[1:]) for row in grid],
            [item[0] for item in links],
            decisions,
            evidence,
        )
