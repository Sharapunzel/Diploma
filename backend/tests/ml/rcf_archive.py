"""Verify that an unreadable cold input cannot advance a real, warmed RCF."""

import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from test_event_archive_db import copy_all, services
from test_event_time_pipeline import archive, write_event
from test_event_time_pipeline import context as owned_source
from test_event_time_pipeline import migrated as schema

from app.adapters.detector_lock import DetectorSessionLock
from app.adapters.event_archive_files import ArchiveFileStore
from app.adapters.model_runtime import ModelRuntime
from app.aggregate_composition import build_aggregate_service
from app.core.errors import DomainError
from app.detection.model_process import BoundedModelFactory
from app.detector_composition import build_detector_service
from app.models import (
    AggregateClosure,
    DetectorOutcome,
    EventArchiveEvent,
    EventArchivePart,
    ParsedLog,
)

context = owned_source
migrated = schema


def test_missing_then_damaged_input_resumes_once(context, tmp_path, request):
    database, catalog, source, connection = context
    runtime = ModelRuntime()
    request.addfinalizer(runtime.close)
    models = BoundedModelFactory(transport=runtime)
    anchor = (datetime.now(UTC) - timedelta(days=1)).replace(microsecond=0)
    card, events = archive(context, anchor)
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    request.addfinalizer(lock.close)
    pid = lock.acquire()
    assert pid is not None
    actor = uuid4()
    with database.session_factory() as session:
        owner = build_detector_service(session, catalog).acquire_owner(uuid4(), pid)
        detector = build_detector_service(session, catalog, owner, models=models)
        identity = detector.create(
            card.id, actor, "Cold input", config={"sample_size": 8, "output_after": 8, "trees": 20}
        )
        detector.start(identity)
        detector.begin_start(identity)
        assert detector.prepare_warmup(identity)["state"] == "prepared"
        assert detector.warmup(identity)["state"] == "ready"
        before = detector.state(identity)["detector"]

    index = card.online_start_index
    start = anchor + timedelta(seconds=index * 10)
    event_id = write_event(context, (start + timedelta(seconds=1)).isoformat(), offset=len(events))
    clock = start + timedelta(seconds=21)
    session, copier, _, _ = services((database, source, connection, tmp_path), allow_release=True)
    with session:
        assert copy_all(copier, source) == len(events) + 1
        assert copier.release_hot(source, 256) == len(events) + 1
        assert session.get(ParsedLog, event_id) is None
        locator = session.get(EventArchiveEvent, event_id)
        part = session.get(EventArchivePart, locator.part_id)
        path = copier.files.resolve_relative(part.relative_path)
        original = path.read_bytes()

    closed = select(AggregateClosure.origin_point_id).where(
        AggregateClosure.aggregate_id == card.id, AggregateClosure.window_index == index
    )
    results = select(DetectorOutcome.window_index).where(
        DetectorOutcome.detector_id == identity, DetectorOutcome.window_index == index
    )

    def publish():
        for _ in range(24):
            with database.session_factory() as session:
                api = build_aggregate_service(session, catalog)
                api.repository.archive.files = ArchiveFileStore(tmp_path)
                api.repository.now = lambda: clock
                api.advance(card.id)
                if session.scalar(closed):
                    return
        pytest.fail("No publication or explicit archive error")

    path.unlink()
    for fault in ("missing", "damaged"):
        if fault == "damaged":
            path.write_bytes(original[:-1] + bytes([original[-1] ^ 1]))
        with pytest.raises(DomainError) as failure:
            publish()
        assert failure.value.code == "archive_unavailable"
        with database.session_factory() as session:
            api = build_aggregate_service(session, catalog)
            api.record_worker_error(card.id, failure.value.code)
            assert session.scalar(closed) is None
            api.uow.rollback()
            detector = build_detector_service(session, catalog, owner, models=models)
            assert detector.advance_one(identity)["state"] == "waiting"
            after = detector.state(identity)["detector"]
            for key in ("checkpoint", "consumed_index", "evaluated_index"):
                assert before[key] == after[key]
            assert session.scalar(results) is None
            api.uow.rollback()
            api.aggregate_command(card.id, actor, uuid4().hex, "pause")
            api.aggregate_command(card.id, actor, uuid4().hex, "unpause")

    path.write_bytes(original)
    publish()
    with database.session_factory() as session:
        point_id = session.scalars(closed).one()
        detector = build_detector_service(session, catalog, owner, models=models)
        read = detector.repository.read_context
        detector.repository.read_context = lambda target, **kw: {**read(target, **kw), "now": clock}
        result = detector.advance_one(identity)
        assert result["state"] == "evaluated" and result["point_id"] == point_id
        assert detector.advance_one(identity)["state"] == "waiting"
        assert session.scalars(results).all() == [index]
