"""Official AWS RCF on immutable event-time inputs and compacted history."""

import copy
import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import delete, select

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from test_event_time_pipeline import (
    context as archive_context,
)
from test_event_time_pipeline import (
    create,
    turns,
    write_event,
)
from test_event_time_pipeline import (
    migrated as migrated_schema,
)

from app.adapters.detector_lock import DetectorSessionLock
from app.adapters.model_runtime import ModelRuntime
from app.aggregate_composition import build_aggregate_service
from app.detection.contracts import DetectionError
from app.detection.model_process import BoundedModelFactory
from app.detector_composition import build_detector_service
from app.models import AggregateClosure, Detector, DetectorOutcome, Finding
from app.models.detectors import DeletedDetectorCreateKey
from app.repositories.sqlalchemy.detectors import create_key_hash
from app.repositories.sqlalchemy.findings import SqlAlchemyFindingRepository
from app.schemas.findings import FindingListQuery
from app.services.implementations.findings import FindingServiceImpl

# Register these fixtures even when the pipeline module itself is also selected.
context = archive_context
migrated = migrated_schema


def test_manual_history_evaluates_next_archive_then_resumes_to_online(context, request, monkeypatch):
    database, catalog, _, _ = context
    runtime = ModelRuntime()
    request.addfinalizer(runtime.close)
    models = BoundedModelFactory(transport=runtime)
    duration, last_archive = 86400, 65
    online = datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=15)
    anchor = online - timedelta(seconds=(last_archive + 1) * duration)

    def instant(index):
        return anchor + timedelta(seconds=index * duration)

    for index in range(last_archive + 1):
        write_event(context, (instant(index) + timedelta(seconds=2)).isoformat(), offset=index,
                    value=1_000_000 if index == 64 else 10 + index % 3)
    card, _ = create(context, anchor, duration)
    assert card.online_start_index == last_archive + 1

    def close(index, clock):
        for _ in range(220):
            with database.session_factory() as session:
                closed = session.scalar(select(AggregateClosure).where(
                    AggregateClosure.aggregate_id == card.id, AggregateClosure.window_index == index))
                if closed:
                    return closed.origin_point_id
                aggregates = build_aggregate_service(session, catalog)
                aggregates.repository.now = lambda: clock
                aggregates.advance(card.id)
        pytest.fail(f"No saved closure {index}")

    close(last_archive, datetime.now(UTC))
    actor, key = uuid4(), uuid4().hex
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    try:
        pid = lock.acquire()
        assert pid is not None
        with database.session_factory() as session:
            owner = build_detector_service(session, catalog).acquire_owner(uuid4(), pid)
            service = build_detector_service(session, catalog, owner, models=models)
            receipt = service.command("create", actor, key, payload={"aggregate_id": card.id, "name": "Archive",
                "config": {"sample_size": 32, "output_after": 32, "trees": 20}, "history_mode": "manual",
                "history_start_utc": instant(0), "history_end_utc": instant(64)})
            identity = receipt["detector_id"]
            accepted = service.command("start", actor, "start", identity)
            assert service.public_card(identity).first_evaluation_start_utc == instant(64)
            assert service.begin_start(identity)["state"] == "starting"
            prepared = service.prepare_warmup(identity)
            assert prepared["inputs"] == 64 and prepared["plan"]["evaluation_start_index"] == 64
            assert prepared["plan"]["start_request_id"] == str(accepted["start_request_id"])
            assert service.warmup(identity)["state"] == "ready"
            result = service.advance_one(identity)
            assert result["state"] == "evaluated" and result["finding"], result
            finding = session.scalar(select(Finding).where(Finding.detector_id == identity))
            assert datetime.fromisoformat(finding.data["start"]) == instant(64)
            assert datetime.fromisoformat(finding.data["event_time_min"]) == instant(64) + timedelta(seconds=2)
            assert datetime.fromisoformat(finding.data["aggregation_completed_at"]).date() > instant(64).date()
            assert datetime.fromisoformat(finding.data["evaluation_completed_at"]).date() > instant(64).date()
            findings = FindingServiceImpl(SqlAlchemyFindingRepository(session))
            page = findings.page(FindingListQuery(detector_id=identity,
                timestamp_from=instant(64), timestamp_to=instant(65)))
            assert [(row.id, row.window_start, row.window_end) for row in page.items] == [
                (finding.id, instant(64), instant(65))]
            details = findings.card(finding.id)
            assert details.source_id == card.source_id and details.time_basis == "event_time"
            assert details.event_range.timestamp_from == instant(64) + timedelta(seconds=2)
            assert details.event_range.timestamp_to == details.event_range.timestamp_from + timedelta(microseconds=1)
            service.stop(identity)
            stopped = service.state(identity)["detector"]
            assert stopped["consumed_index"] == stopped["evaluated_index"] == 64

        write_event(context, (online + timedelta(seconds=2)).isoformat(), offset=last_archive + 1, value=11)
        write_event(context, (instant(last_archive + 2) + timedelta(seconds=2)).isoformat(),
                    offset=last_archive + 2, value=12)
        clock = online + timedelta(seconds=3 * duration)
        online_point = close(last_archive + 1, clock)
        runtime.close()
        restored_runtime = ModelRuntime()
        request.addfinalizer(restored_runtime.close)
        models = BoundedModelFactory(transport=restored_runtime)
        lock.close()
        pid = lock.acquire()
        assert pid is not None
        with database.session_factory() as session:
            owner = build_detector_service(session, catalog).acquire_owner(uuid4(), pid)
            service = build_detector_service(session, catalog, owner, models=models)
            service.start(identity)
            service.begin_start(identity)
            assert service.resume(identity)["state"] == "running"
            original = service.repository.read_context
            monkeypatch.setattr(service.repository, "read_context", lambda target, **kw: {**original(target, **kw), "now": clock})
            assert service.advance_one(identity)["state"] == "evaluated"
            assert service.advance_one(identity)["point_id"] == online_point
            indices = session.scalars(select(DetectorOutcome.window_index).where(
                DetectorOutcome.detector_id == identity).order_by(DetectorOutcome.window_index)).all()
            assert indices == [64, 65, 66]

            restore = models.restore

            def delete_during_restore(*args):
                model = restore(*args)
                with database.session_factory() as deleting:
                    build_detector_service(deleting, catalog).delete(identity)
                return model

            close(67, clock)
            monkeypatch.setattr(models, "restore", delete_during_restore)
            with pytest.raises(DetectionError, match="detector_context_not_found"):
                service.advance_one(identity)
            assert session.get(Detector, identity) is None
            assert session.scalar(select(DetectorOutcome).where(DetectorOutcome.detector_id == identity)) is None
            assert session.scalar(select(Finding).where(Finding.detector_id == identity)) is not None
    finally:
        lock.close()
        with database.session_factory.begin() as session:
            session.execute(delete(DeletedDetectorCreateKey).where(
                DeletedDetectorCreateKey.key_hash == create_key_hash(actor, key)))


@pytest.mark.parametrize("accelerated", [False, True])
def test_official_warmup_finding_restore_and_physical_cleanup(context, accelerated, request):
    database, catalog, _, _ = context
    runtime = ModelRuntime()
    request.addfinalizer(runtime.close)
    models = BoundedModelFactory(transport=runtime)
    anchor = (datetime.now(UTC) - timedelta(days=1)).replace(microsecond=0)
    offset = 0
    for index in range(16):
        for second in range(1 + index % 3):
            write_event(context, (anchor + timedelta(seconds=index * 10 + second)).isoformat(), offset=offset)
            offset += 1
    card, _ = create(context, anchor, 10)
    turns(context, card.id, 60)
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    try:
        pid = lock.acquire()
        assert pid is not None
        with database.session_factory() as session:
            owner = build_detector_service(session, catalog).acquire_owner(uuid4(), pid)
            service = build_detector_service(session, catalog, owner, models=models)
            identity = service.create(card.id, UUID(int=1), "AWS event time",
                config={"sample_size": 8, "output_after": 8, "trees": 20},
                accelerated=accelerated, step=5 if accelerated else None)
            service.start(identity)
            service.begin_start(identity)
            prepared = service.prepare_warmup(identity)
            assert prepared["state"] == "prepared", prepared
            assert service.warmup(identity) == {"state": "ready"}
            before = service.state(identity)["detector"]["checkpoint"]
        first = anchor + timedelta(seconds=card.online_start_index * 10)
        for index, count in enumerate([2, 1, 100, 400]):
            for number in range(count):
                write_event(context, (first + timedelta(seconds=index * 10, microseconds=number)).isoformat(), offset=offset)
                offset += 1
        clock = first + timedelta(seconds=60)
        for _ in range(24):
            with database.session_factory() as session:
                aggregates = build_aggregate_service(session, catalog)
                aggregates.repository.now = lambda: clock
                aggregates.advance(card.id)
        for _ in range(4):
            with database.session_factory() as session:
                service = build_detector_service(session, catalog, owner, models=models)
                # Controlled time tests long-window recovery without sleeping.
                read = service.repository.read_context
                service.repository.read_context = lambda identity, read=read, **kw: {**read(identity, **kw), "now": clock}
                result = service.advance_one(identity)
                assert result["state"] == "evaluated", result
        with database.session_factory() as session:
            service = build_detector_service(session, catalog, owner, models=models)
            after = service.state(identity)["detector"]["checkpoint"]
            assert before != after
            service.stop(identity)
            findings = list(session.scalars(select(Finding).where(Finding.detector_id == identity)))
            assert findings, "Official classifier must create the controlled anomaly"
            snapshots = {f.id: copy.deepcopy(f.data) for f in findings}
            for finding in findings:
                assert finding.data["exact_values"] and finding.data["expected"]
                assert finding.data["time_basis"] == "event_time"
                assert finding.data["accelerated_used"] is accelerated
                assert finding.data["evaluation_completed_at"]
            aggregates = build_aggregate_service(session, catalog)
            plan = aggregates.cleanup_preview(card.id, 0)
            receipt = aggregates.aggregate_command(card.id, UUID(int=1), "compact", "cleanup", plan.minimum_keep)
        turns(context, card.id, 100)
        with database.session_factory() as session:
            aggregates = build_aggregate_service(session, catalog)
            assert aggregates.cleanup_operation(card.id, receipt.cleanup_operation_id).status == "succeeded"
            for finding_id, expected in snapshots.items():
                assert session.get(Finding, finding_id).data == expected
            service = build_detector_service(session, catalog, owner, models=models)
            assert service.state(identity)["detector"]["checkpoint"] == after
            assert service.public_card(identity).last_evaluated is not None
            service.start(identity)
            service.begin_start(identity)
            assert service.resume(identity)["state"] == "running"
    finally:
        lock.close()


def test_entity_source_to_saved_finding(context, request):
    """Build every training and evaluation vector from actual ingested rows."""
    from app.models import EntityAggregateMembership, EntityAggregatePoint
    from app.schemas.aggregates import AggregatePreviewRequest, CreateAggregateRequest

    database, catalog, source, _ = context
    anchor = (datetime.now(UTC) - timedelta(days=1)).replace(microsecond=0)
    for index in range(19):
        for number, name in enumerate(("alice", "bob")):
            value = (10 + index % 3 if index < 18 else 100_000) if not number else 1000 + index % 7
            write_event(context, (anchor + timedelta(seconds=index * 10 + number)).isoformat(),
                        offset=2 * index + number, value=value, ecs={"user": {"name": name}})
    body = AggregatePreviewRequest(source_id=source, kind="entity", entity_field="user.name",
        aggregate_rule={"features": [{"key": "size", "name": "Bytes", "op": "sum", "field": "network.bytes"}]},
        schedule={"boundary": anchor, "timezone": "UTC", "duration_seconds": 10},
        window_start_utc=anchor, time_basis="event_time")
    with database.session_factory() as session:
        service = build_aggregate_service(session, catalog)
        definition = CreateAggregateRequest(**body.model_dump(), name="Entity history",
                                            rule_hash=service.validate(body).rule_hash)
        service.preview(body, actor=UUID(int=1))
        card = service.create(definition, UUID(int=1), uuid4().hex)
        service.aggregate_command(card.id, UUID(int=1), str(uuid4()), "start")
    turns(context, card.id, 80)
    runtime = ModelRuntime()
    request.addfinalizer(runtime.close)
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    request.addfinalizer(lock.close)
    pid = lock.acquire()
    assert pid is not None
    with database.session_factory() as session:
        owner = build_detector_service(session, catalog).acquire_owner(uuid4(), pid)
        service = build_detector_service(session, catalog, owner, models=BoundedModelFactory(transport=runtime))
        receipt = service.command("create", uuid4(), uuid4().hex, payload={
            "name": "Entity detector", "kind": "entity", "aggregate_id": card.id,
            "history_mode": "manual", "history_start_utc": anchor,
            "history_end_utc": anchor + timedelta(seconds=180), "history_k": 2,
            "config": {"sample_size": 16, "output_after": 16, "trees": 32, "seed": 42,
                       "adaptation_mode": "fixed"}})
        identity = receipt["detector_id"]
        service.start(identity)
        service.begin_start(identity)
        prepared = service.prepare_warmup(identity)
        assert prepared["state"] == "prepared", prepared
        assert service.warmup(identity) == {"state": "ready"}
        for _ in range(2):
            assert service.advance_one(identity)["state"] == "evaluated"
    with database.session_factory() as session:
        evidence = session.scalar(select(Finding).where(Finding.detector_id == identity))
        assert evidence and evidence.data["kind"] == "entity"
        assert evidence.data["source_id"] == str(source) and evidence.data["ml_input"]
        closure_id = UUID(evidence.data["membership_provenance"]["closure_id"])
        closure = session.get(AggregateClosure, closure_id)
        assert closure.aggregate_id == card.id and closure.window_index == 18
        members = session.scalars(select(EntityAggregateMembership.event_id).where(
            EntityAggregateMembership.closure_id == closure_id)).all()
        assert len(set(members)) == 2
        points = session.scalars(select(EntityAggregatePoint).where(
            EntityAggregatePoint.closure_id == closure_id)).all()
        assert sorted(point.features[0]["value"] for point in points) == [1004, 100000]
