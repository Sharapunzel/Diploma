"""Atomic detector deletion and read-side independence of stored findings."""

import os
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from sqlalchemy import MetaData, delete, func, select, text
from sqlalchemy.exc import IntegrityError
from test_detector_api import (
    aggregate as api_aggregate,
)
from test_detector_api import (
    body,
    login,
)
from test_detector_api import (
    catalog as api_catalog,
)
from test_detector_api import (
    client as api_client,
)
from test_detector_api import (
    database as api_database,
)
from test_event_time_migration import legacy_database

from app.adapters.detector_lock import DetectorSessionLock
from app.db import Database
from app.detector_composition import build_detector_service
from app.models import (
    Aggregate,
    AggregateClosure,
    AggregateRetentionState,
    AggregateSchedule,
    Detector,
    DetectorCommand,
    DetectorOutcome,
    DetectorRecovery,
    DetectorWarmup,
    Finding,
)
from app.models.detectors import DeletedDetectorCreateKey
from app.repositories.sqlalchemy.detectors import create_key_hash

__all__ = ["legacy_database"]

# Register the fixtures when running this module alongside the API suite, too.
aggregate = api_aggregate
catalog = api_catalog
client = api_client
database = api_database


def save_archive_finding(session, aggregate_id, detector_id, point_id, finding_id,
                         legacy_findings=None):
    aggregate = session.execute(select(Aggregate.schedule_id, Aggregate.source_identity,
        Aggregate.source_name, Aggregate.name).where(Aggregate.id == aggregate_id)).one()
    schedule = session.execute(select(AggregateSchedule.id, AggregateSchedule.anchor_utc,
        AggregateSchedule.duration_seconds).where(AggregateSchedule.id == aggregate.schedule_id)).one()
    start = schedule.anchor_utc
    end = start + timedelta(seconds=schedule.duration_seconds)
    session.add(AggregateClosure(origin_point_id=point_id, aggregate_id=aggregate_id, schedule_id=schedule.id,
        source_identity=aggregate.source_identity, window_index=0, start_utc=start, end_utc=end,
        time_basis="event_time", origin="archive", snapshot_reference_at=end, closed_at=end,
        payload_state="cleared", point_kind="working"))
    session.flush()
    snapshot = {"start": start.isoformat(), "end": end.isoformat(), "detector_name": "Detector",
        "source_id": str(aggregate.source_identity), "source_name": aggregate.source_name,
        "aggregate_name": aggregate.name, "grade": 0.8, "confidence": 0.9, "time_basis": "event_time",
        "event_count": 0, "feature_keys": ["n"], "feature_names": ["Count"],
        "exact_values": ["10"], "expected": ["1"], "attribution": [1]}
    if legacy_findings is None:
        session.add(Finding(id=finding_id, detector_id=detector_id, working_point_id=point_id,
            created_at=end, data=snapshot))
    else:
        session.execute(legacy_findings.insert(), {"id": finding_id, "detector_id": detector_id,
            "working_point_id": point_id, "created_at": end, "data": snapshot})
    return start, end, snapshot


def seed_migration_settings(engine, *, enabled=None, **choices):
    aggregate, schedule, source, actor, detector, command = [uuid4() for _ in range(6)]
    now = datetime.now(UTC).replace(microsecond=0)
    checkpoint = {"model_fixture": "unchanged", "exact": 2**60 + 1}
    metadata = MetaData()
    metadata.reflect(engine, schema="logs", only=["aggregate_schedules", "detectors", "detector_commands"])
    with engine.begin() as connection:
        connection.execute(metadata.tables["logs.aggregate_schedules"].insert(), {
            "id": schedule, "source_identity": source, "anchor_utc": now, "duration_seconds": 10,
            "next_index": 10, "semantic_basis": "event_time", "bootstrap_at": now,
            "online_start_index": 0,
        })
        connection.execute(Aggregate.__table__.insert(), {
            "id": aggregate, "schedule_id": schedule, "source_identity": source,
            "source_name": "Synthetic source", "source_type": "kafka", "name": "Aggregate",
            "rule": {"features": [{"key": "n", "name": "Count", "op": "count"}]},
            "rule_hash": "f" * 64, "original_boundary": now.isoformat(), "timezone": "UTC",
            "created_at": now, "created_by": actor, "state": "active", "request_key": uuid4().hex,
            "request_hash": "e" * 64, "semantic_basis": "event_time", "execution_mode": "current",
        })
        connection.execute(metadata.tables["logs.detectors"].insert(), {
            "id": detector, "aggregate_id": aggregate, "name": "Detector", "created_by": actor,
            "created_at": now, "updated_at": now, "config": {"sample_size": 8}, "config_hash": "a" * 64,
            "feature_keys": ["n"], "feature_names": ["Count"], "rule_hash": "f" * 64,
            "state": "ready", "revision": 1, "accelerated": False, "accelerated_used": False,
            "step_seconds": 10, "evaluation_start_index": 4, "consumed_index": 6, "evaluated_index": 6,
            "checkpoint": checkpoint, **choices,
        })
        connection.execute(metadata.tables["logs.detector_commands"].insert(), {
            "id": command, "actor_id": actor, "action": "create", "key": "create-before-migration",
            "fingerprint": "b" * 64, "detector_id": detector, "recorded_at": now,
            "execution_generation": 0,
        })
        if enabled is not None:
            connection.execute(AggregateRetentionState.__table__.insert(), {
                "aggregate_id": aggregate, "enabled": enabled, "policy_version": "model_history_v1",
                "next_check_at": now, "status": "scheduled",
            })
    return aggregate, detector, checkpoint


def test_migration_preserves_existing_archive_finding_and_checkpoint(legacy_database):
    engine, url, migrate = legacy_database
    migrate("upgrade", "0025_findings_read")
    legacy_meta = MetaData()
    legacy_meta.reflect(engine, schema="logs", only=["findings"])
    legacy_findings = legacy_meta.tables["logs.findings"]
    aggregate, identity, checkpoint = seed_migration_settings(engine)
    point_id, finding_id = uuid4(), uuid4()
    db = Database(url)
    try:
        with db.session_factory.begin() as session:
            _, _, snapshot = save_archive_finding(session, aggregate, identity, point_id,
                finding_id, legacy_findings=legacy_findings)
        migrate("upgrade", "head")
        with db.session_factory() as session:
            detector = session.get(Detector, identity)
            assert (detector.history_mode, detector.evaluation_mode) == ("automatic", "legacy")
            assert detector.checkpoint == checkpoint
            assert (detector.evaluation_start_index, detector.consumed_index, detector.evaluated_index) == (4, 6, 6)
            finding = session.get(Finding, finding_id)
            assert (finding.detector_id, finding.working_point_id, finding.data) == (identity, point_id, snapshot)
    finally:
        db.dispose()


def test_empty_incomplete_upgrade_preserves_saved_choices_and_receipts(legacy_database):
    engine, _, migrate = legacy_database
    migrate("upgrade", "0028_detector_empty_windows")
    for allowed in (False, True):
        seed_migration_settings(engine, allow_empty_incomplete=allowed, evaluation_mode="after_warmup")
    with engine.connect() as connection:
        detectors = connection.execute(text("SELECT * FROM logs.detectors ORDER BY id")).mappings().all()
        receipts = connection.execute(text("SELECT * FROM logs.detector_commands ORDER BY id")).all()
    migrate("upgrade", "head")
    migrate("check")
    with engine.connect() as connection:
        actual = connection.execute(text("SELECT * FROM logs.detectors ORDER BY id")).mappings().all()
        assert actual == [{**row, "include_empty_windows": True, "allow_warmup_gaps": False,
                           "kind": "general", "history_k": None, "include_time_of_day": False,
                           "time_encoding_version": None, "consumed_entity_key": None, "checkpoint_header": None}
                          for row in detectors]
        assert connection.execute(text("SELECT * FROM logs.detector_commands ORDER BY id")).all() == receipts
    with pytest.raises(IntegrityError, match="immutable detector configuration"), engine.begin() as connection:
        connection.execute(text("UPDATE logs.detectors SET allow_warmup_gaps = true, revision = revision + 1"))


@pytest.mark.parametrize(("target", "changes", "reason"), [
    ("0028_detector_empty_windows", {"include_empty_windows": False}, "empty window or sparse warmup"),
    ("0028_detector_empty_windows", {"allow_warmup_gaps": True}, "empty window or sparse warmup"),
    ("0027_auto_cleanup_setting", {"allow_empty_incomplete": True}, "incomplete empty window"),
    ("0026_detector_history", {"enabled": False}, "disabled automatic cleanup"),
])
def test_partial_downgrade_refuses_without_losing_saved_settings(legacy_database, target, changes, reason):
    engine, _, migrate = legacy_database
    migrate("upgrade", "head")
    seed_migration_settings(engine, **{"enabled": True, "include_empty_windows": True, **changes})

    def snapshot():
        with engine.connect() as connection:
            return (
                connection.scalar(text("SELECT version_num FROM alembic_version")),
                connection.execute(text("SELECT * FROM logs.detectors")).one(),
                connection.execute(text("SELECT * FROM logs.detector_commands")).one(),
                connection.execute(text("SELECT * FROM logs.aggregate_retention_state")).one(),
            )

    before = snapshot()
    refused = migrate("downgrade", target, check=False)
    assert refused.returncode != 0 and f"downgrade would discard {reason}" in refused.stderr
    assert snapshot() == before
    migrate("check")


def test_history_tail_migration_preserves_archive_and_rejects_lossy_downgrade(legacy_database):
    engine, _, migrate = legacy_database
    migrate("upgrade", "0053_aggregate_start")
    _, identity, _ = seed_migration_settings(engine)

    def save(index, kind, reason):
        with engine.begin() as connection:
            connection.execute(DetectorOutcome.__table__.insert(), {"id": uuid4(), "detector_id": identity,
                "working_point_id": None, "window_index": index, "revision": index, "kind": kind,
                "reason": reason, "data": {"first_index": index}})

    save(1, "skipped", "intentional_archive")
    migrate("upgrade", "head")
    migrate("downgrade", "0053_aggregate_start")
    migrate("upgrade", "head")
    for kind, reason in (("skipped", "other"), ("skipped", None), ("evaluated", "empty_history_tail")):
        with pytest.raises(IntegrityError, match="range_outcome_valid"):
            save(2, kind, reason)
    save(2, "skipped", "empty_history_tail")
    rejected = migrate("downgrade", "0053_aggregate_start", check=False)
    assert rejected.returncode and "confirmed empty detector history ranges exist" in rejected.stderr
    with engine.connect() as connection:
        assert connection.scalar(text("SELECT version_num FROM alembic_version")) == "0059_history_links"
        assert connection.scalars(select(DetectorOutcome.reason).order_by(DetectorOutcome.window_index)).all() == [
            "intentional_archive", "empty_history_tail"]


def test_cursor_distinguishes_cleared_closure_intentional_skip_and_unknown_gap(database, catalog, aggregate):
    with database.session_factory() as session:
        identity = build_detector_service(session, catalog).create(
            aggregate, uuid4(), "Archive gaps", evaluation_mode="after_warmup")
    checkpoint = {"body": {"not_restored_on_skip": True}, "sha256": "a" * 64}
    with database.session_factory.begin() as session:
        _, end, _ = save_archive_finding(session, aggregate, identity, uuid4(), uuid4())
        skip_end = end + timedelta(seconds=20)
        saved = session.get(Aggregate, aggregate)
        saved.skipped_ranges = [{"reason": "intentional_archive", "start_utc": end.isoformat(),
                                "end_utc": skip_end.isoformat()}]
        detector = session.get(Detector, identity)
        detector.checkpoint, detector.evaluation_start_index = checkpoint, 0
        detector.state, detector.execution_state = "ready", "running"
        detector.revision += 1
        build_detector_service(session, catalog).repository._initialize_replay(detector)
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    try:
        pid = lock.acquire()
        assert pid is not None
        with database.session_factory() as session:
            owner = build_detector_service(session, catalog).acquire_owner(uuid4(), pid)
            service = build_detector_service(session, catalog, owner)
            cleared = service.advance_one(identity)
            assert (cleared["state"], cleared["reason"]) == ("skipped", "working_point_cleared")
            archived = service.advance_one(identity)
            assert (archived["state"], archived["reason"]) == ("skipped", "intentional_archive")
            assert service.advance_one(identity) == {"state": "waiting", "reason": "working_point_gap"}
            card = service.public_card(identity)
            assert card.last_evaluated is None and card.last_consumed.index == 2
            assert card.last_consumed.start_utc == end and card.last_consumed.end_utc == skip_end
            assert card.last_consumed.aggregation_completed_at is None
            assert card.last_consumed.reason.code == "intentional_archive"
            assert card.reason.code == "working_point_gap"
            assert service.state(identity)["detector"]["checkpoint"] == checkpoint
    finally:
        lock.close()


def test_deletion_rolls_back_and_keeps_findings_and_other_detectors(database, catalog, aggregate, client, monkeypatch):
    url = "/api/v1/detectors"
    actor, headers = login(database, client)
    created = client.post(url, json=body(aggregate), headers=headers)
    assert created.status_code == 201, created.text
    identity = UUID(created.json()["detector_id"])
    other = UUID(client.post(url, json=body(aggregate), headers={**headers,
        "Idempotency-Key": "other-target"}).json()["detector_id"])
    finding_id, attempt_id, point_id = uuid4(), uuid4(), uuid4()
    key_hash = create_key_hash(actor, headers["Idempotency-Key"])
    with database.session_factory.begin() as session:
        start, end, _ = save_archive_finding(session, aggregate, identity, point_id, finding_id)
        session.add(DetectorWarmup(id=attempt_id, detector_id=identity, cutoff=end, plan={}, inputs=[],
            inputs_hash="f" * 64, status="waiting", reason="insufficient_history", created_at=end))
        session.add(DetectorWarmup(id=uuid4(), detector_id=identity, cutoff=start, plan={"count": 1},
            inputs=[{"features": [{"key": "n", "value": 42}]}], inputs_hash="e" * 64,
            status="ready", reason=None, created_at=start))
        session.flush()
        detector = session.get(Detector, identity)
        detector.active_attempt_id = attempt_id
        detector.revision += 1
        session.add(DetectorRecovery(id=uuid4(), detector_id=identity, first_index=0, last_index=1,
            reason="manual_resume", started_at=end, coordinator_generation=0))
        session.add(DetectorOutcome(id=uuid4(), detector_id=identity, working_point_id=point_id,
            window_index=0, revision=0, kind="evaluated", data={"compacted": True}))
    item = f"{url}/{identity}"
    try:
        with database.session_factory() as session:
            service = build_detector_service(session, catalog)
            remove = service.repository.delete

            def interrupt(*args):
                remove(*args)
                raise RuntimeError("failed after deletion statements")

            monkeypatch.setattr(service.repository, "delete", interrupt)
            with pytest.raises(RuntimeError, match="failed after deletion statements"):
                service.delete(identity)
        assert client.get(item).status_code == 200
        assert client.post(url, json=body(aggregate), headers=headers).json() == created.json()
        assert client.delete(item).status_code == 403
        for _ in range(2):
            response = client.delete(item, headers=headers)
            assert response.status_code == 204 and not response.content
        assert client.get(item).status_code == 404
        assert client.post(f"{item}/start", headers=headers).status_code == 404
        replay = client.post(url, json=body(aggregate), headers=headers)
        assert replay.status_code == 409 and replay.json()["code"] == "detector_create_key_retired"
        assert client.get(f"{url}/{other}").status_code == 200
        finding = client.get(f"/api/v1/findings/{finding_id}")
        assert finding.status_code == 200 and finding.json()["detector_id"] == str(identity)
        assert finding.json()["event_range"] is None and finding.json()["event_range_reason"] == "empty_window"
        filtered = client.get("/api/v1/findings", params={"detector_id": str(identity),
            "timestamp_from": start.isoformat(), "timestamp_to": end.isoformat()})
        assert [row["id"] for row in filtered.json()["items"]] == [str(finding_id)]
        with database.session_factory() as session:
            assert session.get(Aggregate, aggregate) is not None
            assert session.get(AggregateClosure, point_id) is not None
            assert session.get(Detector, identity) is None
            for model in (DetectorCommand, DetectorRecovery, DetectorOutcome, DetectorWarmup):
                assert session.scalar(select(func.count()).select_from(model).where(model.detector_id == identity)) == 0
            assert session.get(DeletedDetectorCreateKey, key_hash) is not None
    finally:
        with database.session_factory.begin() as session:
            session.execute(delete(Finding).where(Finding.id == finding_id))
            session.execute(delete(DeletedDetectorCreateKey).where(DeletedDetectorCreateKey.key_hash == key_hash))
