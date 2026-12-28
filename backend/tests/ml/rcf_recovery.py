"""Automatic recovery must fence *every* first step after a real takeover."""

import pytest
from rcf_cycles import (
    build_detector_service,
    catalog,
    coordinator,
    database,
    history,
    point,
    setup,
    start,
)
from rcf_replay import facts
from rcf_service import entity_history_request, prepared, takeover_after_skip
from sqlalchemy import select

from app.detection.contracts import DetectionError, StaleCandidate
from app.models import Detector, DetectorFullState, DetectorReplay, DetectorTransition

__all__ = ["catalog", "coordinator", "database", "setup"]


def progress(setup, identity):
    with setup.database.session_factory() as session:
        detector = session.get(Detector, identity)
        tables = (DetectorReplay, DetectorFullState, DetectorTransition)
        return (facts(setup.database, identity), detector.checkpoint, detector.active_attempt_id,
                [session.execute(select(*table.__table__.columns).where(table.detector_id == identity)
                                 .order_by(table.sequence)).all() for table in tables])


def corrupt(setup, identity, fault):
    with setup.database.session_factory.begin() as writer:
        head = writer.get(DetectorReplay, identity)
        assert (head.sequence, head.snapshot_sequence, head.evaluations) == (1, 0, 1)
        row = writer.get(DetectorTransition, (identity, 1))
        if fault == "gap":
            writer.delete(row)
        elif fault == "checksum":
            row.checksum = "0" * 64


def takeover(setup, coordinator, identity, fault, expected):
    before = progress(setup, identity)
    takeover_after_skip(setup, coordinator, identity)
    with setup.database.session_factory() as session:
        service = build_detector_service(session, setup.catalog)
        assert service.models.transport.pid is None
        if fault:
            with pytest.raises(DetectionError, match="execution_not_authorized"):
                service.advance_one(identity)
            detector = session.get(Detector, identity)
            assert (detector.execution_state, detector.failure_code) == ("failed", "checkpoint_invalid")
            assert detector.last_failure["code"] == detector.failure_code
            assert progress(setup, identity) == before
            assert service.models.transport.pid is None
            return
        assert service.advance_one(identity)["state"] == expected
        if expected == "skipped":
            assert service.models.transport.pid is None
        after = progress(setup, identity)
        assert service.advance_one(identity)["state"] == "waiting"
        assert progress(setup, identity) == after
        head = session.get(DetectorReplay, identity)
        assert (head.sequence, head.evaluations) == (2, 1 + int(expected == "evaluated"))
        assert after[0][-1][0] == 2
        return after[0]


@pytest.mark.parametrize("mode", ["adaptive", "fixed"])
@pytest.mark.parametrize("expected", ["evaluated", "skipped"])
@pytest.mark.parametrize("fault", ["gap", None])
def test_owner_change(setup, coordinator, mode, expected, fault):
    history(setup)
    with setup.database.session_factory() as session:
        service = build_detector_service(session, setup.catalog)
        identity = start(service, setup, None, mode)
        point(setup, 480, 2)
        assert service.advance_one(identity)["state"] == "evaluated"
        service.models.transport._discard()
    assert facts(setup.database, identity)[:2] == (480, 480)
    corrupt(setup, identity, fault)
    if expected == "evaluated":
        point(setup, 481, 2)
    else:
        point(setup, 481, 0, "unknown", observed=0)
    takeover(setup, coordinator, identity, fault, expected)
    if not fault:
        assert facts(setup.database, identity)[:2] == (481, 481 if expected == "evaluated" else 480)


@pytest.mark.parametrize("mode", ["adaptive", "fixed"])
@pytest.mark.parametrize("newcomer", [False, True])
@pytest.mark.parametrize("fault", ["checksum", None])
def test_mid_window(setup, coordinator, mode, newcomer, fault):
    kwargs = {"names": ("alice", "bob", "carol"), "newcomer": True} if newcomer else {}
    request = entity_history_request(setup, 0, **kwargs)
    with setup.database.session_factory() as session:
        service = build_detector_service(session, setup.catalog)
        identity = start(service, setup, request, mode)
        assert service.advance_one(identity)["state"] == "evaluated"
        service.models.transport._discard()
    before = facts(setup.database, identity)
    assert before[0:2] == (18, 18) and before[2] is not None
    corrupt(setup, identity, fault)
    after = takeover(setup, coordinator, identity, fault, "skipped" if newcomer else "evaluated")
    if not fault:
        assert after[:3] == (18, 18, None)
        assert len(after[5]) == len(before[5]) + int(newcomer)
        if newcomer:
            assert after[4] == before[4]


@pytest.mark.parametrize("mode", ["adaptive", "fixed"])
@pytest.mark.parametrize("damage", [True, False])
def test_range_requires_valid_base(setup, coordinator, mode, damage):
    request = entity_history_request(setup, 3)
    with setup.database.session_factory() as session:
        service = build_detector_service(session, setup.catalog)
        identity = start(service, setup, request, mode)
        service.models.transport._discard()
    if damage:
        with setup.database.session_factory.begin() as writer:
            writer.get(DetectorFullState, (identity, 0)).checksum = "0" * 64
        takeover(setup, coordinator, identity, "base", "skipped")
        return
    takeover_after_skip(setup, coordinator, identity)
    with setup.database.session_factory() as session:
        service = build_detector_service(session, setup.catalog)
        assert service.advance_one(identity)["reason"] == "empty_history_tail"
        assert service.models.transport.pid is None
        assert facts(setup.database, identity)[:2] == (20, None)
        row = session.get(DetectorTransition, (identity, 1))
        assert (row.payload["first"], row.payload["last"], row.payload["evaluations"]) == (18, 20, 0)
        assert service.advance_one(identity)["state"] == "evaluated"
        assert facts(setup.database, identity)[-1][0] == 2


def test_recovery_fences_owner_and_isolates_failure(setup, coordinator, monkeypatch):
    history(setup)
    healthy = prepared(setup)
    with setup.database.session_factory() as session:
        service = build_detector_service(session, setup.catalog)
        broken = start(service, setup, None, "fixed")
        point(setup, 480, 2)
        for identity in (broken, healthy):
            assert service.advance_one(identity)["state"] == "evaluated"
        service.models.transport._discard()
        corrupt(setup, broken, "checksum")
        point(setup, 481, 1000)
        original = service.repository.replay_plan

        def lose_owner(detector, head):
            coordinator.close()
            return original(detector, head)

        with monkeypatch.context() as patch:
            patch.setattr(service.repository, "replay_plan", lose_owner)
            with pytest.raises(StaleCandidate, match="ownership_lost"):
                service.recover(broken)
        assert session.get(Detector, broken).execution_state == "running"
    takeover(setup, coordinator, broken, "checksum", "evaluated")
    with setup.database.session_factory() as session:
        service = build_detector_service(session, setup.catalog)
        service.recover(healthy)
        assert service.advance_one(healthy)["finding"]
        after = progress(setup, healthy)
        assert after[0][:2] == (481, 481) and after[0][-1] == (2, 1)
        assert service.advance_one(healthy)["state"] == "waiting"
        assert progress(setup, healthy) == after
