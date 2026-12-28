"""Destructive recovery cases on the isolated Linux/JVM profile only."""

from time import perf_counter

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
from rcf_service import takeover_after_skip
from sqlalchemy import func, select

from app.detection.aws_rcf import AwsModelFactory
from app.detection.contracts import DetectionError, StaleCandidate
from app.models import DetectorFullState, DetectorOutcome, DetectorTransition
from app.services.implementations.detector_replay import DetectorReplayService

__all__ = ["catalog", "coordinator", "database", "setup"]


def test_commit_boundary_and_recovery(setup, capsys, monkeypatch, coordinator):
    history(setup)
    with setup.database.session_factory() as session:
        service = build_detector_service(session, setup.catalog)
        identity = start(service, setup, None, "adaptive")
        repo = service.repository
        maintenance = DetectorReplayService(repo, service.uow, service.models, service.owner)
        with setup.database.session_factory.begin() as writer:
            for i in range(130):
                point(setup, 480 + i, i % 23, using=writer)
        for _ in range(127):
            assert service.advance_one(identity)["state"] == "evaluated"

        def check_count(n):
            head = repo.replay_head(identity)
            assert (head.sequence, head.evaluations, head.snapshot_sequence) == (n, n, n // 128 * 128)
            for table, count in ((DetectorOutcome, n), (DetectorTransition, n),
                                 (DetectorFullState, 1 + n // 128)):
                assert session.scalar(select(func.count()).select_from(table)
                    .where(table.detector_id == identity)) == count
            service.uow.rollback()

        def recovery(n):
            check_count(n)
            service.models.transport._discard()
            started = perf_counter()
            detector, seal, _, checkpoint, _ = maintenance._read(identity)
            with capsys.disabled():
                print("RCF cold recovery", n % 128, perf_counter() - started, flush=True)
            assert checkpoint["body"]["updates"] == 32 + n
            assert checkpoint == service.state(identity)["detector"]["checkpoint"]
            return detector, seal

        recovery(127)
        commit = service.uow.commit
        for persisted in (False, True):
            def unknown(persisted=persisted):
                if persisted:
                    commit()
                raise ConnectionError("unknown commit outcome")
            with monkeypatch.context() as patch:
                patch.setattr(service.uow, "commit", unknown)
                with pytest.raises(ConnectionError, match="unknown commit"):
                    service.advance_one(identity)
            check_count(127 + int(persisted))
        stale, seal = recovery(128)
        assert service.advance_one(identity)["state"] == "evaluated"
        recovery(129)
        # A cleaner that verified an older head cannot touch newer progress.
        with pytest.raises(StaleCandidate):
            maintenance._fence(stale, seal)
        service.uow.rollback()
        check_count(129)
        expected = service.state(identity)["detector"]["checkpoint"]
        with setup.database.session_factory.begin() as writer:
            base = writer.get(DetectorFullState, (identity, 128))
            valid = base.checksum
            base.checksum = "0" * 64
        assert maintenance._read(identity)[3] == expected
        service.models.transport._discard()
        takeover_after_skip(setup, coordinator, identity)
        service = build_detector_service(session, setup.catalog)
        repo = service.repository
        maintenance = DetectorReplayService(repo, service.uow, service.models, service.owner)
        commit = service.uow.commit
        assert service.models.transport.pid is None
        restored = service.state(identity)["detector"]
        assert restored["execution_state"] == "running" and restored["checkpoint"] == expected
        check_count(129)
        with setup.database.session_factory.begin() as writer:
            writer.get(DetectorFullState, (identity, 128)).checksum = valid

        for damage in ("gap", "format", "order", "data"):
            # Introduce one fault in the transaction reading the recovery plan.
            # Roll it back before the next fault to preserve identical history.
            row = session.get(DetectorTransition, (identity, 129))
            if damage == "gap":
                session.delete(row)
            elif damage == "format":
                row.format_version += 1
            elif damage == "order":
                row.sequence += 1
            else:
                row.payload = {**row.payload, "values": [10000]}
            session.flush()
            with pytest.raises(DetectionError, match="checkpoint_replay_unavailable"):
                repo.replay_plan(repo.read_context(identity)["detector"], repo.replay_head(identity))
            service.uow.rollback()
            check_count(129)

        with monkeypatch.context() as patch:
            patch.setattr(repo, "replay_targets", lambda: [identity])

            def interrupted():
                commit()
                raise ConnectionError("lost prune acknowledgement")
            patch.setattr(service.uow, "commit", interrupted)
            with pytest.raises(ConnectionError, match="lost prune"):
                maintenance.run("prune")
            patch.setattr(service.uow, "commit", commit)
            assert maintenance.run("prune")["removed"] == 1
            assert maintenance.run("prune")["removed"] == 0
        service.models.transport._discard()
        assert maintenance._read(identity)[3] == expected
        service.models.transport._discard()
        takeover_after_skip(setup, coordinator, identity)
        service = build_detector_service(session, setup.catalog)
        assert service.models.transport.pid is None
        assert service.advance_one(identity)["state"] == "evaluated"
        after = service.state(identity)["detector"]
        assert after["checkpoint"]["body"]["updates"] == 32 + 130
        reference = AwsModelFactory().restore(expected, restored["config"], restored["feature_keys"],
                                              restored["rule_hash"])
        assert reference.process([129 % 23]) == after["last_evaluated_projection"]["outcome"]["data"]["result"]
        assert reference.checkpoint(after["checkpoint"]["body"]["boundary"]) == after["checkpoint"]
        assert service.advance_one(identity)["state"] == "waiting"
