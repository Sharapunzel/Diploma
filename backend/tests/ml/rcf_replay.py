"""Run first in a fresh --rcf database, before fault cases deliberately damage history."""

import os
import subprocess
import sys
from uuid import UUID, uuid4

import pytest
from rcf_service import (
    build_detector_service,
    catalog,
    coordinator,
    database,
    entity_history_request,
    history,
    point,
    prepared,
    setup,
)
from sqlalchemy import select, text

from app.detection.aws_rcf import AwsModelFactory
from app.detection.contracts import DetectionError
from app.detection.model_process import _wire_values
from app.models import Detector, DetectorEntityState, DetectorFullState, DetectorTransition
from app.services.implementations.detector_replay import DetectorReplayService

__all__ = ["catalog", "coordinator", "database", "setup"]


def migrate(action, revision, *, refused=False):
    url = os.environ["TEST_DATABASE_URL"]
    assert "/diploma_test_review_" in url
    env = {**os.environ, "DATABASE_URL": url}
    env.pop("DATABASE_URL_FILE", None)
    result = subprocess.run([sys.executable, "-B", "-m", "alembic", action, revision],
        env=env, check=False, capture_output=True, text=True)
    if refused:
        assert result.returncode and "Materialize and verify" in result.stderr
    else:
        assert result.returncode == 0, result.stderr[-500:]


def facts(database, identity):
    with database.session_factory() as session:
        detector = session.get(Detector, identity)
        return (detector.consumed_index, detector.evaluated_index, detector.consumed_entity_key,
            detector.last_consumed_projection, detector.last_evaluated_projection,
            list(session.execute(select(DetectorEntityState.entity_key, DetectorEntityState.state,
                DetectorEntityState.last_outcome).where(DetectorEntityState.detector_id == identity)
                .order_by(DetectorEntityState.entity_key))),
            session.execute(text("""SELECT (SELECT count(*) FROM logs.detector_outcomes WHERE detector_id=:d),
                (SELECT count(*) FROM logs.findings WHERE detector_id=:d)"""), {"d": identity}).one())


def test_rollback_mid_window(setup):
    request = entity_history_request(setup, 0)
    request["config"]["adaptation_mode"] = "adaptive"
    with setup.database.session_factory() as session:
        service = build_detector_service(session, setup.catalog)
        identity = service.command("create", UUID(int=1), uuid4().hex,
            payload={**request, "name": "Replay migration"})["detector_id"]
        service.start(identity)
        service.begin_start(identity)
        assert service.prepare_warmup(identity)["state"] == "prepared"
        assert service.warmup(identity) == {"state": "ready"}
        assert service.advance_one(identity)["state"] == "evaluated"
        saved = service.state(identity)["detector"]
        with setup.database.session_factory() as raw:
            base_checkpoint = raw.get(Detector, identity).checkpoint
        assert saved["consumed_entity_key"] is not None
        before = facts(setup.database, identity)
        migrate("downgrade", "0057_history_versions", refused=True)
        maintenance = DetectorReplayService(service.repository, service.uow, service.models, service.owner)
        assert maintenance.run("rollback")["detectors"] >= 1
        migrate("downgrade", "0057_history_versions")
        with setup.database.session_factory() as previous:
            detector = previous.get(Detector, identity)
            assert detector.checkpoint == saved["checkpoint"]
            assert detector.revision == saved["revision"] + int(saved["checkpoint"] != base_checkpoint)
            reference = AwsModelFactory().restore(detector.checkpoint, detector.config,
                                                  detector.feature_keys, detector.rule_hash)
        assert facts(setup.database, identity) == before
        migrate("upgrade", "head")
        assert facts(setup.database, identity) == before
        assert maintenance.run("verify")["detectors"] >= 1
        assert service.advance_one(identity)["state"] == "evaluated"
        after = service.state(identity)["detector"]
        assert after["consumed_entity_key"] is None
        data = after["last_evaluated_projection"]["outcome"]["data"]
        result = reference.process(_wire_values(after["feature_keys"], data["prepared_input"]))
        assert result == data["result"]
        assert reference.checkpoint(after["checkpoint"]["body"]["boundary"]) == after["checkpoint"]


def test_recovery_rejects_bad_snapshot(setup):
    history(setup)
    identity = prepared(setup)
    point(setup, 480, 1)
    with setup.database.session_factory() as session:
        service = build_detector_service(session, setup.catalog)
        assert service.advance_one(identity)["state"] == "evaluated"
        original = facts(setup.database, identity)
        maintenance = DetectorReplayService(service.repository, service.uow, service.models, service.owner)
        with setup.database.session_factory.begin() as writer:
            base = writer.get(DetectorFullState, (identity, 0))
            expected = base.checksum
            base.checksum = "0" * 64
            row = writer.get(DetectorTransition, (identity, 1))
            previous = row.checksum
            row.checksum = "0" * 64
            latest = writer.get(DetectorFullState, (identity, 1))
            if latest:
                latest.checksum = "0" * 64
        with pytest.raises(DetectionError, match="checkpoint_replay"):
            maintenance.run("rollback")
        assert facts(setup.database, identity) == original
        with setup.database.session_factory.begin() as writer:
            writer.get(DetectorFullState, (identity, 0)).checksum = expected
        with pytest.raises(DetectionError, match="checkpoint_replay"):
            maintenance.run("verify")
        with setup.database.session_factory.begin() as writer:
            writer.get(DetectorTransition, (identity, 1)).checksum = previous
        assert maintenance.run("verify")["detectors"] >= 1
        assert facts(setup.database, identity) == original
