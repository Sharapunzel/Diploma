"""Exact per-score comparison, separate from the timed worker runs."""

import json
import os
from dataclasses import asdict
from datetime import timedelta
from pathlib import Path
from time import perf_counter
from uuid import UUID

from rcf_service import (
    build_detector_service,
    catalog,
    coordinator,
    database,
    freeze_attempt_clock,
    point,
    prepare,
    synthetic_setup,
)
from sqlalchemy import select

from app.detection.aws_rcf import AwsModelFactory
from app.detection.checkpoint import seal_checkpoint
from app.detection.contracts import ModelConfig, digest
from app.detection.replay import SNAPSHOT_INTERVAL
from app.models import DetectorOutcome, DetectorTransition, Finding

__all__ = ["catalog", "coordinator", "database"]

TARGET = 4445
FIRST = int(os.environ["VECTOR_OFFSET"])
ROOT = Path("/tmp/vector-checkpoints")


def check_restart(db, ecs, keys, rows, base, expected, monkeypatch):
    # Reuse a verified full state at an interval boundary for a short isolated
    # service series. The diagnostic grid counts only evaluated inputs.
    world = synthetic_setup(db, ecs, "vector12", keys=keys)
    block = rows[512 + FIRST:512 + TARGET + 3]
    with db.session_factory.begin() as writer:
        for i, (_, values) in enumerate(rows[:512]):
            point(world, i, values, observed=1, using=writer)
    with db.session_factory() as session:
        service = build_detector_service(session, ecs)
        identity = service.create(world.card.id, UUID(int=1), "Partial recovery", include_empty_windows=False)
        freeze_attempt_clock(service, world.anchor + timedelta(seconds=512))
        assert prepare(service, identity)["state"] == "prepared"

        def resume(config, ordered, rule_hash, inputs):
            assert config == base["body"]["config"] and ordered == keys
            assert [list(row) for row in inputs] == [v for _, v in rows[:512]]
            return seal_checkpoint({**base["body"], "rule_hash": rule_hash})

        with monkeypatch.context() as patch:
            patch.setattr(service.models, "warmup", resume)
            assert service.warmup(identity) == {"state": "ready"}
        freeze_attempt_clock(service, world.anchor + timedelta(hours=1))
        with db.session_factory.begin() as writer:
            for i, (_, values) in enumerate(block, 512):
                point(world, i, values, observed=1, using=writer)
        for n, _ in enumerate(block, 1):
            evaluation = FIRST + n
            result = service.advance_one(identity)
            assert result["state"] == "evaluated"
            if evaluation < TARGET:
                continue
            if evaluation == TARGET:
                assert service.models.transport._discard() is not None
            detector = service.state(identity)["detector"]
            head = service.repository.replay_head(identity)
            assert head.sequence == head.evaluations == n and head.snapshot_sequence == 0
            assert detector["consumed_index"] == detector["evaluated_index"] == 511 + n
            outcome = session.scalars(select(DetectorOutcome).where(
                DetectorOutcome.detector_id == identity, DetectorOutcome.window_index == 511 + n)).one()
            observed = outcome.data["result"]
            step = session.get(DetectorTransition, (identity, n))
            assert observed == expected[evaluation][0] and step.payload["result"] == digest(observed)
            actual = detector["checkpoint"]["body"]
            reference = expected[evaluation][1]["body"]
            assert actual["boundary"] == str(outcome.working_point_id)
            assert {**actual, "rule_hash": reference["rule_hash"], "boundary": reference["boundary"]} == reference
            findings = session.scalars(select(Finding).where(
                Finding.detector_id == identity, Finding.working_point_id == outcome.working_point_id)).all()
            assert len(findings) == int(observed["grade"] > 0)
            if findings:
                assert all(findings[0].data[key] == value for key, value in observed.items())
            service.uow.rollback()


def test_vectors(capsys, monkeypatch, request):
    source = json.loads(Path("/tmp/coordinates.json").read_bytes())
    rows, keys = source["rows"], source["keys"]
    assert len(rows) == 8621 and keys[7] == "failure"
    config = asdict(ModelConfig(dimensions=12))
    factory = AwsModelFactory()
    if FIRST:
        prior = json.loads((ROOT / f"{FIRST}.json").read_bytes())
        assert prior["count"] == FIRST
        snapshot, chain = prior["snapshot"], prior["chain"]
        assert snapshot["body"]["updates"] == FIRST + 512
    else:
        snapshot = factory.warmup(config, keys, "diagnostic", [values for _, values in rows[:512]])
        chain = None
    base = snapshot
    model = factory.restore(snapshot, config, keys, "diagnostic")
    start = perf_counter()
    expected = {}
    last = min(FIRST + 256, len(rows) - 512)
    with capsys.disabled():
        for i, (k, values) in enumerate(rows[512 + FIRST:512 + last], FIRST + 1):
            reference = factory.restore(snapshot, config, keys, "diagnostic")
            old = reference.process(values)
            result = model.process(values)
            assert old == result, (i, k)
            snapshot = reference.checkpoint(str(k))
            active = model.checkpoint(str(k), continue_in_memory=True)
            assert active == snapshot, (i, k, "state")
            chain = digest([chain, i, k, result, snapshot["sha256"]])
            if "attribution_unavailable" in result:
                print("partial attribution", i, k, result["score"], result["grade"],
                      result["attribution_unavailable"], flush=True)
            if i == TARGET:
                assert k == 11786 and result["grade"] == 1 and result["score"] == 1.2126135608522184
                assert result["attribution"][7] is None
                assert result["attribution_unavailable"] == [{
                    "key": keys[7], "reason": "rcf_small_negative_sum",
                    "high": -5.330525287415579e-13, "low": -5.330525287415579e-13}]
            if TARGET <= i <= TARGET + 3:
                expected[i] = result, snapshot
            if i % SNAPSHOT_INTERVAL == 0 or i == last:
                print("exact history", i, k, chain, perf_counter() - start, flush=True)
    if expected:
        check_restart(request.getfixturevalue("database"), request.getfixturevalue("catalog"),
                      keys, rows, base, expected, monkeypatch)
        with capsys.disabled():
            print("journal restart", TARGET, TARGET + 3, flush=True)
    with (ROOT / f"{last}.json").open("x", encoding="ascii") as output:
        json.dump({"count": last, "snapshot": snapshot, "chain": chain}, output, allow_nan=False)
