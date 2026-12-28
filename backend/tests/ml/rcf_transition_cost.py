"""Opt-in real runtime timing, independent of production logs."""

import json
from dataclasses import asdict
from time import perf_counter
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
    stored,
)
from sqlalchemy import func, select

from app.detection import replay
from app.detection.aws_rcf import AwsModelFactory
from app.detection.contracts import ModelConfig, canonical
from app.detection.execution import ExecutionOwner
from app.detection.model_process import BoundedModelFactory, CandidateModel
from app.models import DetectorEntityState
from app.schemas.detectors import DetectorHistoryRequest

__all__ = ["catalog", "coordinator", "database", "setup"]


@pytest.mark.parametrize("keys", [1, 32, 256, 512])
def test_entity_transition_cost(setup, keys, capsys, monkeypatch):
    """Measure saved personal histories and one committed step of a shared model."""
    windows = 34 if keys == 1 else 4
    request = entity_history_request(setup, 0, [f"user-{i}" for i in range(keys)], windows)
    options = dict(request["config"])
    del options["adaptation_mode"]
    body = DetectorHistoryRequest.model_validate({**request, "config": options})
    times = {}

    def measure(name, fn, *args, **kwargs):
        start = perf_counter()
        result = fn(*args, **kwargs)
        times.setdefault(name, []).append(perf_counter() - start)
        return result

    with setup.database.session_factory() as session:
        service = build_detector_service(session, setup.catalog)
        preview = measure("form", service.public_history_check, body)
        assert preview.status == "suitable", preview.status
        assert preview.entity_history.observed_entities == keys
        receipt = service.command("create", UUID(int=1), uuid4().hex,
                                  payload={**request, "name": f"Personal {keys}"})
        identity = receipt["detector_id"]
        service.start(identity)
        service.begin_start(identity)
        for name in ("read_context", "entity_state", "save_entity_transition"):
            method = getattr(service.repository, name)
            monkeypatch.setattr(service.repository, name,
                lambda *args, name=name, method=method, **kw: measure(name, method, *args, **kw))
        prepared = measure("prepare", service.prepare_warmup, identity)
        assert prepared["state"] == "prepared", prepared.get("reason")
        assert prepared["inputs"] == max(32, keys)
        assert measure("warmup", service.warmup, identity) == {"state": "ready"}
        step = measure("advance", service.advance_one, identity)
        assert step["state"] == "evaluated", step.get("reason")
        assert len(times["read_context"]) == 3
        assert len(times["entity_state"]) >= 1 and len(times["save_entity_transition"]) == 1
        saved = service.state(identity)["detector"]
        assert saved["consumed_index"] == windows
        assert (saved["consumed_entity_key"] is None) == (keys == 1)
        states, size = session.execute(select(func.count(), func.sum(func.pg_column_size(
            DetectorEntityState.state))).where(DetectorEntityState.detector_id == identity)).one()
        assert states == keys
        with capsys.disabled():
            print("RCF entity", keys, windows, size, len(canonical(saved["checkpoint"]).encode()),
                  json.dumps(times), flush=True)


@pytest.mark.parametrize("reuse", [False, True])
def test_transition_cost(setup, capsys, monkeypatch, reuse):
    monkeypatch.setattr(replay, "SNAPSHOT_INTERVAL", 1)
    if not reuse:
        monkeypatch.setattr(BoundedModelFactory, "resident", False)
        monkeypatch.setattr(CandidateModel, "track", lambda *args: None)
    history(setup)
    identity = prepared(setup)
    samples = []
    for index in range(480, 490):
        point(setup, index, 1 + index % 3)
        with setup.database.session_factory() as session:
            service = build_detector_service(session, setup.catalog)
            reads = []
            read = service.repository.read_context

            def timed_read(identity, read=read, reads=reads, **kwargs):
                start = perf_counter()
                context = read(identity, **kwargs)
                reads.append(perf_counter() - start)
                return context

            service.repository.read_context = timed_read
            start = perf_counter()
            result = service.advance_one(identity)
            elapsed = perf_counter() - start
            assert result["state"] == "evaluated"
            assert len(reads) == 1
            samples.append({"seconds": elapsed, "contexts": reads, "phases": service.transition_timings})
    assert stored(setup, identity)["consumed_index"] == 489
    with capsys.disabled():
        print("RCF steps", json.dumps(samples), reuse, flush=True)
    assert sum(s["phases"]["runtime"].get("reuse", 0) for s in samples) == (9 if reuse else 0)


def sample_rows(dimensions):
    config = asdict(ModelConfig(dimensions=dimensions))
    keys = [f"metric{i}" for i in range(dimensions)]
    rows = [[(i * (j + 1) + i // (j + 2)) % 997 for j in range(dimensions)]
            for i in range(522)]
    return config, keys, rows


@pytest.mark.parametrize("dimensions", [6, 12])
@pytest.mark.parametrize("reuse", [False, True])
def test_model_cost(database, catalog, dimensions, capsys, reuse):
    """Measure model, RPC and checkpoint only, without SQL or lock time."""
    config, keys, rows = sample_rows(dimensions)
    with database.session_factory() as session:
        factory = build_detector_service(session, catalog).models
        checkpoint = factory.warmup(config, keys, "synthetic", rows[:512])
        owner = ExecutionOwner(uuid4(), 1, 1)
        detector = {"id": uuid4(), "config": config, "config_hash": "synthetic", "execution_generation": 1,
                        "feature_keys": keys, "rule_hash": "synthetic"}
        for i, values in enumerate(rows[512:]):
            start = perf_counter()
            candidate = factory.restore(checkpoint, config, keys, "synthetic")
            if reuse:
                candidate.track(dict(detector, checkpoint=checkpoint, revision=i,
                    evaluated_index=i-1, consumed_index=i-1), owner, 1, {"id": i, "window_index": i}, None)
            result = candidate.process(values)
            checkpoint = candidate.checkpoint(str(i))
            phases = factory.transport.last_timings
            candidate.finish(True)
            elapsed = perf_counter() - start
            assert bool(phases.get("reuse")) == bool(reuse and i)
            assert checkpoint["body"]["updates"] == 513 + i
            with capsys.disabled():
                print("RCF model", dimensions, json.dumps({
                    "seconds": elapsed, "size": len(canonical(checkpoint).encode()),
                    "score": result["score"], "phases": phases, "reuse": reuse}), flush=True)


@pytest.mark.parametrize("dimensions", [6, 12])
def test_restore_comparison(dimensions, capsys):
    """Compare mapper round trips with continuous execution in an isolated JVM.

    The historical reference always restores. Replaying the same continuous
    path must be exact.
    """
    config, keys, rows = sample_rows(dimensions)
    factory = AwsModelFactory()
    initial = factory.warmup(config, keys, "synthetic", rows[:512])
    current = initial
    active = factory.restore(initial, config, keys, "synthetic")
    outputs = []
    for i, values in enumerate(rows[512:]):
        restored = factory.restore(current, config, keys, "synthetic")
        reference = restored.process(values)
        current = restored.checkpoint(str(i))
        start = perf_counter()
        result = active.process(values)
        computed = perf_counter()
        saved = active.checkpoint(str(i), continue_in_memory=True)
        ended = perf_counter()
        outputs.append(result)
        assert result == reference
        assert current == saved
        assert saved["body"]["updates"] == current["body"]["updates"] == i + 513
        with capsys.disabled():
            print("RCF comparison", dimensions, i, json.dumps({
                "process": computed - start, "checkpoint": ended - computed,
                "different_fields": sorted(k for k in reference if reference[k] != result[k]),
                "same_checkpoint": current["sha256"] == saved["sha256"],
                "score_difference": abs(reference["score"] - result["score"])}), flush=True)
    replay = factory.restore(initial, config, keys, "synthetic")
    for i, values in enumerate(rows[512:]):
        assert replay.process(values) == outputs[i]
        if i < len(outputs) - 1:
            replay.normalize()
    assert replay.checkpoint("9") == saved


def test_long_restore_parity(capsys):
    """Compare every mapper field as well as predictions, outside the timed service run."""
    factory = AwsModelFactory()
    config = asdict(ModelConfig(dimensions=1, trees=20, sample_size=16, output_after=16))
    keys = ["n"]
    snapshot = factory.warmup(config, keys, "synthetic", [[1 + i % 3] for i in range(448, 480)])
    live = factory.restore(snapshot, config, keys, "synthetic")
    first = {}
    for i in range(257):
        cold = factory.restore(snapshot, config, keys, "synthetic")
        values = [1000 if i % 43 == 7 else (i * 13 + i // 7) % 17]
        expected = cold.process(values)
        actual = live.process(values)
        snapshot = cold.checkpoint(str(i))
        candidate = live.checkpoint(str(i), continue_in_memory=True)
        for name, old, new in (("output", expected, actual),
                               ("mapper", snapshot["body"]["mapper"], candidate["body"]["mapper"])):
            different = sorted(k for k in old if old[k] != new[k])
            if different and name not in first:
                first[name] = (i, different)
                with capsys.disabled():
                    print("RCF first difference", name, i, different, flush=True)
        if snapshot != candidate:
            first.setdefault("state", i)
    assert not first, first
