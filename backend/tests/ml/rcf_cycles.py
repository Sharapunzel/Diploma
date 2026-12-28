"""Explicit, isolated real PostgreSQL + AWS RCF series. Keep parity checks out of timings."""

import json
import resource
from datetime import timedelta
from math import ceil
from pathlib import Path
from time import perf_counter
from uuid import UUID, uuid4

import pytest
from rcf_service import (
    build_detector_service,
    catalog,
    coordinator,
    database,
    entity_history_request,
    freeze_attempt_clock,
    history,
    point,
    prepare,
    setup,
)
from sqlalchemy import select, text

from app.detection import replay
from app.detection.aws_rcf import AwsModelFactory
from app.detection.model_process import _wire_values
from app.models import DetectorEntityState, DetectorFullState, DetectorTransition
from app.services.implementations.detector_replay import DetectorReplayService

__all__ = ["catalog", "coordinator", "database", "setup"]


class Reference(AwsModelFactory):
    def restore(self, checkpoint, config, keys, rule_hash):
        model = super().restore(checkpoint, config, keys, rule_hash)
        process = model.process
        model.process = lambda values: process(_wire_values(keys, values))
        return model


def corpus(setup, entity):
    if entity:
        setup.anchor -= timedelta(hours=1)
        return entity_history_request(setup, 0, working_windows=130)
    history(setup)
    return None


def working_points(setup):
    # Legacy warmup uses the last available closure, regardless of wall time.
    # Publish these points only after both twins have accepted the same inputs.
    with setup.database.session_factory.begin() as writer:
        for i in range(260):
            point(setup, 480 + i, 1000 if i % 43 == 7 else (i * 13 + i // 7) % 17,
                  "unknown" if i in (0, 130, 131) else "complete", using=writer)


def start(service, setup, request, mode):
    if request:
        identity = service.command("create", UUID(int=1), uuid4().hex,
            payload={**request, "name": "Cycle test", "config": {**request["config"],
                                                                "adaptation_mode": mode}})["detector_id"]
    else:
        identity = service.create(setup.card.id, UUID(int=1), "Cycle test",
            config={"sample_size": 16, "output_after": 16, "trees": 20, "adaptation_mode": mode},
            include_empty_windows=True)
        freeze_attempt_clock(service, setup.cutoff)
    assert prepare(service, identity)["state"] == "prepared"
    assert service.warmup(identity) == {"state": "ready"}
    freeze_attempt_clock(service, setup.cutoff + timedelta(hours=2))
    return identity


def storage(database):
    with database.engine.connect() as conn:
        return conn.execute(text("""SELECT pg_current_wal_insert_lsn() - '0/0'::pg_lsn,
            pg_database_size(current_database()), pg_total_relation_size('logs.detectors'),
            pg_total_relation_size('logs.detector_full_states'),
            pg_total_relation_size('logs.detector_transitions')""")).one()


def describe(times):
    ordered = sorted(times)
    return {"n": len(times), "first": times[0], "total": sum(times), "min": ordered[0],
            "p50": ordered[ceil(.5 * len(times))-1], "p95": ordered[ceil(.95 * len(times))-1],
            "max": ordered[-1]}


def memory_kib(pid):
    status = Path(f"/proc/{pid}/status").read_text().splitlines()
    return {key.rstrip(":"): int(value) for key, value, unit in
            (line.split() for line in status if line.startswith(("VmRSS:", "VmHWM:"))) if unit == "kB"}


@pytest.mark.parametrize("setup", ["vector6", "vector12"], indirect=True)
def test_vector_cost(setup, capsys):
    """Same synthetic coordinates as the RPC timing, this time including PostgreSQL."""
    dimensions = int(setup.kind[6:])

    def vector(i):
        return [(i * (j + 1) + i // (j + 2)) % 997 for j in range(dimensions)]

    with setup.database.session_factory.begin() as writer:
        for i in range(512):
            point(setup, i, vector(i), using=writer)
    with setup.database.session_factory() as session:
        service = build_detector_service(session, setup.catalog)
        identity = service.create(setup.card.id, UUID(int=1), "Synthetic vector", include_empty_windows=False)
        freeze_attempt_clock(service, setup.anchor + timedelta(seconds=512))
        assert prepare(service, identity)["state"] == "prepared"
        assert service.warmup(identity) == {"state": "ready"}
        freeze_attempt_clock(service, setup.anchor + timedelta(hours=1))
        with setup.database.session_factory.begin() as writer:
            for i in range(60):
                point(setup, 512 + i, vector(512 + i // 2), observed=int(i % 2 == 0), using=writer)
        times = {"evaluated": [], "skipped": []}
        phases = []
        before = storage(setup.database)
        for i in range(60):
            started = perf_counter()
            result = service.advance_one(identity)
            elapsed = perf_counter() - started
            assert result["state"] == ("evaluated" if i % 2 == 0 else "skipped"), result.get("reason")
            times[result["state"]].append(elapsed)
            phases.append(service.transition_timings)
        after = storage(setup.database)
        assert service.state(identity)["detector"]["checkpoint"]["body"]["updates"] == 542
        with capsys.disabled():
            print("RCF vector", dimensions, json.dumps({key: describe(values) for key, values in times.items()}),
                  [int(b-a) for a, b in zip(before, after, strict=True)], json.dumps(phases), flush=True)


@pytest.mark.parametrize("setup", ["vector6", "vector12"], indirect=True)
def test_vector_series(setup, capsys):
    """Include dispatch metadata, both checkpoints and skips. No worker loop or broker."""
    dimensions = int(setup.kind[6:])

    def vector(i):
        return [(i * (j + 1) + i // (j + 2)) % 997 for j in range(dimensions)]

    with setup.database.session_factory.begin() as writer:
        for i in range(512):
            point(setup, i, vector(i), using=writer)
    with setup.database.session_factory() as session:
        service = build_detector_service(session, setup.catalog)
        identity = service.create(setup.card.id, UUID(int=1), "Long vector", include_empty_windows=False)
        freeze_attempt_clock(service, setup.anchor + timedelta(seconds=512))
        started = perf_counter()
        assert prepare(service, identity)["state"] == "prepared"
        assert service.warmup(identity) == {"state": "ready"}
        preparation = perf_counter() - started
        # 260 evaluations, 360 excluded empty windows. The fixed clock
        # selects completed fixture inputs only. Timings use perf_counter.
        with setup.database.session_factory.begin() as writer:
            for i in range(620):
                n = i * 13 // 31
                observed = int((i + 1) * 13 // 31 != n)
                point(setup, 512 + i, vector(512 + n), observed=observed, using=writer)
        freeze_attempt_clock(service, setup.anchor + timedelta(hours=1))
        times = {"evaluated": [], "skipped": [], "snapshot": []}
        before = storage(setup.database)
        series_started = perf_counter()
        count = 0
        for i in range(620):
            started = perf_counter()
            service.worker_state(identity)
            result = service.advance_one(identity)
            elapsed = perf_counter() - started
            kind = result["state"]
            if kind == "evaluated":
                count += 1
                if count % replay.SNAPSHOT_INTERVAL == 0:
                    kind = "snapshot"
            times[kind].append(elapsed)
            assert count == (i + 1) * 13 // 31
        total = perf_counter() - series_started
        after = storage(setup.database)
        assert count == 260 and len(times["snapshot"]) == 2 and len(times["skipped"]) == 360
        usage = {"worker": memory_kib("self"), "child": memory_kib(service.models.transport.pid)}
        service.models.transport._discard()
        assert service.state(identity)["detector"]["checkpoint"]["body"]["updates"] == 772
        with capsys.disabled():
            print("RCF long vector", dimensions, preparation, total,
                  json.dumps({key: describe(values) for key, values in times.items()}),
                  [int(b-a) for a, b in zip(before, after, strict=True)], json.dumps(usage), flush=True)


def test_cycles(setup, capsys):
    request = corpus(setup, False)
    with setup.database.session_factory() as session:
        service = build_detector_service(session, setup.catalog)
        identity = start(service, setup, request, "adaptive")
        working_points(setup)
        measurements = {"evaluated": [], "skipped": []}
        before = storage(setup.database)
        for _ in range(260):
            began = perf_counter()
            result = service.advance_one(identity)
            assert result["state"] in measurements, result
            measurements[result["state"]].append(perf_counter() - began)
        after = storage(setup.database)
        assert len(measurements["evaluated"]) == 257
        head = service.repository.replay_head(identity)
        assert (head.evaluations, head.sequence) == (257, 260)
        transitions = list(session.scalars(select(DetectorTransition).where(
            DetectorTransition.detector_id == identity).order_by(DetectorTransition.sequence)))
        copies = list(session.scalars(select(DetectorFullState.sequence).where(
            DetectorFullState.detector_id == identity).order_by(DetectorFullState.sequence)))
        assert len(transitions) == 260
        assert copies == [0] + [t.sequence for t in transitions if t.payload["full"]]
        assert len(copies) == 1 + 257 // replay.SNAPSHOT_INTERVAL
        for i, row in enumerate(transitions, start=1):
            assert row.sequence == i
            assert replay.transition_checksum(row) == row.checksum
            assert row.payload["first"] == row.payload["last"] == i + 479
            assert (row.payload["values"] is None) == (i in (1, 131, 132))
            if i > 1:
                assert row.payload["from"]["link"] == transitions[i-2].checksum
        assert head.position["link"] == transitions[-1].checksum
        with capsys.disabled():
            print("RCF cycles", json.dumps({key: describe(values) for key, values in measurements.items()}),
                  [int(b-a) for a, b in zip(before, after, strict=True)],
                  resource.getrusage(resource.RUSAGE_SELF).ru_maxrss, len(copies), flush=True)
        if replay.SNAPSHOT_INTERVAL == 128:
            assert copies == [0, 129, 259]
            session.rollback()
            last = service.state(identity)["detector"]
            original = last["checkpoint"]
            assert original["body"]["updates"] == 32 + 257
            maintenance = DetectorReplayService(service.repository, service.uow, service.models, service.owner)
            started = perf_counter()
            assert maintenance.run("prune")["removed"] >= 261
            elapsed = perf_counter() - started
            assert list(session.scalars(select(DetectorTransition.sequence).where(
                DetectorTransition.detector_id == identity))) == [260]
            session.rollback()
            service.models.transport._discard()
            started = perf_counter()
            assert service.state(identity)["detector"]["checkpoint"] == original
            with capsys.disabled():
                print("RCF prune and cold recovery", elapsed, perf_counter() - started, flush=True)
            point(setup, 740, 1000)
            assert service.advance_one(identity)["state"] == "evaluated"
            reference = AwsModelFactory().restore(original, last["config"], last["feature_keys"], last["rule_hash"])
            observed = service.state(identity)["detector"]
            assert reference.process([1000]) == observed["last_evaluated_projection"]["outcome"]["data"]["result"]
            assert reference.checkpoint(observed["checkpoint"]["body"]["boundary"]) == observed["checkpoint"]


def normalized(value):
    # Only wall times and the twin's own ID differ between two publications.
    if isinstance(value, dict):
        return {key: normalized(v) for key, v in value.items() if key not in {
            "actual_started_at", "actual_completed_at", "detector_id"}}
    if isinstance(value, list):
        return [normalized(v) for v in value]
    return value


def inspect_step(service, identity, session):
    result = service.advance_one(identity)
    assert result["state"] in {"evaluated", "skipped"}
    detector = service.state(identity)["detector"]
    states = session.execute(select(DetectorEntityState.entity_key, DetectorEntityState.state,
        DetectorEntityState.last_outcome).where(DetectorEntityState.detector_id == identity)
        .order_by(DetectorEntityState.entity_key)).all()
    service.uow.rollback()
    return (normalized(result), normalized({k: detector[k] for k in (
        "consumed_index", "evaluated_index", "consumed_entity_key", "last_consumed_projection",
        "last_evaluated_projection", "revision")}), detector["checkpoint"],
        normalized([list(row) for row in states]))


@pytest.mark.parametrize("entity", [False, True])
@pytest.mark.parametrize("mode", ["adaptive", "fixed"])
def test_cycle_parity(setup, entity, mode, monkeypatch):
    request = corpus(setup, entity)
    with setup.database.session_factory() as session, setup.database.session_factory() as other:
        service = build_detector_service(session, setup.catalog)
        ref = build_detector_service(other, setup.catalog)
        identity = start(service, setup, request, mode)
        twin = start(ref, setup, request, mode)
        if not entity:
            working_points(setup)
        ref.models = Reference()
        for i in range(260):
            actual = inspect_step(service, identity, session)
            with monkeypatch.context() as patch:
                patch.setattr(replay, "SNAPSHOT_INTERVAL", 1)
                expected = inspect_step(ref, twin, other)
            assert actual == expected, i
