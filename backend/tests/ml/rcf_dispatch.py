"""Run first in a fresh --rcf profile. Measure actual service dispatch and idle polling."""

import json
import os
from collections import Counter, defaultdict
from datetime import timedelta
from threading import Event, Timer
from time import perf_counter
from uuid import UUID, uuid4

from rcf_cycles import describe, storage
from rcf_service import catalog, database, point, synthetic_setup

from app.adapters.detector_lock import DetectorSessionLock
from app.detector_composition import WorkerDetectorServices, build_detector_service
from app.services.implementations.detector_worker import DetectorWorker

__all__ = ["catalog", "database"]

STEPS = 310


def create_series(db, ecs, dimensions, pending):
    world = synthetic_setup(db, ecs, f"vector{dimensions}", age=1200 if pending else 600)
    with db.session_factory.begin() as writer:
        for i in range(512 + pending):
            k = i - 512
            n = i if k < 0 else 512 + k * 13 // 31
            vector = [(n * (j+1) + n // (j+2)) % 997 for j in range(dimensions)]
            observed = k < 0 or (k+1) * 13 // 31 != k * 13 // 31
            point(world, i, vector, observed=int(observed), using=writer)
    with db.session_factory() as session:
        service = build_detector_service(session, ecs)
        return service.command("create", UUID(int=1), str(uuid4()), payload={
            "aggregate_id": str(world.card.id), "name": f"Dispatch {dimensions} {pending}",
            "config": {"sample_size": 256, "output_after": 256, "trees": 100, "seed": 42},
            "history_mode": "manual", "allow_warmup_gaps": True,
            "history_start_utc": world.anchor.isoformat(),
            "history_end_utc": (world.anchor + timedelta(seconds=512)).isoformat(),
            "evaluation_mode": "after_warmup"})["detector_id"]


def test_dispatch(database, catalog, tmp_path, capsys):
    with database.session_factory() as session:
        assert not build_detector_service(session, catalog).candidates(), "select dispatch first"
    ids = {create_series(database, catalog, d, n): name
           for d, n, name in ((6, STEPS, "six"), (12, STEPS, "twelve"), (6, 0, "idle"))}
    stop = Event()
    services = WorkerDetectorServices()
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    worker = DetectorWorker(database.session_factory, services, catalog, stop, lock,
                            tmp_path / "status.json", release_runtime=services.close)
    durations, first, last = defaultdict(list), {}, {}
    progress = Counter()
    execute = worker._step
    heartbeat = worker._heartbeat
    reports = []

    def report():
        begin = perf_counter()
        heartbeat()
        reports.append(perf_counter() - begin)

    def observe(identity, selection):
        name = ids[identity]
        begin = perf_counter()
        result = execute(identity, selection)
        now = perf_counter()
        kind = result["state"]
        durations[name, kind].append(now - begin)
        if kind in {"evaluated", "skipped"}:
            first.setdefault(name, begin)
            last[name] = now
            progress[name] += 1
        if kind in {"failed", "retry", "stale"} or min(progress["six"], progress["twelve"]) >= STEPS:
            stop.set()
        return result

    worker._step = observe
    worker._heartbeat = report
    before = storage(database)
    timeout = Timer(140, stop.set)
    timeout.start()
    start = perf_counter()
    try:
        with database.session_factory() as session:
            service = build_detector_service(session, catalog)
            for identity in ids:
                service.command("start", UUID(int=1), str(uuid4()), target=identity)
        worker.run()
    finally:
        timeout.cancel()
        timeout.join()
        services.close()
        lock.close()
    wall = perf_counter() - start
    after = storage(database)
    with capsys.disabled():
        print("RCF heartbeat", json.dumps(describe(reports)), flush=True)
        print("RCF dispatch", wall, max(last.values(), default=start) - min(first.values(), default=start),
              [int(b-a) for a, b in zip(before, after, strict=True)],
              json.dumps({f"{name}/{kind}": describe(times) for (name, kind), times in durations.items()}),
              flush=True)
    assert progress == {"six": STEPS, "twelve": STEPS}
    assert durations["idle", "waiting"]
    with database.session_factory() as session:
        service = build_detector_service(session, catalog)
        for identity, name in ids.items():
            head = service.repository.replay_head(identity)
            count = 0 if name == "idle" else STEPS
            assert head.sequence == count
            assert head.evaluations == count * 13 // 31 == len(durations[name, "evaluated"])
            service.uow.rollback()
            service.stop(identity)
