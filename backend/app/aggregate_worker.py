"""Composition root for the permanent aggregate worker (no Kafka credentials)."""

import atexit
import json
import logging
import multiprocessing
import os
import signal
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from pathlib import Path
from threading import Event

from .adapters.wal_bootstrap import read_setting
from .aggregate_composition import aggregate_limits, build_aggregate_service
from .db import Database
from .ecs import PackagedEcsCatalog
from .services.implementations.aggregate_worker import AggregateWorker

LOGGER = logging.getLogger(__name__)
_child = None


def _initialize_process():
    global _child
    # Spawn never inherits the coordinator's PostgreSQL sockets or sessions.
    database = Database(read_setting("DATABASE_URL"))
    atexit.register(database.dispose)
    # Resolve the Compose host in this process before the first timed
    # checkout. The deadline hook cannot perform DNS during a window.
    with database.engine.connect():
        pass
    _child = AggregateWorker(database.session_factory, build_aggregate_service,
                             PackagedEcsCatalog.load(), Event())


def _execute_job(job):
    return _child.execute(job)


def main():
    stop = Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop.set())
    database = Database(read_setting("DATABASE_URL"))
    try:
        status = Path("/tmp/aggregate-worker.json")
        def observe(payload):
            temporary = status.with_suffix(".next")
            temporary.write_text(json.dumps(payload), encoding="utf-8")
            temporary.replace(status)
        worker = AggregateWorker(database.session_factory, build_aggregate_service, PackagedEcsCatalog.load(), stop,
            operation_memory_mb=aggregate_limits().total_memory_mb, observe=observe,
            processes=int(os.environ.get("AGGREGATE_PROCESSES", "4")), dispatch=_execute_job)
        while not stop.is_set():
            try:
                with ProcessPoolExecutor(max_workers=worker.admission.capacity,
                        mp_context=multiprocessing.get_context("spawn"),
                        initializer=_initialize_process) as pool:
                    # Spawn is lazy. Start all slots during service startup,
                    # before an administrator submits a short preview.
                    for _ in range(worker.admission.capacity):
                        pool.submit(os.getpid)
                    worker.run(pool)
            except BrokenProcessPool:
                LOGGER.exception("aggregate_process_lost")
                stop.wait(1)
    finally:
        database.dispose()


if __name__ == "__main__":
    main()
