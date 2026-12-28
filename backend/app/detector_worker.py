"""Permanent detector-worker composition and process lifecycle."""
import argparse
import signal
import sys
from threading import Event
from uuid import uuid4

from .adapters.detector_lock import DetectorSessionLock
from .adapters.wal_bootstrap import read_setting
from .db import Database
from .detector_composition import WorkerDetectorServices, bounded_database_url
from .ecs import PackagedEcsCatalog
from .services.implementations.detector_replay import DetectorReplayService
from .services.implementations.detector_worker import DetectorWorker


def main(argv=()):
    parser = argparse.ArgumentParser()
    parser.add_argument("--replay", choices=("verify", "prune", "rollback"))
    args = parser.parse_args(argv)
    stop = Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop.set())
    url = read_setting("DATABASE_URL")
    database = Database(bounded_database_url(url))
    services = WorkerDetectorServices()
    try:
        if args.replay:
            lock = DetectorSessionLock(url)
            try:
                pid = lock.acquire()
                if pid is None:
                    raise RuntimeError("detector_worker_active")
                with database.session_factory() as session:
                    service = services(session, PackagedEcsCatalog.load(), None, stop)
                    owner = service.acquire_owner(uuid4(), pid)
                    maintenance = DetectorReplayService(service.repository, service.uow, service.models, owner)
                    print(maintenance.run(args.replay))
            finally:
                lock.close()
            return
        DetectorWorker(database.session_factory, services, PackagedEcsCatalog.load(),
                       stop, DetectorSessionLock(url), release_runtime=services.close).run()
    finally:
        services.close()
        database.dispose()


if __name__ == "__main__":
    main(sys.argv[1:])
