"""Shared server composition for HTTP and background aggregate scenarios."""

import os
from contextlib import contextmanager

from sqlalchemy.orm import Session

from .adapters.event_archive_files import ArchiveFileError, ArchiveFileStore
from .adapters.replication_slot import PostgreSQLReplicationSlotAdapter
from .aggregation.rules import Limits
from .config import settings
from .ecs import EcsCatalog
from .repositories.sqlalchemy import SqlAlchemyUnitOfWork
from .repositories.sqlalchemy.aggregates import SqlAlchemyAggregateRepository
from .repositories.sqlalchemy.capture import SqlAlchemyCaptureStateRepository
from .repositories.sqlalchemy.detectors import SqlAlchemyDetectorRepository
from .repositories.sqlalchemy.event_archive import SqlAlchemyEventArchiveRepository
from .repositories.sqlalchemy.evidence import SqlAlchemyCoverageEvidenceRepository
from .repositories.sqlalchemy.windows import SqlAlchemyWorkingWindowRepository
from .services.implementations.aggregates import AggregateService
from .services.implementations.event_archive import EventArchiveServiceImpl
from .services.implementations.wal_guard import CaptureGuard


def aggregate_limits() -> Limits:
    limits = Limits(**{name: int(os.environ["AGGREGATE_" + name.upper()])
                       for name in Limits.__dataclass_fields__
                       if "AGGREGATE_" + name.upper() in os.environ})
    if any(value <= 0 for value in vars(limits).values()) or limits.work_mem_mb > 32:
        raise ValueError("invalid aggregate resource limits")
    return limits


def build_aggregate_service(session: Session, catalog: EcsCatalog) -> AggregateService:
    limits = aggregate_limits()
    try:
        files = ArchiveFileStore(settings.archive_root) if settings.archive_root else None
    except ArchiveFileError:
        files = None
    archive = EventArchiveServiceImpl(SqlAlchemyEventArchiveRepository(session), files)

    bind = session.get_bind()

    @contextmanager
    def writer():
        with Session(bind, expire_on_commit=False) as independent:
            yield SqlAlchemyAggregateRepository(independent), SqlAlchemyUnitOfWork(independent)

    return AggregateService(SqlAlchemyAggregateRepository(session, archive),
        SqlAlchemyWorkingWindowRepository(session), SqlAlchemyCoverageEvidenceRepository(session),
        CaptureGuard(SqlAlchemyCaptureStateRepository(session), PostgreSQLReplicationSlotAdapter(session)),
        SqlAlchemyUnitOfWork(session), catalog, limits,
        detectors=SqlAlchemyDetectorRepository(session), writer=writer)
