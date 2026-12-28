"""Rebuild derived evidence without retaining a read snapshot during publication."""

from ...repositories.protocols import UnitOfWork
from ...repositories.protocols.aggregates import AggregateRepository


def refresh_history(repository: AggregateRepository, uow: UnitOfWork, source, budget, *, owner=None) -> int:
    with uow.read_snapshot():
        if owner is not None:
            repository.mark_run_query(owner)
        candidate = repository.prepare_history(source, budget)
    if candidate is None:
        return 0
    try:
        if owner is not None:
            repository.mark_run_query(owner)
        changed = repository.publish_history(candidate, budget)
        uow.commit()
        return changed
    except Exception:
        uow.rollback()
        raise
