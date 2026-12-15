"""Remove only a fixture-owned aggregate graph, retaining other tests' data."""

from contextlib import contextmanager

from sqlalchemy import delete, event, select, update

from app.models import (
    Aggregate,
    AggregateCleanupOperation,
    AggregateClosure,
    AggregateCommand,
    AggregateEntity,
    AggregateHistorySpan,
    AggregateLateEvent,
    AggregateMembership,
    AggregateRetentionState,
    AggregateRun,
    AggregateRunEvent,
    AggregateRunGroup,
    AggregateSchedule,
    AggregateSnapshot,
    AggregateTimeExclusion,
    AggregateWindowAttempt,
    Detector,
    DetectorCommand,
    DetectorEntityState,
    DetectorOutcome,
    DetectorRecovery,
    DetectorWarmup,
    EntityAggregateMembership,
    EntityAggregatePoint,
    Finding,
    HistoricalAggregatePoint,
    WorkingWindowPoint,
)


@contextmanager
def source_workspaces(database, source_id):
    """Keep the ownership link even when publication or revocation drops the attempt."""
    attempts = {}

    @event.listens_for(database.session_factory, "after_flush")
    def remember_attempts(session, _context):
        for row in session.new:
            if isinstance(row, AggregateWindowAttempt):
                attempts[row.attempt_id] = row.aggregate_id

    try:
        yield
    finally:
        event.remove(database.session_factory, "after_flush", remember_attempts)
        with database.session_factory.begin() as session:
            owned = set(session.scalars(select(Aggregate.id).where(
                Aggregate.source_identity == source_id)))
            run_ids = {key for key, aggregate_id in attempts.items() if aggregate_id in owned}
            # Background previews and synchronous receipts both store their source in request.
            run_ids.update(session.scalars(select(AggregateRun.id).where(
                AggregateRun.request["source_id"].astext == str(source_id))))
            if run_ids:
                # All generations and result versions belong to the same run.
                for model in (AggregateRunGroup, AggregateRunEvent):
                    session.execute(delete(model).where(model.run_id.in_(run_ids)))
                session.execute(delete(AggregateRun).where(AggregateRun.id.in_(run_ids)))


def delete_aggregate(session, identity):
    aggregate = session.get(Aggregate, identity)
    if aggregate is None:
        return
    detector_ids = list(session.scalars(select(Detector.id).where(Detector.aggregate_id == identity)))
    if detector_ids:
        for model in (DetectorCommand, DetectorOutcome, DetectorRecovery):
            session.execute(delete(model).where(model.detector_id.in_(detector_ids)))
        session.execute(delete(DetectorEntityState).where(
            DetectorEntityState.detector_id.in_(detector_ids)))
        session.execute(update(Detector).where(Detector.id.in_(detector_ids)).values(
            active_attempt_id=None, revision=Detector.revision + 1))
        session.execute(delete(DetectorWarmup).where(DetectorWarmup.detector_id.in_(detector_ids)))
        session.execute(delete(Detector).where(Detector.id.in_(detector_ids)))
    closure_ids = select(AggregateClosure.origin_point_id).where(AggregateClosure.aggregate_id == identity)
    session.execute(delete(Finding).where(Finding.working_point_id.in_(closure_ids)))
    session.execute(delete(AggregateRetentionState).where(AggregateRetentionState.aggregate_id == identity))
    for model in (AggregateMembership, EntityAggregateMembership, EntityAggregatePoint,
                  AggregateSnapshot, AggregateLateEvent):
        session.execute(delete(model).where(model.closure_id.in_(closure_ids)))
    session.execute(delete(AggregateEntity).where(AggregateEntity.aggregate_id == identity))
    session.execute(delete(AggregateClosure).where(AggregateClosure.aggregate_id == identity))
    session.execute(delete(WorkingWindowPoint).where(WorkingWindowPoint.schedule_id == aggregate.schedule_id))
    session.execute(delete(HistoricalAggregatePoint).where(HistoricalAggregatePoint.aggregate_id == identity))
    for model in (AggregateCommand, AggregateCleanupOperation, AggregateHistorySpan, AggregateTimeExclusion):
        session.execute(delete(model).where(model.aggregate_id == identity))
    schedule_id = aggregate.schedule_id
    session.delete(aggregate)
    session.flush()
    session.execute(delete(AggregateSchedule).where(AggregateSchedule.id == schedule_id))
