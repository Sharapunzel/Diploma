"""Known deliveries for the isolated Windows observer, outside the measured stream."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from app.adapters.event_archive_files import ArchiveFileStore
from app.models import (
    EventArchiveEvent,
    EventArchivePart,
    EventArchiveTombstone,
    KafkaConnection,
    ParsedLog,
    ProcessedKafkaRecord,
    ProcessingError,
    Source,
)
from app.repositories.protocols.processing import AgentDeliveryIdentity
from app.repositories.sqlalchemy.event_archive import SqlAlchemyEventArchiveRepository
from app.repositories.sqlalchemy.processing import SqlAlchemyProcessingRepository
from app.services.implementations.event_archive import EventArchiveServiceImpl
from managed_ingest_performance import _CONTROL_COMPLETE
from sqlalchemy import select, text, update
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session
from windows_ingest_metrics import require_test_profile


class _ArchiveRepository(SqlAlchemyEventArchiveRepository):
    """Keep normal advisory locks on an engine while writes share an outer rollback."""

    def __init__(self, session, lock_session):
        super().__init__(session)
        self.locks = SqlAlchemyEventArchiveRepository(lock_session)

    def try_lock(self, source_identity):
        return self.locks.try_lock(source_identity)

    def unlock(self, source_identity):
        self.locks.unlock(source_identity)


def _fixture(session: Session, archive, events, count) -> dict:
    agent, connection, source, other = (uuid4() for _ in range(4))
    session.add(KafkaConnection(id=connection, name=str(connection),
                                bootstrap_servers=["kafka:9092"], cluster_identity=str(connection)))
    session.flush()
    for identity in (source, other):
        session.add(Source(id=identity, connection_id=connection, name=str(identity),
                           topic_name=str(identity), is_enabled=False))
    session.flush()
    now = datetime.now(UTC)
    repository = SqlAlchemyProcessingRepository(session)

    def write(src, offset, position, raw, status="complete", *, retry=None):
        delivery = AgentDeliveryIdentity(agent, src, retry or uuid4(), "control.log", position)
        common = {"connection_id": connection, "source_id": src, "kafka_topic": str(src),
                  "kafka_partition": 0, "kafka_offset": offset, "backend_received_at": now,
                  "backend_processed_at": now}
        record = ProcessedKafkaRecord(id=uuid4(), connection_identity=connection,
                                      kafka_topic_identity=str(src), result_status=status, **common)
        info = dict(**common, id=uuid4(), normalizer_version=1, normalizer_name="control",
                    connection_name="control", source_name=str(src), fluent_bit_collected_at=now)
        if status == "failed":
            error = ProcessingError(**info, stage="normalization", raw_payload=raw.encode(),
                                    diagnostics=[])
            if not repository.store_error(record, error, delivery):
                raise RuntimeError("Missing failed control")
            return None
        event = ParsedLog(**info, deduplication_key=str(info["id"]), raw=raw,
                          ecs_data={"@timestamp": now.isoformat()},
                          normalization_status=status, normalization_diagnostics=[])
        stored = repository.store_event(record, event, delivery)
        if stored != (retry is None):
            raise RuntimeError("Unexpected control delivery outcome")
        return event.id, delivery.delivery_id, position

    # Expected membership comes from the stipulated input, never another
    # aggregation over parsed_logs or the archive catalog.
    first = write(source, 0, 0, "same")
    second = write(source, 1, 5, "same")
    removed = write(source, 2, 10, "remove")
    write(source, 3, 17, "partial", "partial")
    write(source, 4, 25, "failed", "failed")
    write(source, 5, 0, "same", retry=first[1])
    write(other, 0, 0, "same")
    session.commit()
    duplicate = session.scalar(select(ProcessedKafkaRecord.duplicate_of_id).where(
        ProcessedKafkaRecord.source_id == source, ProcessedKafkaRecord.kafka_offset == 5))
    original = session.get(ParsedLog, first[0]).processed_record_id
    if duplicate != original:
        raise RuntimeError("Retry does not refer to the first outcome")
    stages = {}

    def check(stage, expected):
        params = {"source_id": source, "cursor": 10}
        rows = list(session.execute(text(events + "SELECT * FROM visible"), params).tuples())
        totals = session.execute(count, params).one()
        if (len(rows) != len(expected) or set(rows) != expected
                or not totals.complete == totals.identities == totals.deliveries
                == totals.offsets == len(expected)
                or session.scalar(_CONTROL_COMPLETE, params) != len(expected)
                or totals.history != sum(position < 10 for _, _, position in expected)):
            raise RuntimeError(f"Incorrect passive membership at {stage}")
        stages[stage] = totals.complete

    expected = {first, second, removed}
    check("hot", expected)
    if archive.archive_next_page(source) != 4 or archive.archive_next_page(other) != 1:
        raise RuntimeError("Archive controls must include partial and foreign events")
    check("overlap", expected)
    if archive.release_hot(source) != 4 or archive.release_hot(other) != 1:
        raise RuntimeError("Missing verified release of hot copies")
    check("released", expected)
    # Explicit exclusion fixtures retain catalog locators, making the filters
    # observable even without a physical rewrite by the deletion worker.
    session.add(EventArchiveTombstone(event_id=removed[0], source_identity=source))
    session.flush()
    check("deleted", {first, second})
    new = write(source, 6, 32, "new")
    check("mixed", {first, second, new})
    part = session.get(EventArchiveEvent, first[0]).part_id
    session.execute(update(EventArchivePart).where(EventArchivePart.id == part)
                    .values(retired_at=now))
    check("retired", {new})
    return {"passed": True, "counts": stages, "physical_retry": 1,
            "partial": 1, "failed": 1, "other_source": 1}


def check_archive(metrics, run: Path, events: str, count) -> dict:
    """No fixture is committed to the profile or visible to its archive worker."""
    require_test_profile(metrics.database, metrics.env, metrics.compose)
    engine = metrics.database.engine
    root = Path(__file__).resolve().parents[1] / ".test_runs" / "runs"
    if (make_url(metrics.env["TEST_DATABASE_URL"]) != engine.url
            or run.resolve(strict=True).parent != root
            or Path(metrics.env["TEMP"]).resolve(strict=True) != run.resolve(strict=True)):
        raise RuntimeError("Archive controls require the disposable profile")
    with TemporaryDirectory(dir=run, prefix="observer-") as directory, engine.connect() as conn:
        outer = conn.begin()
        try:
            if conn.scalar(text("SELECT current_database()")) != "diploma_test":
                raise RuntimeError("Unexpected control database")
            with (Session(conn, join_transaction_mode="create_savepoint") as session,
                  metrics.database.session_factory() as locks):
                archive = EventArchiveServiceImpl(_ArchiveRepository(session, locks),
                                                  ArchiveFileStore(Path(directory)),
                                                  allow_release=True)
                return _fixture(session, archive, events, count)
        finally:
            outer.rollback()
