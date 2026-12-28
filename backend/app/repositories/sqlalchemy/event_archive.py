"""SQLAlchemy catalog operations for immutable ECS archive parts."""

from contextlib import contextmanager
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import (
    and_,
    column,
    delete,
    exists,
    func,
    literal,
    or_,
    select,
    text,
    union_all,
    values,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Session

from ...event_archive_types import PreparedPart
from ...models import (
    Aggregate,
    AggregateWindowAttempt,
    EventArchiveDeletion,
    EventArchiveDeletionMember,
    EventArchiveEpoch,
    EventArchiveEvent,
    EventArchiveFailure,
    EventArchiveFrame,
    EventArchivePart,
    EventArchiveTombstone,
    ParsedLog,
    Source,
)
from .events import _filter_clause, _timestamp_expression
from .telemetry import increment_storage_tally

# Probe a full copy page even when releasing a shorter group from one day.
_RELEASE_PROBE_ROWS = 256


class SqlAlchemyEventArchiveRepository:
    def __init__(self, session: Session):
        self.session = session
        self._lock_connection = None

    def candidate_sources(self, limit: int, after: UUID | None = None) -> list[UUID]:
        missing = ~exists(select(EventArchiveEvent.event_id).where(
            EventArchiveEvent.event_id == ParsedLog.id))
        not_failed = ~exists(select(EventArchiveFailure.event_id).where(
            EventArchiveFailure.event_id == ParsedLog.id))
        not_deleted = ~exists(select(EventArchiveTombstone.event_id).where(
            EventArchiveTombstone.event_id == ParsedLog.id))
        statement = select(ParsedLog.source_identity).where(
            ParsedLog.source_identity.is_not(None), missing, not_failed, not_deleted
        ).distinct().order_by(ParsedLog.source_identity).limit(limit)
        rows = list(self.session.scalars(statement.where(
            ParsedLog.source_identity > after) if after else statement))
        return rows if rows or after is None else list(self.session.scalars(statement))

    def cleanup_sources(self, limit: int, after: UUID | None = None) -> list[UUID]:
        statement = select(EventArchivePart.source_identity).distinct().order_by(
            EventArchivePart.source_identity).limit(limit)
        rows = list(self.session.scalars(statement.where(
            EventArchivePart.source_identity > after) if after else statement))
        return rows if rows or after is None else list(self.session.scalars(statement))

    def release_sources(self, limit: int, after: UUID | None = None) -> list[UUID]:
        statement = select(ParsedLog.source_identity).join(
            EventArchiveEvent, EventArchiveEvent.event_id == ParsedLog.id
        ).where(ParsedLog.source_identity.is_not(None)).distinct().order_by(
            ParsedLog.source_identity).limit(limit)
        rows = list(self.session.scalars(statement.where(
            ParsedLog.source_identity > after) if after else statement))
        return rows if rows or after is None else list(self.session.scalars(statement))

    def unattributable_count(self) -> int:
        return self.session.scalar(select(func.count()).select_from(ParsedLog).where(
            ParsedLog.source_identity.is_(None))) or 0

    def try_lock(self, source_identity: UUID) -> bool:
        connection = self.session.get_bind().connect()
        if not connection.scalar(select(func.pg_try_advisory_lock_shared(48002, 0))):
            connection.rollback()
            connection.close()
            return False
        locked = bool(connection.scalar(select(func.pg_try_advisory_lock(
            48001, func.hashtext(str(source_identity))))))
        connection.commit()
        if locked:
            self._lock_connection = connection
        else:
            connection.scalar(select(func.pg_advisory_unlock_shared(48002, 0)))
            connection.commit()
            connection.close()
        return locked

    def unlock(self, source_identity: UUID) -> None:
        connection = self._lock_connection
        self._lock_connection = None
        if connection is not None:
            try:
                connection.scalar(select(func.pg_advisory_unlock(
                    48001, func.hashtext(str(source_identity)))))
                connection.scalar(select(func.pg_advisory_unlock_shared(48002, 0)))
                connection.commit()
            finally:
                connection.close()

    def try_bulk_lock(self) -> bool:
        connection = self.session.get_bind().connect()
        locked = bool(connection.scalar(select(func.pg_try_advisory_lock(48002, 0))))
        connection.commit()
        if locked:
            self._lock_connection = connection
        else:
            connection.close()
        return locked

    def unlock_bulk(self) -> None:
        connection = self._lock_connection
        self._lock_connection = None
        if connection is not None:
            try:
                connection.scalar(select(func.pg_advisory_unlock(48002, 0)))
                connection.commit()
            finally:
                connection.close()

    def bulk_delete_conflicts(self, source_identity: UUID | None,
                              start: datetime | None, end: datetime | None) -> bool:
        statement = select(EventArchiveEvent.event_id).where(
            EventArchiveEvent.source_identity == source_identity
        ) if source_identity else select(EventArchiveEvent.event_id)
        if start is not None:
            statement = statement.where(EventArchiveEvent.event_time >= start)
        if end is not None:
            statement = statement.where(EventArchiveEvent.event_time < end)
        return self.session.scalar(statement.limit(1)) is not None

    @contextmanager
    def read_lock(self, source_identity: UUID):
        connection = self.session.get_bind().connect()
        try:
            if not connection.scalar(select(func.pg_try_advisory_lock_shared(
                    48001, func.hashtext(str(source_identity))))):
                raise RuntimeError("archive_busy")
            connection.commit()
            try:
                yield
            finally:
                connection.scalar(select(func.pg_advisory_unlock_shared(
                    48001, func.hashtext(str(source_identity)))))
                connection.commit()
        finally:
            connection.close()

    def uncopied_page(self, source_identity: UUID, limit: int) -> list[tuple[ParsedLog, datetime | None]]:
        statement = select(ParsedLog, _timestamp_expression()).where(
            ParsedLog.source_identity == source_identity,
            ~exists(select(EventArchiveEvent.event_id).where(EventArchiveEvent.event_id == ParsedLog.id)),
            ~exists(select(EventArchiveFailure.event_id).where(EventArchiveFailure.event_id == ParsedLog.id)),
            ~exists(select(EventArchiveTombstone.event_id).where(EventArchiveTombstone.event_id == ParsedLog.id)),
        ).order_by(ParsedLog.created_at, ParsedLog.id).limit(limit)
        return list(self.session.execute(statement))

    def known_paths(self, source_identity: UUID) -> set[str]:
        return set(self.session.scalars(select(EventArchivePart.relative_path).where(
            EventArchivePart.source_identity == source_identity)))

    def publish(self, part: PreparedPart) -> bool:
        ids = [row[0] for row in part.locators]
        # Locks are short and protect against the existing single-event delete during commit.
        current_rows = {row.id: row for row in self.session.scalars(select(ParsedLog).where(
            ParsedLog.id.in_(ids), ParsedLog.source_identity == part.source_identity
        ).with_for_update(read=True))}
        if set(current_rows) != set(ids) or self.session.scalar(select(func.count()).select_from(
            EventArchiveEvent).where(EventArchiveEvent.event_id.in_(ids))):
            self.session.rollback()
            return False
        if self.session.scalar(select(func.count()).select_from(EventArchiveTombstone).where(
            EventArchiveTombstone.event_id.in_(ids))):
            self.session.rollback()
            return False
        now = self.session.scalar(select(func.clock_timestamp()))
        self.session.add(EventArchivePart(
            id=part.id, source_identity=part.source_identity, event_day=part.event_day,
            relative_path=part.relative_path, format_version=1,
            event_count=part.event_count, min_event_time=part.min_event_time,
            max_event_time=part.max_event_time, uncompressed_bytes=part.uncompressed_bytes,
            file_bytes=part.file_bytes, index_bytes=44 + 20 * part.event_count,
            file_sha256=part.file_sha256, sealed_at=now,
        ))
        self.session.flush()
        self.session.add_all(EventArchiveFrame(
            part_id=part.id, ordinal=frame.ordinal, file_offset=frame.file_offset,
            compressed_bytes=frame.compressed_bytes, uncompressed_bytes=frame.uncompressed_bytes,
            event_count=frame.event_count, min_event_time=frame.min_event_time,
            max_event_time=frame.max_event_time, raw_sha256=frame.raw_sha256,
        ) for frame in part.frames)
        self.session.flush()
        self.session.add_all(EventArchiveEvent(
            event_id=event_id, source_identity=part.source_identity, part_id=part.id,
            frame_ordinal=ordinal, event_time=event_time, created_at=created_at,
            serialized_bytes=size,
            source_id=current_rows[event_id].source_id,
            connection_id=current_rows[event_id].connection_id,
            normalizer_id=current_rows[event_id].normalizer_id,
            processed_record_id=current_rows[event_id].processed_record_id,
            kafka_topic=current_rows[event_id].kafka_topic,
            kafka_partition=current_rows[event_id].kafka_partition,
            kafka_offset=current_rows[event_id].kafka_offset,
            backend_processed_at=current_rows[event_id].backend_processed_at,
            fluent_bit_collected_at=current_rows[event_id].fluent_bit_collected_at,
            event_time_reason=current_rows[event_id].event_time_reason,
        ) for event_id, ordinal, event_time, created_at, size in part.locators)
        self._increment_storage(part.source_identity, copied_events=part.event_count,
                                logical_bytes=part.uncompressed_bytes,
                                archive_file_bytes=part.file_bytes,
                                active_file_bytes=part.file_bytes,
                                last_copied_at=now)
        self.session.commit()
        return True

    def _increment_storage(self, source_identity: UUID, **changes) -> None:
        increment_storage_tally(self.session, source_identity, **changes)

    def bump_generation(self, source_identity: UUID) -> None:
        row = self.session.get(EventArchiveEpoch, source_identity, with_for_update=True)
        if row is None:
            row = EventArchiveEpoch(source_identity=source_identity, generation=1)
            self.session.add(row)
        else:
            row.generation += 1

    def report_failure(self, event_id: UUID, reason: str) -> None:
        self.session.merge(EventArchiveFailure(event_id=event_id, reason=reason))
        source_id = self.session.scalar(select(ParsedLog.source_identity).where(
            ParsedLog.id == event_id))
        if source_id is not None:
            self._increment_storage(source_id, last_error_reason=reason,
                                    last_error_at=self.session.scalar(select(func.clock_timestamp())))
        self.session.commit()

    def generation(self, source_identity: UUID) -> int:
        return self.session.scalar(select(EventArchiveEpoch.generation).where(
            EventArchiveEpoch.source_identity == source_identity)) or 0

    def frames(self, source_identity: UUID, start: datetime | None,
               end: datetime | None, *, include_invalid: bool = False
               ) -> list[tuple[EventArchivePart, EventArchiveFrame]]:
        statement = select(EventArchivePart, EventArchiveFrame).join(
            EventArchiveFrame, EventArchiveFrame.part_id == EventArchivePart.id
        ).where(
            EventArchivePart.source_identity == source_identity,
            EventArchivePart.retired_at.is_(None),
        )
        if not include_invalid:
            statement = statement.where(EventArchiveFrame.min_event_time.is_not(None))
        if start is not None:
            statement = statement.where(EventArchiveFrame.max_event_time >= start)
        if end is not None:
            statement = statement.where(EventArchiveFrame.min_event_time < end)
        return list(self.session.execute(statement.order_by(
            EventArchiveFrame.min_event_time.nullsfirst(), EventArchivePart.id, EventArchiveFrame.ordinal
        ).limit(4097)))

    def frame_page(self, source_identity: UUID, start: datetime | None,
                   end: datetime | None, after: tuple[UUID, int] | None,
                   limit: int, *, include_invalid: bool = False) -> list:
        statement = select(EventArchivePart, EventArchiveFrame).join(
            EventArchiveFrame, EventArchiveFrame.part_id == EventArchivePart.id
        ).where(EventArchivePart.source_identity == source_identity,
                EventArchivePart.retired_at.is_(None))
        if not include_invalid:
            statement = statement.where(EventArchiveFrame.min_event_time.is_not(None))
        if start is not None:
            statement = statement.where(EventArchiveFrame.max_event_time >= start)
        if end is not None:
            statement = statement.where(EventArchiveFrame.min_event_time < end)
        if start is not None or end is not None:
            # Frame extrema can straddle a gap. Qualify each candidate against
            # active locators in this same snapshot before opening its file.
            records = select(EventArchiveEvent.event_id).where(
                EventArchiveEvent.source_identity == source_identity,
                EventArchiveEvent.part_id == EventArchiveFrame.part_id,
                EventArchiveEvent.frame_ordinal == EventArchiveFrame.ordinal,
                ~exists(select(ParsedLog.id).where(ParsedLog.id == EventArchiveEvent.event_id)))
            if start is not None:
                records = records.where(EventArchiveEvent.event_time >= start)
            if end is not None:
                records = records.where(EventArchiveEvent.event_time < end)
            statement = statement.where(exists(records))
        if after is not None:
            statement = statement.where(or_(
                EventArchivePart.id > after[0],
                and_(EventArchivePart.id == after[0], EventArchiveFrame.ordinal > after[1])))
        return list(self.session.execute(statement.order_by(
            EventArchivePart.id, EventArchiveFrame.ordinal).limit(limit)))

    def locator(self, source_identity: UUID, event_id: UUID):
        return self.session.execute(select(
            EventArchiveEvent, EventArchivePart, EventArchiveFrame
        ).join(EventArchivePart, EventArchivePart.id == EventArchiveEvent.part_id)
            .join(EventArchiveFrame, and_(
                EventArchiveFrame.part_id == EventArchiveEvent.part_id,
                EventArchiveFrame.ordinal == EventArchiveEvent.frame_ordinal,
            )).where(EventArchiveEvent.event_id == event_id,
                     EventArchiveEvent.source_identity == source_identity,
                     EventArchivePart.retired_at.is_(None))).one_or_none()

    def search_candidates(self, source_identity: UUID, start: datetime | None,
                          end: datetime | None, after: tuple[datetime, UUID] | None,
                          sort: str, snapshot_boundary: datetime, limit: int):
        statement = select(EventArchiveEvent, EventArchivePart, EventArchiveFrame).join(
            EventArchivePart, EventArchivePart.id == EventArchiveEvent.part_id
        ).join(EventArchiveFrame, and_(
            EventArchiveFrame.part_id == EventArchiveEvent.part_id,
            EventArchiveFrame.ordinal == EventArchiveEvent.frame_ordinal,
        )).where(
            EventArchiveEvent.source_identity == source_identity,
            EventArchiveEvent.event_time.is_not(None),
            EventArchiveEvent.created_at <= snapshot_boundary,
            EventArchivePart.retired_at.is_(None),
            ~exists(select(ParsedLog.id).where(ParsedLog.id == EventArchiveEvent.event_id)),
        )
        if start is not None:
            statement = statement.where(EventArchiveEvent.event_time >= start)
        if end is not None:
            statement = statement.where(EventArchiveEvent.event_time < end)
        if after is not None:
            comparator = (EventArchiveEvent.event_time < after[0] if sort == "desc" else
                          EventArchiveEvent.event_time > after[0])
            tie = (EventArchiveEvent.event_id < after[1] if sort == "desc" else
                   EventArchiveEvent.event_id > after[1])
            statement = statement.where(or_(comparator, and_(
                EventArchiveEvent.event_time == after[0], tie)))
        order = (EventArchiveEvent.event_time.desc(), EventArchiveEvent.event_id.desc()) if sort == "desc" else (
            EventArchiveEvent.event_time.asc(), EventArchiveEvent.event_id.asc())
        return list(self.session.execute(statement.order_by(*order).limit(limit)))

    def processing_candidates(self, source_identity: UUID, request, after,
                              snapshot_boundary: datetime, limit: int) -> list:
        row = EventArchiveEvent
        statement = select(row, EventArchivePart, EventArchiveFrame).join(
            EventArchivePart, EventArchivePart.id == row.part_id
        ).join(EventArchiveFrame, and_(
            EventArchiveFrame.part_id == row.part_id,
            EventArchiveFrame.ordinal == row.frame_ordinal,
        )).where(row.source_identity == source_identity,
                row.created_at <= snapshot_boundary,
                row.backend_processed_at.is_not(None),
                EventArchivePart.retired_at.is_(None),
                ~exists(select(ParsedLog.id).where(ParsedLog.id == row.event_id)))
        for field_column, selected_values in ((row.connection_id, request.connection_ids),
                               (row.normalizer_id, request.normalizer_ids),
                               (row.kafka_topic, request.kafka_topics),
                               (row.kafka_partition, request.kafka_partitions)):
            if selected_values is not None:
                statement = statement.where(field_column.in_(selected_values))
        for time_column, lower, upper in (
            (row.backend_processed_at, request.processed_from, request.processed_to),
            (row.fluent_bit_collected_at, request.collected_from, request.collected_to),
        ):
            if lower is not None:
                statement = statement.where(time_column >= lower)
            if upper is not None:
                statement = statement.where(time_column < upper)
        if after is not None:
            statement = statement.where(or_(row.backend_processed_at < after[0],
                and_(row.backend_processed_at == after[0], row.event_id < after[1])))
        return list(self.session.execute(statement.order_by(
            row.backend_processed_at.desc(), row.event_id.desc()).limit(limit)))

    def has_active_locator(self, event_id: UUID) -> bool:
        return self.session.scalar(select(exists(select(EventArchiveEvent.event_id)
            .join(EventArchivePart, EventArchivePart.id == EventArchiveEvent.part_id)
            .where(EventArchiveEvent.event_id == event_id,
                   EventArchivePart.retired_at.is_(None)))))

    def active_ids(self, part_id: UUID, ordinal: int) -> set[UUID]:
        return set(self.session.scalars(select(EventArchiveEvent.event_id).where(
            EventArchiveEvent.part_id == part_id,
            EventArchiveEvent.frame_ordinal == ordinal,
        )))

    def is_tombstoned(self, source_identity: UUID, event_id: UUID) -> bool:
        return self.session.scalar(select(EventArchiveTombstone.event_id).where(
            EventArchiveTombstone.event_id == event_id,
            EventArchiveTombstone.source_identity == source_identity,
        )) is not None

    def tombstone_single(self, source_identity: UUID, event_id: UUID) -> bool:
        if self.is_tombstoned(source_identity, event_id):
            return False
        hot = self.session.scalar(select(ParsedLog).where(
            ParsedLog.id == event_id, ParsedLog.source_identity == source_identity
        ).with_for_update())
        archive = self.session.scalar(select(EventArchiveEvent).where(
            EventArchiveEvent.event_id == event_id,
            EventArchiveEvent.source_identity == source_identity
        ).with_for_update())
        if hot is None and archive is None:
            return False
        if archive is not None:
            raise ValueError("archive_delete_requires_file_rewrite")
        event_time = (hot.event_time_utc.replace(tzinfo=UTC)
                      if hot.event_time_utc else None)
        self.session.add(EventArchiveTombstone(event_id=event_id,
                                                source_identity=source_identity,
                                                event_time=event_time))
        self.session.delete(hot)
        self._increment_storage(source_identity, deleted_events=1, deleted_hot=1)
        self.bump_generation(source_identity)
        return True

    def source_has_archive(self, source_identity: UUID) -> bool:
        return self.session.scalar(select(EventArchivePart.id).where(
            EventArchivePart.source_identity == source_identity,
            EventArchivePart.retired_at.is_(None),
        ).limit(1)) is not None

    def archive_sources(self) -> list[UUID]:
        return list(self.session.scalars(select(EventArchivePart.source_identity).where(
            EventArchivePart.retired_at.is_(None)).distinct()))

    def incomplete_coordinates(self, source_identity: UUID) -> bool:
        return self.session.scalar(select(EventArchiveEvent.event_id).where(
            EventArchiveEvent.source_identity == source_identity,
            EventArchiveEvent.backend_processed_at.is_(None),
            ~exists(select(ParsedLog.id).where(ParsedLog.id == EventArchiveEvent.event_id)),
        ).limit(1)) is not None

    def missing_coordinate_source(self, after: UUID | None = None) -> UUID | None:
        statement = select(EventArchiveEvent.source_identity).join(
            EventArchivePart, EventArchivePart.id == EventArchiveEvent.part_id
        ).where(EventArchiveEvent.backend_processed_at.is_(None),
                EventArchivePart.retired_at.is_(None),
                ~exists(select(ParsedLog.id).where(
                    ParsedLog.id == EventArchiveEvent.event_id))).distinct().order_by(
                        EventArchiveEvent.source_identity).limit(1)
        selected = self.session.scalar(statement.where(
            EventArchiveEvent.source_identity > after)) if after else self.session.scalar(statement)
        return selected if selected is not None or after is None else self.session.scalar(statement)

    def missing_coordinate_page(self, source_identity: UUID, limit: int) -> list:
        return list(self.session.execute(select(
            EventArchiveEvent, EventArchivePart, EventArchiveFrame
        ).join(EventArchivePart, EventArchivePart.id == EventArchiveEvent.part_id)
            .join(EventArchiveFrame, and_(
                EventArchiveFrame.part_id == EventArchiveEvent.part_id,
                EventArchiveFrame.ordinal == EventArchiveEvent.frame_ordinal,
            )).where(EventArchiveEvent.source_identity == source_identity,
                     EventArchiveEvent.backend_processed_at.is_(None),
                     EventArchivePart.retired_at.is_(None),
                     ~exists(select(ParsedLog.id).where(
                         ParsedLog.id == EventArchiveEvent.event_id)))
            .order_by(EventArchiveEvent.event_id).limit(limit)))

    def update_coordinates(self, rows: list[tuple]) -> None:
        fields = ("source_id", "connection_id", "normalizer_id", "processed_record_id",
                  "kafka_topic", "kafka_partition", "kafka_offset", "backend_processed_at",
                  "fluent_bit_collected_at", "event_time_reason")
        for locator, record in rows:
            for name in fields:
                value = record[name]
                if name in {"source_id", "connection_id", "normalizer_id", "processed_record_id"}:
                    value = UUID(value) if value else None
                if name in {"backend_processed_at", "fluent_bit_collected_at"}:
                    value = datetime.fromisoformat(value)
                setattr(locator, name, value)
            failure = self.session.get(EventArchiveFailure, locator.event_id)
            if failure is not None and failure.reason.startswith("coordinate_index:"):
                self.session.delete(failure)
        self.session.commit()

    def record_coordinate_failure(self, event_id: UUID, reason: str) -> None:
        failure = self.session.get(EventArchiveFailure, event_id)
        if failure is None:
            self.session.add(EventArchiveFailure(event_id=event_id, reason=reason))
        elif failure.reason.startswith("coordinate_index:"):
            failure.reason = reason
            failure.reported_at = self.session.scalar(select(func.clock_timestamp()))
        self.session.commit()

    def source_for_event(self, event_id: UUID) -> UUID | None:
        source = self.session.scalar(select(EventArchiveEvent.source_identity).where(
            EventArchiveEvent.event_id == event_id))
        if source is not None:
            return source
        return self.session.scalar(select(EventArchiveTombstone.source_identity).where(
            EventArchiveTombstone.event_id == event_id))

    def has_deleted_history(self, source_identity: UUID, start: datetime | None,
                            end: datetime | None) -> bool:
        statement = select(EventArchiveTombstone.event_id).where(
            EventArchiveTombstone.source_identity == source_identity,
        )
        if start is not None:
            statement = statement.where(EventArchiveTombstone.event_time >= start)
        if end is not None:
            statement = statement.where(EventArchiveTombstone.event_time < end)
        return self.session.scalar(statement.limit(1)) is not None

    def matching_ids(self, records: list[dict], filters: list) -> set[UUID]:
        if not filters:
            return {UUID(record["id"]) for record in records}
        candidates = values(
            column("event_id", PG_UUID(as_uuid=True)), column("ecs_data", JSONB()),
            name="archive_candidates",
        ).data([(UUID(record["id"]), record["ecs_data"]) for record in records]).alias()
        statement = select(candidates.c.event_id)
        for field, operator, value in filters:
            statement = statement.where(_filter_clause(field, operator, value,
                                                       candidates.c.ecs_data))
        return set(self.session.scalars(statement))

    def matching_legacy_ids(self, records: list[dict], filters: list) -> set[UUID]:
        if not filters:
            return {UUID(record["id"]) for record in records}
        from .parsed_logs import _filter_expression

        payload = [{"event_id": record["id"], "ecs_data": record["ecs_data"]}
                   for record in records]
        candidates = func.jsonb_to_recordset(literal(payload, type_=JSONB)).table_valued(
            column("event_id", PG_UUID(as_uuid=True)), column("ecs_data", JSONB())
        ).render_derived(name="archive_legacy_candidates", with_types=True)
        statement = select(candidates.c.event_id)
        for field in filters:
            statement = statement.where(_filter_expression(field, candidates.c.ecs_data))
        return set(self.session.scalars(statement))

    def own_source(self, source_identity: UUID) -> bool:
        if self.session.scalar(select(Source.id).where(
            Source.id == source_identity, Source.source_type == "kafka"
        )) is not None:
            return True
        return (self.session.scalar(select(ParsedLog.id).where(
            ParsedLog.source_identity == source_identity).limit(1)) is not None
            or self.session.scalar(select(EventArchivePart.id).where(
                EventArchivePart.source_identity == source_identity).limit(1)) is not None)

    def blocking_aggregate(self, source_identity: UUID, start: datetime,
                           end: datetime) -> UUID | None:
        return self.session.scalar(select(AggregateWindowAttempt.aggregate_id).join(
            Aggregate, Aggregate.id == AggregateWindowAttempt.aggregate_id
        ).where(Aggregate.source_identity == source_identity, Aggregate.state == "active",
                AggregateWindowAttempt.state.in_(("running", "retryable", "finalizing")),
                AggregateWindowAttempt.start_utc < end,
                AggregateWindowAttempt.end_utc > start).limit(1))

    def blocking_aggregate_at(self, source_identity: UUID,
                              event_time: datetime) -> UUID | None:
        return self.session.scalar(select(AggregateWindowAttempt.aggregate_id).join(
            Aggregate, Aggregate.id == AggregateWindowAttempt.aggregate_id
        ).where(Aggregate.source_identity == source_identity, Aggregate.state == "active",
                AggregateWindowAttempt.state.in_(("running", "retryable", "finalizing")),
                AggregateWindowAttempt.start_utc <= event_time,
                AggregateWindowAttempt.end_utc > event_time).limit(1))

    def blocking_aggregate_for_events(self, source_identity: UUID,
                                      event_ids: list[UUID]) -> UUID | None:
        if not event_ids:
            return None
        for offset in range(0, len(event_ids), 1000):
            chunk = event_ids[offset:offset + 1000]
            event_times = union_all(
                select(_timestamp_expression().label("stamp")).where(
                    ParsedLog.id.in_(chunk), ParsedLog.source_identity == source_identity),
                select(EventArchiveEvent.event_time.label("stamp")).where(
                    EventArchiveEvent.event_id.in_(chunk),
                    EventArchiveEvent.source_identity == source_identity),
            ).subquery()
            blocker = self.session.scalar(select(AggregateWindowAttempt.aggregate_id).join(
                Aggregate, Aggregate.id == AggregateWindowAttempt.aggregate_id
            ).where(Aggregate.source_identity == source_identity, Aggregate.state == "active",
                AggregateWindowAttempt.state.in_(("running", "retryable", "finalizing")),
                exists(select(event_times.c.stamp).where(or_(
                    event_times.c.stamp.is_(None),
                    and_(event_times.c.stamp >= AggregateWindowAttempt.start_utc,
                         event_times.c.stamp < AggregateWindowAttempt.end_utc))))).limit(1))
            if blocker is not None:
                return blocker
        return None

    def selection(self, source_identity: UUID, start: datetime, end: datetime,
                  limit: int = 100001) -> list[tuple[UUID, datetime, int, int, UUID | None]]:
        event_time = _timestamp_expression()
        hot = select(
            ParsedLog.id, event_time,
            (func.octet_length(ParsedLog.raw) + func.pg_column_size(ParsedLog.ecs_data)),
            literal(0), literal(None, type_=PG_UUID(as_uuid=True)),
        ).where(ParsedLog.source_identity == source_identity,
                event_time >= start,
                event_time < end,
                ~exists(select(EventArchiveTombstone.event_id).where(
                    EventArchiveTombstone.event_id == ParsedLog.id)),
        )
        archive = select(
            EventArchiveEvent.event_id, EventArchiveEvent.event_time,
            literal(0), EventArchiveEvent.serialized_bytes, EventArchiveEvent.part_id,
        ).where(EventArchiveEvent.source_identity == source_identity,
                EventArchiveEvent.event_time >= start,
                EventArchiveEvent.event_time < end,
                ~exists(select(EventArchiveTombstone.event_id).where(
                    EventArchiveTombstone.event_id == EventArchiveEvent.event_id)),
        )
        # One SQL statement gives hot and archive membership one MVCC snapshot.
        rows = self.session.execute(union_all(hot, archive).limit(limit * 2)).all()
        result: dict[UUID, tuple[UUID, datetime, int, int, UUID | None]] = {}
        for identity, stamp, hot_bytes, archive_bytes, part_id in rows:
            previous = result.get(identity)
            if previous is not None:
                result[identity] = (identity, stamp, previous[2] + int(hot_bytes),
                                    previous[3] + int(archive_bytes), part_id or previous[4])
            else:
                result[identity] = (identity, stamp, int(hot_bytes), int(archive_bytes), part_id)
        return sorted(result.values(), key=lambda item: item[0])

    def single_selection(self, source_identity: UUID, event_id: UUID):
        hot = self.session.execute(select(
            _timestamp_expression(),
            func.octet_length(ParsedLog.raw) + func.pg_column_size(ParsedLog.ecs_data),
        ).where(ParsedLog.id == event_id,
                ParsedLog.source_identity == source_identity)).one_or_none()
        archive = self.session.execute(select(EventArchiveEvent.event_time,
            EventArchiveEvent.serialized_bytes, EventArchiveEvent.part_id).join(
            EventArchivePart, EventArchivePart.id == EventArchiveEvent.part_id
        ).where(EventArchiveEvent.event_id == event_id,
                EventArchiveEvent.source_identity == source_identity,
                EventArchivePart.retired_at.is_(None))).one_or_none()
        if hot is None and archive is None:
            return None
        return (event_id, archive[0] if archive is not None else hot[0],
                int(hot[1]) if hot else 0, int(archive[1]) if archive else 0,
                archive[2] if archive else None)

    def affected_parts(self, event_ids: list[UUID]) -> list[EventArchivePart]:
        if not event_ids:
            return []
        identities = set()
        for offset in range(0, len(event_ids), 1000):
            identities.update(self.session.scalars(select(EventArchiveEvent.part_id).where(
                EventArchiveEvent.event_id.in_(event_ids[offset:offset + 1000])).distinct()))
        if not identities:
            return []
        parts = []
        ordered = sorted(identities)
        for offset in range(0, len(ordered), 1000):
            parts.extend(self.session.scalars(select(EventArchivePart).where(
                EventArchivePart.id.in_(ordered[offset:offset + 1000]),
                EventArchivePart.retired_at.is_(None)
            )))
        return sorted(parts, key=lambda part: part.id)

    def frames_for_part(self, part_id: UUID) -> list[EventArchiveFrame]:
        return list(self.session.scalars(select(EventArchiveFrame).where(
            EventArchiveFrame.part_id == part_id).order_by(EventArchiveFrame.ordinal)))

    def part_ids(self, part_id: UUID) -> set[UUID]:
        return set(self.session.scalars(select(EventArchiveEvent.event_id).where(
            EventArchiveEvent.part_id == part_id)))

    def operation_by_key(self, actor_id: UUID, key: str) -> EventArchiveDeletion | None:
        return self.session.scalar(select(EventArchiveDeletion).where(
            EventArchiveDeletion.actor_id == actor_id,
            EventArchiveDeletion.idempotency_key == key))

    def operation_by_single_event(self, event_id: UUID) -> EventArchiveDeletion | None:
        return self.session.scalar(select(EventArchiveDeletion).join(
            EventArchiveDeletionMember,
            EventArchiveDeletionMember.operation_id == EventArchiveDeletion.id
        ).where(EventArchiveDeletionMember.event_id == event_id,
                EventArchiveDeletion.idempotency_key == f"single:{event_id}").order_by(
                EventArchiveDeletion.created_at).limit(1))

    def operation(self, operation_id: UUID) -> EventArchiveDeletion | None:
        return self.session.get(EventArchiveDeletion, operation_id)

    def pending_operations(self, limit: int = 16) -> list[tuple[UUID, UUID]]:
        return list(self.session.execute(select(EventArchiveDeletion.id,
            EventArchiveDeletion.source_identity).where(
                EventArchiveDeletion.status == "pending").order_by(
                EventArchiveDeletion.created_at, EventArchiveDeletion.id).limit(limit)))

    def operation_members(self, operation_id: UUID) -> list[EventArchiveDeletionMember]:
        return list(self.session.scalars(select(EventArchiveDeletionMember).where(
            EventArchiveDeletionMember.operation_id == operation_id).order_by(
                EventArchiveDeletionMember.event_id)))

    def begin_consistent_confirmation(self) -> None:
        # The manifest commit is serialized against concurrent inserts matching
        # the selection predicate, including late events for an old ECS day.
        self.session.rollback()
        self.session.execute(text("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"))

    def begin_deletion(self, operation_id: UUID, actor_id: UUID, key: str,
                       source_identity: UUID, start: datetime, end: datetime,
                       fingerprint: str, selected: list[tuple]) -> None:
        self.session.add(EventArchiveDeletion(
            id=operation_id, actor_id=actor_id, idempotency_key=key,
            source_identity=source_identity, event_from=start, event_to=end,
            selection_sha256=fingerprint, status="pending",
            selected_count=len(selected),
            selected_bytes=sum(item[2] + item[3] for item in selected),
            deleted_hot_count=0, freed_file_bytes=0,
        ))
        self.session.flush()
        self.session.add_all(EventArchiveDeletionMember(
            operation_id=operation_id, event_id=item[0], event_time=item[1]
        ) for item in selected)
        self.session.commit()

    def fail_deletion(self, operation_id: UUID, reason: str) -> None:
        operation = self.operation(operation_id)
        if operation and operation.status == "pending":
            operation.status = "failed"
            operation.failure_code = reason
            operation.finished_at = self.session.scalar(select(func.clock_timestamp()))
            self.session.commit()

    def reopen_failed_deletion(self, operation_id: UUID) -> None:
        operation = self.session.scalar(select(EventArchiveDeletion).where(
            EventArchiveDeletion.id == operation_id).with_for_update())
        if operation and operation.status == "failed":
            operation.status = "pending"
            operation.failure_code = None
            operation.finished_at = None
            self.session.commit()

    def complete_deletion(self, operation_id: UUID, replacements: list[tuple]) -> int:
        operation = self.session.scalar(select(EventArchiveDeletion).where(
            EventArchiveDeletion.id == operation_id).with_for_update())
        if operation is None or operation.status != "pending":
            raise ValueError("operation_not_pending")
        members = self.operation_members(operation_id)
        selected = {item.event_id for item in members}
        current_ids: set[UUID] = set()
        ordered = sorted(selected)
        for offset in range(0, len(ordered), 1000):
            chunk = ordered[offset:offset + 1000]
            current_ids.update(self.session.scalars(select(ParsedLog.id).where(
                ParsedLog.id.in_(chunk), ParsedLog.source_identity == operation.source_identity)))
            current_ids.update(self.session.scalars(select(EventArchiveEvent.event_id).where(
                EventArchiveEvent.event_id.in_(chunk),
                EventArchiveEvent.source_identity == operation.source_identity)))
        if not selected.issubset(current_ids):
            raise ValueError("selection_changed_during_execution")
        blocker = (self.blocking_aggregate_for_events(operation.source_identity, ordered)
                   if operation.idempotency_key.startswith("single:") else
                   self.blocking_aggregate(operation.source_identity, operation.event_from,
                                           operation.event_to))
        if blocker is not None:
            raise ValueError("aggregate_calculation_active")
        now = self.session.scalar(select(func.clock_timestamp()))
        copied_delta = logical_delta = active_bytes_delta = physical_bytes_delta = 0
        for old_part, replacement in replacements:
            old = self.session.scalar(select(EventArchivePart).where(
                EventArchivePart.id == old_part.id,
                EventArchivePart.retired_at.is_(None)).with_for_update())
            if old is None:
                raise ValueError("archive_part_changed")
            active = self.part_ids(old.id)
            survivors = active - selected
            replacement_ids = {item[0] for item in replacement.locators} if replacement else set()
            if survivors != replacement_ids:
                raise ValueError("archive_part_changed")
            if replacement:
                self.session.add(EventArchivePart(
                    id=replacement.id, source_identity=replacement.source_identity,
                    event_day=replacement.event_day, relative_path=replacement.relative_path,
                    format_version=1, event_count=replacement.event_count,
                    min_event_time=replacement.min_event_time,
                    max_event_time=replacement.max_event_time,
                    uncompressed_bytes=replacement.uncompressed_bytes,
                    file_bytes=replacement.file_bytes,
                    index_bytes=44 + 20 * replacement.event_count,
                    file_sha256=replacement.file_sha256, sealed_at=now,
                ))
                self.session.flush()
                self.session.add_all(EventArchiveFrame(
                    part_id=replacement.id, ordinal=frame.ordinal,
                    file_offset=frame.file_offset, compressed_bytes=frame.compressed_bytes,
                    uncompressed_bytes=frame.uncompressed_bytes,
                    event_count=frame.event_count, min_event_time=frame.min_event_time,
                    max_event_time=frame.max_event_time, raw_sha256=frame.raw_sha256,
                ) for frame in replacement.frames)
                self.session.flush()
                for event_id, ordinal, event_time, created_at, size in replacement.locators:
                    locator = self.session.get(EventArchiveEvent, event_id)
                    locator.part_id = replacement.id
                    locator.frame_ordinal = ordinal
                    locator.event_time = event_time
                    locator.created_at = created_at
                    locator.serialized_bytes = size
            old.retired_at = now
            old.retired_by_operation_id = operation_id
            copied_delta -= old.event_count
            logical_delta -= old.uncompressed_bytes
            active_bytes_delta -= old.file_bytes
            if replacement:
                copied_delta += replacement.event_count
                logical_delta += replacement.uncompressed_bytes
                active_bytes_delta += replacement.file_bytes
                physical_bytes_delta += replacement.file_bytes
        selected_query = select(EventArchiveDeletionMember.event_id).where(
            EventArchiveDeletionMember.operation_id == operation_id)
        self.session.execute(delete(EventArchiveEvent).where(
            EventArchiveEvent.event_id.in_(selected_query)))
        removed_hot = self.session.execute(delete(ParsedLog).where(
            ParsedLog.id.in_(selected_query), ParsedLog.source_identity == operation.source_identity
        )).rowcount
        self.session.add_all(EventArchiveTombstone(
            event_id=member.event_id, source_identity=operation.source_identity,
            event_time=member.event_time, operation_id=operation_id,
        ) for member in members)
        operation.status = "completed"
        operation.deleted_hot_count = removed_hot
        operation.finished_at = now
        self._increment_storage(operation.source_identity,
                                copied_events=copied_delta,
                                logical_bytes=logical_delta,
                                active_file_bytes=active_bytes_delta,
                                archive_file_bytes=physical_bytes_delta,
                                deleted_events=len(selected), deleted_hot=removed_hot)
        self.bump_generation(operation.source_identity)
        self.session.commit()
        return removed_hot

    def retired_parts(self, source_identity: UUID) -> list[EventArchivePart]:
        return list(self.session.scalars(select(EventArchivePart).where(
            EventArchivePart.source_identity == source_identity,
            EventArchivePart.retired_at.is_not(None),
            EventArchivePart.retired_by_operation_id.is_not(None),
        )))

    def record_freed_file(self, part_id: UUID) -> None:
        part = self.session.get(EventArchivePart, part_id)
        if part is None or part.retired_by_operation_id is None:
            return
        operation = self.session.get(EventArchiveDeletion, part.retired_by_operation_id)
        if operation:
            operation.freed_file_bytes += part.file_bytes
        self._increment_storage(part.source_identity, archive_file_bytes=-part.file_bytes)
        part.retired_by_operation_id = None
        self.session.commit()

    def release_candidates(self, source_identity: UUID, limit: int,
                           *, exclude_blocked: bool = True) -> list[UUID]:
        # With interleaved copy/release, only the first hot rows may have
        # locators. A parallel ordered join can scan the entire unmatched
        # suffix while waiting for the first row from each worker.
        prefix = select(ParsedLog.id, ParsedLog.created_at, ParsedLog.source_identity).where(
            ParsedLog.source_identity == source_identity
        ).order_by(ParsedLog.created_at, ParsedLog.id).limit(_RELEASE_PROBE_ROWS).subquery()
        page = self._eligible_hot_ids(source_identity, limit, exclude_blocked, prefix.c)
        if len(page) == limit:
            return page
        # Too few eligible rows in the prefix cannot prove exhaustion.
        # Recompute the whole result, never combine two statement snapshots.
        return self._eligible_hot_ids(source_identity, limit, exclude_blocked, ParsedLog)

    def _eligible_hot_ids(self, source_identity: UUID, limit: int,
                          exclude_blocked: bool, hot) -> list[UUID]:
        blocked = exists(select(AggregateWindowAttempt.aggregate_id).join(
            Aggregate, Aggregate.id == AggregateWindowAttempt.aggregate_id
        ).where(Aggregate.source_identity == source_identity, Aggregate.state == "active",
                AggregateWindowAttempt.state.in_(("running", "retryable", "finalizing")),
                EventArchiveEvent.event_time >= AggregateWindowAttempt.start_utc,
                EventArchiveEvent.event_time < AggregateWindowAttempt.end_utc))
        statement = select(hot.id).join(
            EventArchiveEvent, EventArchiveEvent.event_id == hot.id
        ).join(EventArchivePart, EventArchivePart.id == EventArchiveEvent.part_id).where(
            hot.source_identity == source_identity,
            EventArchivePart.retired_at.is_(None),
            ~exists(select(EventArchiveTombstone.event_id).where(
                EventArchiveTombstone.event_id == hot.id)),
            ~exists(select(EventArchiveDeletionMember.event_id).join(
                EventArchiveDeletion,
                EventArchiveDeletion.id == EventArchiveDeletionMember.operation_id,
            ).where(EventArchiveDeletionMember.event_id == hot.id,
                    EventArchiveDeletion.status == "pending")),
        )
        if exclude_blocked:
            statement = statement.where(~blocked)
        return list(self.session.scalars(statement.order_by(
            hot.created_at, hot.id).limit(limit)))

    def delete_hot_confirmed(self, source_identity: UUID, event_ids: list[UUID]) -> int:
        if self.blocking_aggregate_for_events(source_identity, event_ids) is not None:
            raise ValueError("aggregate_calculation_active")
        matching = self.session.scalar(select(func.count()).select_from(EventArchiveEvent).join(
            EventArchivePart, EventArchivePart.id == EventArchiveEvent.part_id
        ).where(EventArchiveEvent.event_id.in_(event_ids),
                EventArchiveEvent.source_identity == source_identity,
                EventArchivePart.retired_at.is_(None)))
        if matching != len(event_ids):
            raise ValueError("archive_locator_changed")
        removed = self.session.execute(delete(ParsedLog).where(
            ParsedLog.id.in_(event_ids), ParsedLog.source_identity == source_identity
        )).rowcount
        if removed:
            self._increment_storage(source_identity, released_hot=removed)
        self.session.commit()
        return removed
