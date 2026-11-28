"""SQLAlchemy catalog operations for immutable ECS archive parts."""

from contextlib import contextmanager
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import and_, column, delete, exists, func, literal, select, text, union_all, values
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
        current = set(self.session.scalars(select(ParsedLog.id).where(
            ParsedLog.id.in_(ids), ParsedLog.source_identity == part.source_identity
        ).with_for_update(read=True)))
        if current != set(ids) or self.session.scalar(select(func.count()).select_from(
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
        ) for event_id, ordinal, event_time, created_at, size in part.locators)
        self.session.commit()
        return True

    def bump_generation(self, source_identity: UUID) -> None:
        row = self.session.get(EventArchiveEpoch, source_identity, with_for_update=True)
        if row is None:
            row = EventArchiveEpoch(source_identity=source_identity, generation=1)
            self.session.add(row)
        else:
            row.generation += 1

    def report_failure(self, event_id: UUID, reason: str) -> None:
        self.session.merge(EventArchiveFailure(event_id=event_id, reason=reason))
        self.session.commit()

    def generation(self, source_identity: UUID) -> int:
        return self.session.scalar(select(EventArchiveEpoch.generation).where(
            EventArchiveEpoch.source_identity == source_identity)) or 0

    def frames(self, source_identity: UUID, start: datetime | None,
               end: datetime | None) -> list[tuple[EventArchivePart, EventArchiveFrame]]:
        statement = select(EventArchivePart, EventArchiveFrame).join(
            EventArchiveFrame, EventArchiveFrame.part_id == EventArchivePart.id
        ).where(
            EventArchivePart.source_identity == source_identity,
            EventArchivePart.retired_at.is_(None),
            EventArchiveFrame.min_event_time.is_not(None),
        )
        if start is not None:
            statement = statement.where(EventArchiveFrame.max_event_time >= start)
        if end is not None:
            statement = statement.where(EventArchiveFrame.min_event_time < end)
        return list(self.session.execute(statement.order_by(
            EventArchiveFrame.min_event_time, EventArchivePart.id, EventArchiveFrame.ordinal
        ).limit(4097)))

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
        self.bump_generation(source_identity)
        return True

    def source_has_archive(self, source_identity: UUID) -> bool:
        return self.session.scalar(select(EventArchivePart.id).where(
            EventArchivePart.source_identity == source_identity,
            EventArchivePart.retired_at.is_(None),
        ).limit(1)) is not None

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

    def blocking_aggregate_for_events(self, source_identity: UUID,
                                      event_ids: list[UUID]) -> UUID | None:
        if not event_ids:
            return None
        event_time = _timestamp_expression()
        return self.session.scalar(select(AggregateWindowAttempt.aggregate_id).join(
            Aggregate, Aggregate.id == AggregateWindowAttempt.aggregate_id
        ).join(ParsedLog, ParsedLog.source_identity == Aggregate.source_identity).where(
            Aggregate.source_identity == source_identity, Aggregate.state == "active",
            AggregateWindowAttempt.state.in_(("running", "retryable", "finalizing")),
            ParsedLog.id.in_(event_ids), event_time >= AggregateWindowAttempt.start_utc,
            event_time < AggregateWindowAttempt.end_utc).limit(1))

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

    def operation(self, operation_id: UUID) -> EventArchiveDeletion | None:
        return self.session.get(EventArchiveDeletion, operation_id)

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
        if self.blocking_aggregate(operation.source_identity, operation.event_from,
                                   operation.event_to):
            raise ValueError("aggregate_calculation_active")
        now = self.session.scalar(select(func.clock_timestamp()))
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
        part.retired_by_operation_id = None
        self.session.commit()

    def release_candidates(self, source_identity: UUID, limit: int) -> list[UUID]:
        return list(self.session.scalars(select(ParsedLog.id).join(
            EventArchiveEvent, EventArchiveEvent.event_id == ParsedLog.id
        ).join(EventArchivePart, EventArchivePart.id == EventArchiveEvent.part_id).where(
            ParsedLog.source_identity == source_identity,
            EventArchivePart.retired_at.is_(None),
            ~exists(select(EventArchiveTombstone.event_id).where(
                EventArchiveTombstone.event_id == ParsedLog.id)),
        ).order_by(ParsedLog.id).limit(limit)))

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
        self.session.commit()
        return removed
