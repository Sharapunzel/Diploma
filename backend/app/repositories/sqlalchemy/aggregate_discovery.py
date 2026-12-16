"""Cycling scans are diagnostic progress, never commit-time watermarks."""

import hashlib
from datetime import UTC, timedelta

from sqlalchemy import delete, func, or_, select
from sqlalchemy.dialects.postgresql import insert

from ...aggregation.event_time import index_at
from ...core.errors import DomainError
from ...models import (
    AggregateClosure,
    AggregateHistorySpan,
    AggregateLateEvent,
    AggregateMembership,
    AggregateTimeExclusion,
    AggregateWindowAttempt,
    EventArchiveEvent,
    EventArchiveTombstone,
    ParsedLog,
    Source,
    SourceStorageTally,
    WorkingWindowPoint,
)
from .aggregate_event_time import archive_quality_rows, classified_events, eligible_events
from .event_archive import SqlAlchemyEventArchiveRepository


class SqlAlchemyAggregateDiscovery:
    def scan_page(self, source_id, after, reference, budget):
        # A scan needs only its own page of indexed coordinates. Avoid a
        # source-wide readiness probe and never advance over a missing locator.
        rows = archive_quality_rows(source_id, reference) if self.archive is not None else None
        events = classified_events(source_id, reference, rows)
        self.read_budget(budget.milliseconds())
        query = select(events.c.event_id, events.c.event_time, events.c.reason, events.c.loaded_at,
            events.c.connection_identity, events.c.kafka_topic_identity,
            events.c.kafka_partition, events.c.kafka_offset).order_by(events.c.event_id).limit(500)
        if after is not None:
            query = query.where(events.c.event_id > after)
        page = [dict(row) for row in self.session.execute(query).mappings()]
        for row in page:
            if row["loaded_at"] is None:
                raise DomainError("archive_index_incomplete", "Archive coordinates are unavailable", 503)
            if row["event_time"] is not None:
                row["event_time"] = row["event_time"].replace(tzinfo=UTC)
        budget.check()
        return page

    def save_scan_page(self, aggregate, schedule, page, reference, budget):
        ids = [r["event_id"] for r in page]
        indices = {index_at(schedule.anchor_utc, schedule.duration_seconds, r["event_time"])
            for r in page if r["reason"] is None}
        self.read_budget(budget.milliseconds())
        closures = {c.window_index: c for c in self.session.scalars(select(AggregateClosure).where(
            AggregateClosure.schedule_id == schedule.id, AggregateClosure.window_index.in_(indices)))}
        self.read_budget(budget.milliseconds())
        members = set(self.session.execute(select(AggregateMembership.closure_id, AggregateMembership.event_id).where(
            AggregateMembership.closure_id.in_([c.origin_point_id for c in closures.values()]),
            AggregateMembership.event_id.in_(ids))).all())
        exclusions, late, valid_ids, spans = [], [], [], {}
        for row in page:
            if row["reason"]:
                exclusions.append({"aggregate_id": aggregate.id, "event_id": row["event_id"],
                    "reason": row["reason"], "detected_at": reference})
                continue
            valid_ids.append(row["event_id"])
            index = index_at(schedule.anchor_utc, schedule.duration_seconds, row["event_time"])
            if index < 0:
                continue
            closed = closures.get(index)
            if closed:
                # An unsuccessful attempt has no complete manifest. Absence
                # from it cannot establish that an event arrived too late.
                if (closed.calculation_status == "computed"
                        and (closed.origin_point_id, row["event_id"]) not in members):
                    late.append({"closure_id": closed.origin_point_id, "event_id": row["event_id"],
                        "event_time": row["event_time"], "detected_at": reference,
                        "reason": "event_not_in_closing_snapshot"})
                continue
            if index >= schedule.online_start_index:
                continue
            coordinate = [str(row["connection_identity"]), row["kafka_topic_identity"], row["kafka_partition"]]
            key = hashlib.sha256(repr(coordinate).encode()).hexdigest()
            span = spans.setdefault(key, {"first_index": index, "last_index": index,
                "load_start": row["loaded_at"], "load_end": row["loaded_at"],
                "coordinates": {"connection": coordinate[0], "topic": coordinate[1],
                    "partition": coordinate[2], "first_offset": row["kafka_offset"],
                    "last_offset": row["kafka_offset"]}})
            span["coordinates"]["first_offset"] = min(span["coordinates"]["first_offset"], row["kafka_offset"])
            span["coordinates"]["last_offset"] = max(span["coordinates"]["last_offset"], row["kafka_offset"])
            for name, value, fn in (("first_index", index, min), ("last_index", index, max),
                ("load_start", row["loaded_at"], min), ("load_end", row["loaded_at"], max)):
                span[name] = fn(span[name], value)
        if valid_ids:
            self.read_budget(budget.milliseconds())
            self.session.execute(delete(AggregateTimeExclusion).where(
                AggregateTimeExclusion.aggregate_id == aggregate.id, AggregateTimeExclusion.event_id.in_(valid_ids)))
        if exclusions:
            self.read_budget(budget.milliseconds())
            statement = insert(AggregateTimeExclusion).values(exclusions)
            self.session.execute(statement.on_conflict_do_update(index_elements=["aggregate_id", "event_id"],
                set_={"reason": statement.excluded.reason}))
        if late:
            self.read_budget(budget.milliseconds())
            self.session.execute(insert(AggregateLateEvent).values(late).on_conflict_do_nothing())
        existing = {}
        if spans:
            self.read_budget(budget.milliseconds())
            existing = {span.cohort_key: span for span in self.session.scalars(
                select(AggregateHistorySpan).where(AggregateHistorySpan.aggregate_id == aggregate.id,
                    AggregateHistorySpan.cohort_key.in_(spans)))}
        for key, span in spans.items():
            budget.check()
            old = existing.get(key)
            if old is None:
                self.session.add(AggregateHistorySpan(aggregate_id=aggregate.id, cohort_key=key,
                    next_index=span["first_index"], **span))
            else:
                # A new smaller UUID/date may extend an already scanned span.
                old.next_index = min(old.next_index, span["first_index"])
                old.first_index = min(old.first_index, span["first_index"])
                old.last_index = max(old.last_index, span["last_index"])
                old.load_start = min(old.load_start, span["load_start"])
                old.load_end = max(old.load_end, span["load_end"])
                old.coordinates = {**old.coordinates,
                    "first_offset": min(old.coordinates["first_offset"], span["coordinates"]["first_offset"]),
                    "last_offset": max(old.coordinates["last_offset"], span["coordinates"]["last_offset"])}
        if spans:
            self.read_budget(budget.milliseconds())
            self.session.flush()
        if page:
            schedule.scan_after = page[-1]["event_id"]
        if len(page) < 500:
            schedule.scan_after = None
            schedule.scan_cycle += 1
        budget.check()

    def history_candidate(self, aggregate_id, budget):
        # Anti-join finality avoids re-creating cleared or previously closed data.
        # Discovery may lower a span after a new load; it never lowers next_index
        # past an existing closure as part of a successful calculation.
        self.read_budget(budget.milliseconds())
        span = self.session.scalar(select(AggregateHistorySpan).where(
            AggregateHistorySpan.aggregate_id == aggregate_id,
            AggregateHistorySpan.next_index <= AggregateHistorySpan.last_index
        ).order_by(AggregateHistorySpan.next_index, AggregateHistorySpan.cohort_key).limit(1))
        return span

    def history_matches(self, aggregate_id, key, index):
        span = self.session.get(AggregateHistorySpan, (aggregate_id, key), populate_existing=True)
        return span is not None and span.next_index == index and index <= span.last_index

    def advance_history(self, aggregate_id, key, index):
        span = self.session.get(AggregateHistorySpan, (aggregate_id, key), populate_existing=True)
        if span and span.next_index == index:
            span.next_index += 1

    def empty_history_tail(self, aggregate, schedule, first, start, end, reference, budget, *, confirm):
        """Prove absence on the original grid, before the rule or entity grouping."""
        last = schedule["online_start_index"] - 1
        source = aggregate["source_identity"]
        schedule_id = schedule["id"]
        if (schedule["scan_after"] is not None or not schedule["scan_cycle"]
                or aggregate["last_error"] or end > reference
                or self.history_candidate(aggregate["id"], budget) is not None):
            return False

        def exists(query):
            self.read_budget(budget.milliseconds())
            return self.session.scalar(query.limit(1)) is not None

        # A custom evaluation start can be inside the suffix. Prove the
        # entire gap from the last historical closure on the original grid.
        self.read_budget(budget.milliseconds())
        boundary = self.session.execute(select(
            AggregateClosure.window_index, AggregateClosure.start_utc, AggregateClosure.end_utc,
            AggregateClosure.time_basis, AggregateClosure.origin
        ).where(AggregateClosure.schedule_id == schedule_id,
                AggregateClosure.window_index <= last)
          .order_by(AggregateClosure.window_index.desc()).limit(1)).first()
        if (boundary is None or boundary.window_index >= first
                or boundary.time_basis != "event_time" or boundary.origin != "initial_history"):
            return False
        # Compare absolute grid instants, including both occurrences of a repeated hour.
        unit = timedelta(seconds=schedule["duration_seconds"])
        anchor = schedule["anchor_utc"].astimezone(UTC)
        closed_end = boundary.end_utc.astimezone(UTC)
        if (boundary.start_utc.astimezone(UTC) != anchor + boundary.window_index * unit
                or closed_end != anchor + (boundary.window_index + 1) * unit
                or start != anchor + first * unit or end != anchor + (last + 1) * unit):
            return False
        first, start = boundary.window_index + 1, closed_end
        if (exists(select(AggregateHistorySpan.cohort_key).where(
                    AggregateHistorySpan.aggregate_id == aggregate["id"],
                    AggregateHistorySpan.last_index >= first, AggregateHistorySpan.first_index <= last))
                or exists(select(WorkingWindowPoint.id).where(WorkingWindowPoint.schedule_id == schedule_id,
                    WorkingWindowPoint.window_index.between(first, last)))
                or exists(select(AggregateWindowAttempt.attempt_id).where(
                    AggregateWindowAttempt.schedule_id == schedule_id,
                    AggregateWindowAttempt.origin == "initial_history"))):
            return False

        # On confirmation the schedule is already locked. Serialize the final
        # indexed read with archive switches and new FK references to this
        # source only. Never wait behind a concurrent ingestion transaction.
        if confirm:
            self.read_budget(budget.milliseconds())
            # Bulk deletes hold a different session lock, across sources.
            if not self.session.scalar(select(func.pg_try_advisory_xact_lock_shared(48002, 0))):
                return False
            self.read_budget(budget.milliseconds())
            if not self.try_archive_read_lock(source):
                return False
        archive = SqlAlchemyEventArchiveRepository(self.session)
        self.read_budget(budget.milliseconds())
        if archive.incomplete_coordinates(source):
            return False
        self.read_budget(budget.milliseconds())
        if archive.has_deleted_history(source, start, end) or exists(select(EventArchiveTombstone.event_id).where(
                EventArchiveTombstone.source_identity == source, EventArchiveTombstone.event_time.is_(None))):
            return False
        # Older bulk deletes have no timestamp. A count can disprove
        # completeness, never locate a deletion in a particular window.
        tally = SourceStorageTally
        recorded = select(func.count()).select_from(EventArchiveTombstone).where(
            EventArchiveTombstone.source_identity == source).scalar_subquery()
        if exists(select(tally.source_id).where(tally.source_id == source,
                or_(~tally.baseline_complete, tally.deleted_events > recorded))):
            return False
        # Do not let an incomplete archive-only locator disappear in the
        # provenance join. Hot copies take precedence, as in discovery.
        locator = EventArchiveEvent
        if exists(select(locator.event_id).where(locator.source_identity == source,
                locator.event_time_reason.is_(None),
                or_(locator.event_time.is_(None), (locator.event_time >= start) & (locator.event_time < end)),
                ~select(ParsedLog.id).where(ParsedLog.id == locator.event_id).exists(),
                or_(locator.event_time.is_(None), locator.source_id.is_distinct_from(source),
                    locator.processed_record_id.is_(None), locator.connection_id.is_(None),
                    locator.kafka_topic.is_(None), locator.kafka_partition.is_(None),
                    locator.kafka_offset.is_(None), locator.created_at > reference))):
            return False
        source_row = select(Source.id).where(Source.id == source)
        if not exists(source_row.with_for_update(skip_locked=True) if confirm else source_row):
            return False
        events = eligible_events(source, start, end, reference,
                                 archive_quality_rows(source, reference, period=(start, end)))
        return not exists(select(events.c.event_id))

    def diagnostics(self, aggregate_id):
        self.read_budget(5000)
        exclusions = dict(self.session.execute(select(AggregateTimeExclusion.reason, func.count()).where(
            AggregateTimeExclusion.aggregate_id == aggregate_id).group_by(AggregateTimeExclusion.reason)).all())
        count, first, last = self.session.execute(select(func.count(), func.min(AggregateLateEvent.event_time),
            func.max(AggregateLateEvent.event_time)).join(AggregateClosure,
                AggregateClosure.origin_point_id == AggregateLateEvent.closure_id).where(
                AggregateClosure.aggregate_id == aggregate_id)).one()
        return {"exclusions": exclusions, "late_count": count, "late_start": first,
            "late_end": last, "late_reason": "event_not_in_closing_snapshot" if count else None}
