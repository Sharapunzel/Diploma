"""Cycling scans are diagnostic progress, never commit-time watermarks."""

import hashlib
from datetime import UTC, timedelta

from sqlalchemy import delete, func, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert

from ...aggregation.event_time import MAX_SCAN_PAGE, index_at
from ...core.errors import DomainError
from ...models import (
    Aggregate,
    AggregateClosure,
    AggregateHistorySpan,
    AggregateLateEvent,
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

# A page associates each event with at most one window. Two independent
# IN predicates can probe every combination of closure and event instead.
_MEMBERS = text("""
    SELECT p.closure_id, p.event_id
    FROM unnest(CAST(:closures AS uuid[]), CAST(:events AS uuid[])) AS p(closure_id,event_id)
    WHERE (SELECT true FROM logs.aggregate_memberships m
           WHERE m.closure_id=p.closure_id AND m.event_id=p.event_id LIMIT 1)
""")


class SqlAlchemyAggregateDiscovery:
    def scan_page(self, source_id, after, reference, budget, *, buckets=None, identities=None,
                  check_summary=True):
        # A scan needs only its own page of indexed coordinates. Avoid a
        # source-wide readiness probe and never advance over a missing locator.
        key = (self._uniform_provenance(source_id, reference, budget)
               if self.archive is not None and check_summary else None)
        if key is not None:
            rows = archive_quality_rows(source_id, reference, certified=True,
                page=(after, MAX_SCAN_PAGE, buckets, identities))
            self.read_budget(budget.milliseconds())
            page = [{"event_id": row.id, "event_time": row.event_time_utc.replace(tzinfo=UTC),
                     "reason": None, "loaded_at": row.backend_processed_at,
                     "connection_identity": key.connection_id,
                     "kafka_topic_identity": None if key.legacy else key.generation,
                     "kafka_partition": row.kafka_partition, "kafka_offset": row.kafka_offset}
                    for row in self.session.execute(select(rows).order_by(rows.c.id))]
            budget.check()
            return page
        rows = (archive_quality_rows(source_id, reference, page=(after, MAX_SCAN_PAGE, buckets, identities))
                if self.archive is not None else None)
        events = classified_events(source_id, reference, rows)
        self.read_budget(budget.milliseconds())
        query = select(events.c.event_id, events.c.event_time, events.c.reason, events.c.loaded_at,
            events.c.connection_identity, events.c.kafka_topic_identity,
            events.c.kafka_partition, events.c.kafka_offset).order_by(events.c.event_id).limit(MAX_SCAN_PAGE)
        if after is not None:
            query = query.where(events.c.event_id > after)
        if rows is None:
            if identities is not None:
                query = query.where(events.c.event_id.in_(identities))
            if buckets:
                query = query.where(func.get_byte(func.uuid_send(events.c.event_id), 0).in_(buckets))
        page = [dict(row) for row in self.session.execute(query).mappings()]
        for row in page:
            if row["loaded_at"] is None:
                raise DomainError("archive_index_incomplete", "Archive coordinates are unavailable", 503)
            if row["event_time"] is not None:
                row["event_time"] = row["event_time"].replace(tzinfo=UTC)
        budget.check()
        return page

    def save_scan_page(self, aggregate, schedule, page, reference, budget):
        indices = {r["event_id"]: index_at(schedule.anchor_utc, schedule.duration_seconds, r["event_time"])
                   for r in page if r["reason"] is None}
        self.read_budget(budget.milliseconds())
        c = AggregateClosure
        closures = {row.window_index: row for row in self.session.execute(select(
            c.window_index, c.origin_point_id, c.calculation_status).where(
            c.schedule_id == schedule.id, c.window_index.in_(set(indices.values()))))}
        pairs = [(closures[i].origin_point_id, event_id) for event_id, i in indices.items()
                 if i in closures and closures[i].calculation_status == "computed"]
        self.read_budget(budget.milliseconds())
        members = set(self.session.execute(_MEMBERS, {
            "closures": [c for c, _ in pairs], "events": [e for _, e in pairs]}).all())
        exclusions, late, valid_ids, spans = [], [], [], {}
        for row in page:
            if row["reason"]:
                exclusions.append({"aggregate_id": aggregate.id, "event_id": row["event_id"],
                    "reason": row["reason"], "detected_at": reference})
                continue
            valid_ids.append(row["event_id"])
            index = indices[row["event_id"]]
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
        # A closure is canonical for the schedule, not per delivery group.
        # Under the schedule lock, consume this one closed index for every
        # span already positioned there. A newly extended prefix stays due.
        span = AggregateHistorySpan
        if not self.history_matches(aggregate_id, key, index):
            return
        schedule = select(Aggregate.schedule_id).where(Aggregate.id == aggregate_id).scalar_subquery()
        self.session.execute(update(span).where(
            span.aggregate_id == aggregate_id, span.next_index == index,
            span.last_index >= index,
            select(AggregateClosure.origin_point_id).where(
                AggregateClosure.schedule_id == schedule,
                AggregateClosure.aggregate_id == aggregate_id,
                AggregateClosure.window_index == index).exists()
        ).values(next_index=index + 1))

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
