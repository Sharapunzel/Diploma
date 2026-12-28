"""Only a complete, still-visible UUID interval is reusable on another turn."""

from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert

from ...aggregation.event_time import MAX_SCAN_PAGE, index_at
from ...models import (
    AggregateCoverage,
    AggregateSchedule,
    AggregateWindowAttempt,
    EventArchiveEvent,
    HistoryRange,
    SourceHistory,
)
from .delivery_history import RANGES, bucket_bounds


@dataclass
class CoveragePage:
    cycle: int
    versions: dict[int, int]
    pending: list[int]
    expires: dict[int, datetime]
    partial: bool
    rows: list[dict]


def _versions(session, source):
    rows = session.execute(select(HistoryRange.bucket, HistoryRange.version, HistoryRange.built_version)
        .where(HistoryRange.source_id == source)).all()
    # This can rule out a stale summary, never certify a clean one.
    clean = len(rows) == RANGES and all(row.built_version == row.version for row in rows)
    return {row.bucket: row.version for row in rows}, clean


class SqlAlchemyScanCoverage:
    def coverage_page(self, aggregate, source, schedule, generation, after, reference, budget):
        self.read_budget(budget.milliseconds())
        cycle = self.session.scalar(select(AggregateSchedule.scan_cycle).where(AggregateSchedule.id == schedule))
        versions, clean = _versions(self.session, source)
        c = AggregateCoverage
        previous = self.session.execute(select(c.bucket, c.version, c.complete, c.expires_at).where(
            c.aggregate_id == aggregate, c.execution_generation == generation, c.reference_at <= reference,
            c.expires_at.is_(None) | (c.expires_at > reference)))
        valid = {row.bucket: row for row in previous if row.version == versions.get(row.bucket, 0)}
        first = after.bytes[0] if after else 0
        pending = [i for i in range(first, RANGES) if i not in valid or not valid[i].complete]
        partial = after is None or first in valid
        expires = {}
        if after and partial and valid[first].expires_at:
            expires[first] = valid[first].expires_at
        # A first pass already has the exact lower bound in its UUID cursor.
        # Do not add two redundant bind parameters for an unbounded suffix.
        # A generic plan can mistake BETWEEN for a tiny selective range.
        bounds = None if len(pending) == RANGES - first else pending
        rows = self.scan_page(source, after, reference, budget, buckets=bounds,
                              check_summary=clean) if pending else []
        # The last bucket of a full page is not yet a completed range, even
        # when this happens to be the last visible row of the entire source.
        if len(rows) == MAX_SCAN_PAGE:
            last = rows[-1]["event_id"]
            pending = [i for i in pending if i <= last.bytes[0]]
        else:
            last = None
        if pending and self.archive is not None:
            self.read_budget(budget.milliseconds())
            locator = EventArchiveEvent
            bucket = func.get_byte(func.uuid_send(locator.event_id), 0)
            query = select(bucket, func.min(locator.created_at)).where(
                locator.source_identity == source, locator.created_at > reference,
                locator.event_id >= bucket_bounds(pending[0])[0],
                locator.event_id <= (last or bucket_bounds(pending[-1])[1])).group_by(bucket)
            if after:
                query = query.where(locator.event_id > after)
            for k, at in self.session.execute(query):
                expires[k] = min(at, expires.get(k, at))
        for row in rows:
            if row["reason"] == "event_time_future":
                k, at = row["event_id"].bytes[0], row["event_time"]
                expires[k] = min(at, expires.get(k, at))
        budget.check()
        return CoveragePage(cycle, versions, pending, expires, partial, rows)

    def publish_coverage(self, aggregate, schedule, page, reference, budget):
        source = aggregate.source_identity
        after = schedule.scan_after
        if not page.pending:
            # There is no data to publish. A concurrent change already
            # invalidates the corresponding proof for the next turn.
            schedule.scan_after = None
            schedule.scan_cycle += 1
            return
        self.read_budget(budget.milliseconds())
        # Serialize just the publication against the transaction that changes
        # a version. No writer is held up during the RR selection.
        if self.session.scalar(select(SourceHistory.version).where(
                SourceHistory.source_id == source).with_for_update(read=True)) is None:
            self.session.execute(insert(SourceHistory).values(source_id=source, version=0,
                initialized=False).on_conflict_do_nothing())
            self.session.execute(select(SourceHistory.version).where(
                SourceHistory.source_id == source).with_for_update(read=True))
        current, _ = _versions(self.session, source)
        changed = {i for i in page.pending if current.get(i, 0) != page.versions.get(i, 0)}
        eligible = set(page.pending) - changed
        if after and not page.partial:
            # A correction before the cursor invalidates the prefix, not
            # the ability to advance through the remainder of this pass.
            eligible.discard(after.bytes[0])
        active = self.session.scalar(select(AggregateWindowAttempt.window_index).where(
            AggregateWindowAttempt.schedule_id == schedule.id))
        rows = page.rows
        if changed:
            # Recheck only affected coordinates. An insertion elsewhere in a
            # busy range must not starve already visible rows of that range.
            ids = [r["event_id"] for r in rows if r["event_id"].bytes[0] in changed]
            fresh = self.scan_page(source, None, reference, budget,
                                   identities=ids, check_summary=False) if ids else []
            rows = [r for r in rows if r["event_id"].bytes[0] not in changed] + fresh
            rows.sort(key=lambda r: r["event_id"])
        if active is not None:
            for row in rows:
                if row["reason"] is None and index_at(schedule.anchor_utc,
                        schedule.duration_seconds, row["event_time"]) == active:
                    eligible.discard(row["event_id"].bytes[0])
        if rows:
            self.save_scan_page(aggregate, schedule, rows, reference, budget)
        full = len(page.rows) == MAX_SCAN_PAGE
        # Progress is not proof of coverage. A conflicting range is left
        # uncertified and will be revisited after the cursor wraps.
        schedule.scan_after = page.rows[-1]["event_id"] if full else None
        schedule.scan_cycle = page.cycle + int(not full)
        if invalid := set(page.pending) - eligible:
            self.read_budget(budget.milliseconds())
            self.session.execute(delete(AggregateCoverage).where(
                AggregateCoverage.aggregate_id == aggregate.id, AggregateCoverage.bucket.in_(invalid)))
        if eligible:
            values = [{"aggregate_id": aggregate.id, "bucket": i, "version": current.get(i, 0),
                "execution_generation": schedule.execution_generation, "reference_at": reference,
                "expires_at": page.expires.get(i), "complete": not full or i < schedule.scan_after.bytes[0]}
                for i in sorted(eligible)]
            statement = insert(AggregateCoverage).values(values)
            self.read_budget(budget.milliseconds())
            self.session.execute(statement.on_conflict_do_update(index_elements=["aggregate_id", "bucket"],
                set_={k: statement.excluded[k] for k in values[0] if k not in {"aggregate_id", "bucket"}}))
        budget.check()
