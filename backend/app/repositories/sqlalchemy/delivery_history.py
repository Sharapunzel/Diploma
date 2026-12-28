"""Source-wide delivery evidence split into independently replaceable UUID ranges."""

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import and_, case, delete, func, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert

from ...aggregation.event_time import MAX_MEMORY_BYTES
from ...models import DeliveryException, DeliverySummary, HistoryRange, SourceHistory
from .aggregate_event_time import archive_quality_rows, classified_events

RANGES = 256

# These are independent counts, not a joined product of groups and errors.
# Reject a missing range, stale child or partial publication. No snapshot
# proof can escape the read-only transaction in which it was established.
_CHECK = text("""
    WITH groups AS MATERIALIZED (
        SELECT bucket, min(version) lo, max(version) hi, sum(event_count) n, count(*) c
        FROM logs.delivery_summaries WHERE source_id=:source GROUP BY bucket
    ), errors AS MATERIALIZED (
        SELECT bucket, min(version) lo, max(version) hi, count(*) c
        FROM logs.delivery_exceptions WHERE source_id=:source GROUP BY bucket
    )
    SELECT sum(r.event_count) AS total, max(r.visible_from) AS visible_from,
        sum(r.exception_count) AS exceptions
    FROM logs.history_ranges r JOIN logs.source_history h USING(source_id)
    LEFT JOIN groups g USING(bucket) LEFT JOIN errors e USING(bucket)
    WHERE r.source_id=:source AND h.initialized AND h.version>=r.version
        AND r.version=r.built_version AND r.group_count=coalesce(g.c,0)
        AND r.exception_count=coalesce(e.c,0)
        AND r.event_count=coalesce(g.n,0)+coalesce(e.c,0)
        AND (g.lo IS NULL OR (g.lo=r.version AND g.hi=r.version))
        AND (e.lo IS NULL OR (e.lo=r.version AND e.hi=r.version))
    HAVING count(*)=256 AND current_setting('transaction_read_only')='on'
        AND current_setting('transaction_isolation')='repeatable read'
""")


def bucket_bounds(bucket):
    return UUID(int=bucket << 120), UUID(int=((bucket + 1) << 120) - 1)


def _selection(source, buckets):
    # Future events are accounted for as of the greatest representable
    # reference. Consumers with earlier clocks must use the exact query.
    reference = datetime.max.replace(tzinfo=UTC)
    rows = archive_quality_rows(source, reference, evidence=True)
    identity = rows.c.id
    bucket = func.get_byte(func.uuid_send(identity), 0)
    if len(buckets) <= 16:
        predicate = or_(*(identity.between(*bucket_bounds(k)) for k in buckets))
    else:
        predicate = bucket.in_(buckets)
    base = select(rows, bucket.label("bucket")).where(predicate).subquery()
    events = classified_events(source, reference, base, whole_source=len(buckets) > 16,
                               evidence=True).c
    bad_id = case((events.reason.is_not(None), events.event_id)).label("exception_id")
    return select(events.bucket, events.connection_identity, events.kafka_topic,
        events.kafka_topic_identity, events.kafka_partition, events.reason, bad_id,
        func.min(events.event_time).label("first_event"), func.max(events.event_time).label("last_event"),
        func.min(events.loaded_at).label("load_start"), func.max(events.loaded_at).label("load_end"),
        func.min(events.kafka_offset).label("first_offset"), func.max(events.kafka_offset).label("last_offset"),
        func.count().label("n"), func.max(events.locator_created).label("created"),
        func.bool_and(events.valid_source & events.loaded_at.is_not(None) &
                      (events.reason.is_not(None) | func.coalesce(events.eligible, False))).label("valid")
    ).group_by(events.bucket, events.connection_identity, events.kafka_topic,
               events.kafka_topic_identity, events.kafka_partition, events.reason, bad_id)


def _ranges(session, source):
    return {r.bucket: r for r in session.execute(select(HistoryRange.bucket, HistoryRange.version,
        HistoryRange.built_version).where(HistoryRange.source_id == source))}


class SqlAlchemyDeliveryHistory:
    def _certified(self, source, budget):
        if self.archive is None:
            return None
        transaction = self.session.get_transaction()
        cached = getattr(self, "_history_proof", None)
        if transaction and cached and cached[:2] == (transaction, source):
            budget.check()
            return cached[2]
        self.read_budget(budget.milliseconds())
        proof = self.session.execute(_CHECK, {"source": source}).one_or_none()
        if proof is not None:
            self._history_proof = self.session.get_transaction(), source, proof
        return proof

    def _summary_visible(self, source, reference, budget):
        proof = self._certified(source, budget)
        return proof is not None and (proof.visible_from is None or proof.visible_from <= reference)

    def _uniform_provenance(self, source, reference, budget):
        # A certified source with no exceptions has a proven processing
        # record and event timestamp for every visible UUID. Only a single
        # connection/topic/generation makes the lineage unambiguous without
        # reading that record again. Offsets and partitions stay per UUID.
        proof = self._certified(source, budget)
        if (proof is None or proof.exceptions or not proof.total or proof.visible_from is None
                or proof.visible_from > reference):
            return None
        g = DeliverySummary
        self.read_budget(budget.milliseconds())
        keys = self.session.execute(select(g.connection_id, g.topic, g.legacy, g.generation)
            .where(g.source_id == source).distinct().limit(2)).all()
        return keys[0] if len(keys) == 1 else None

    def prepare_history(self, source, budget):
        self.read_budget(budget.milliseconds())
        state = self.session.execute(select(SourceHistory.version, SourceHistory.initialized,
            select(func.count()).select_from(HistoryRange).where(HistoryRange.source_id == source,
                HistoryRange.version == HistoryRange.built_version).scalar_subquery().label("built"))
            .where(SourceHistory.source_id == source)).one_or_none()
        if state and state.initialized and state.built == RANGES:
            return None
        current = _ranges(self.session, source)
        initial = not state or not state.initialized or len(current) != RANGES
        dirty = [k for k in range(RANGES) if initial or current[k].built_version != current[k].version]
        if not dirty:
            return None
        version = state.version if state else 0
        parts = {k: {"source_id": source, "bucket": k, "version": current[k].version if k in current else 0,
                         "event_count": 0, "group_count": 0, "exception_count": 0, "visible_from": None} for k in dirty}
        groups, errors = [], []
        self.read_budget(budget.milliseconds())
        with self.session.execute(_selection(source, dirty).execution_options(yield_per=256)) as cursor:
            for row in cursor:
                budget.check()
                if not row.valid:
                    return None
                part = parts[row.bucket]
                part["event_count"] += row.n
                visible = row.created
                if row.reason is None:
                    if len(row.kafka_topic.encode()) + len((row.kafka_topic_identity or "").encode()) > 2048:
                        return None
                    event = row.last_event.replace(tzinfo=UTC)
                    visible = max(visible, event) if visible else event
                    part["group_count"] += 1
                    groups.append({"source_id": source, "bucket": row.bucket, "version": part["version"],
                        "connection_id": row.connection_identity, "topic": row.kafka_topic,
                        "legacy": row.kafka_topic_identity is None, "generation": row.kafka_topic_identity or "",
                        "partition": row.kafka_partition, "first_event": row.first_event, "last_event": row.last_event,
                        "load_start": row.load_start, "load_end": row.load_end,
                        "first_offset": row.first_offset, "last_offset": row.last_offset, "event_count": row.n})
                else:
                    part["exception_count"] += 1
                    errors.append({"source_id": source, "bucket": row.bucket, "version": part["version"],
                                       "event_id": row.exception_id, "reason": row.reason, "loaded_at": row.load_start})
                if visible and (not part["visible_from"] or part["visible_from"] < visible):
                    part["visible_from"] = visible
                # Bound both resident data and publication under the source lock.
                if (len(groups) + len(errors)) * 4096 > min(MAX_MEMORY_BYTES, 32 * 1024**2):
                    return None
        return source, version, initial, parts, groups, errors

    def publish_history(self, candidate, budget):
        source, version, initial, parts, groups, errors = candidate
        self.read_budget(budget.milliseconds())
        self.session.execute(insert(SourceHistory).values(source_id=source, version=0,
            initialized=False).on_conflict_do_nothing())
        state = self.session.execute(select(SourceHistory.version, SourceHistory.initialized)
            .where(SourceHistory.source_id == source).with_for_update()).one()
        if not initial and not state.initialized:
            return 0
        current = _ranges(self.session, source)
        if initial and state.version != version and (
                len(current) != RANGES or any(part["version"] == 0 for part in parts.values())):
            # Legacy rows can predate the version triggers. A missing range
            # has no independent evidence across e.g. a concurrent TRUNCATE.
            return 0
        valid = {k for k, part in parts.items() if
                 (current[k].version if k in current else 0) == part["version"]}
        if not valid:
            return 0
        for model in (DeliverySummary, DeliveryException):
            self.read_budget(budget.milliseconds())
            self.session.execute(delete(model).where(model.source_id == source, model.bucket.in_(valid)))
        for model, records in ((DeliverySummary, groups), (DeliveryException, errors)):
            batch = [r for r in records if r["bucket"] in valid]
            if batch:
                self.read_budget(budget.milliseconds())
                self.session.execute(model.__table__.insert(), batch)
        ranges = [{**parts[k], "built_version": parts[k]["version"]} for k in sorted(valid)]
        statement = insert(HistoryRange).values(ranges)
        self.read_budget(budget.milliseconds())
        self.session.execute(statement.on_conflict_do_update(index_elements=["source_id", "bucket"],
            set_={key: statement.excluded[key] for key in ranges[0] if key not in {"source_id", "bucket"}}))
        if initial:
            self.session.execute(update(SourceHistory).where(and_(SourceHistory.source_id == source,
                SourceHistory.version == state.version)).values(initialized=True))
        budget.check()
        return len(valid)
