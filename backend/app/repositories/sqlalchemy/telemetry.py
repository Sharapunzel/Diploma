"""Indexed telemetry queries; never enumerate archive payloads or source logs."""

from __future__ import annotations

import hashlib
from datetime import datetime, timedelta
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    Integer,
    column,
    delete,
    func,
    literal,
    select,
    true,
    tuple_,
    update,
    values,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from ...models import (
    AgentDelivery,
    EventArchiveFrame,
    EventArchivePart,
    KafkaCheckpoint,
    KafkaOperationalEvent,
    ManagedAgent,
    ManagedCommand,
    ManagedInput,
    ProcessedKafkaRecord,
    ProcessingError,
    Source,
    SourceStorageTally,
    SourceTelemetryHour,
    SourceTelemetryMinute,
    SourceTelemetryState,
)


def increment_storage_tally(session: Session, source_identity: UUID, **changes) -> None:
    """Apply a source's archive/deletion delta in the caller's transaction."""
    session.execute(insert(SourceStorageTally).from_select(
        [SourceStorageTally.source_id],
        select(Source.id).where(Source.id == source_identity)
    ).on_conflict_do_nothing())
    values = {key: getattr(SourceStorageTally, key) + value
              for key, value in changes.items() if isinstance(value, int)}
    values.update({key: value for key, value in changes.items()
                   if not isinstance(value, int)})
    session.execute(update(SourceStorageTally).where(
        SourceStorageTally.source_id == source_identity).values(**values))


def _processed_interval(connection_id, topic_identity, partition, start, end):
    # Keep ownership checks outside the generation range scan. For a newly
    # enrolled source stale statistics can otherwise favor reading its whole
    # history for every partition. OFFSET 0 prevents subquery flattening.
    r = ProcessedKafkaRecord
    return select(r.id, r.source_id, r.result_status, r.normalizer_id, r.duplicate_of_id,
                  r.backend_processed_at).where(
        r.connection_identity == connection_id, r.kafka_topic_identity == topic_identity,
        r.kafka_partition == partition, r.kafka_offset >= start, r.kafka_offset < end,
    ).offset(0).subquery()


def _delivery_source(source_id):
    # Avoid a one-row source estimate before the first ANALYZE of new files.
    return AgentDelivery.source_id == select(literal(source_id).cast(AgentDelivery.source_id.type)).scalar_subquery()


class SqlAlchemyTelemetryRepository:
    def __init__(self, session: Session):
        self.session = session

    def candidate_sources(self, after: UUID | None, limit: int) -> list[UUID]:
        query = select(ManagedInput.source_id).where(ManagedInput.source_id.is_not(None))
        if after is not None:
            query = query.where(ManagedInput.source_id > after)
        return list(self.session.scalars(query.order_by(ManagedInput.source_id).limit(limit)))

    def source_context(self, source_id: UUID):
        return self.session.execute(select(ManagedInput, ManagedAgent, Source).join(
            ManagedAgent, ManagedAgent.id == ManagedInput.agent_id).join(
            Source, Source.id == ManagedInput.source_id).where(
            ManagedInput.source_id == source_id)).one_or_none()

    def agent(self, agent_id: UUID) -> ManagedAgent | None:
        return self.session.get(ManagedAgent, agent_id)

    def agent_inputs(self, agent_id: UUID, limit: int = 25, offset: int = 0):
        return list(self.session.scalars(select(ManagedInput).where(
            ManagedInput.agent_id == agent_id).order_by(ManagedInput.id).offset(offset).limit(limit)))

    def agent_input_count(self, agent_id: UUID) -> int:
        return self.session.scalar(select(func.count()).select_from(ManagedInput).where(
            ManagedInput.agent_id == agent_id)) or 0

    def agent_summary(self, now: datetime):
        fresh = ManagedAgent.last_observations_received_at >= now - timedelta(seconds=30)
        running = fresh & (ManagedAgent.observations["service"].astext == "running") \
            & ManagedAgent.revoked_at.is_(None)
        stopped = fresh & ManagedAgent.observations["service"].astext.in_(
            ("stopped", "faulted"))
        return self.session.execute(select(
            func.count(), func.count().filter(running), func.count().filter(stopped)
        ).select_from(ManagedAgent).where(ManagedAgent.deleted_at.is_(None))).one()

    def latest_command(self, agent_id: UUID, input_id: UUID | None = None):
        query = select(ManagedCommand).where(ManagedCommand.agent_id == agent_id)
        if input_id is not None:
            query = query.where(ManagedCommand.input_id == input_id)
        return self.session.scalar(query.order_by(ManagedCommand.revision.desc()).limit(1))

    def latest_source_command(self, agent_id: UUID, input_id: UUID,
                              input_created_at: datetime):
        return self.session.scalar(select(ManagedCommand).where(
            ManagedCommand.agent_id == agent_id,
            (ManagedCommand.input_id == input_id) |
            ((ManagedCommand.input_id.is_(None)) &
             (ManagedCommand.kind == "stop_all_sources") &
             ManagedCommand.payload.contains({
                 "affected_input_ids": [str(input_id)]}) &
             (ManagedCommand.created_at >= input_created_at))
        ).order_by(ManagedCommand.revision.desc()).limit(1))

    def state(self, source_id: UUID) -> SourceTelemetryState | None:
        return self.session.get(SourceTelemetryState, source_id)

    def series(self, source_id: UUID, granularity: str, start: datetime,
               end: datetime, after: datetime | None, limit: int):
        model = SourceTelemetryMinute if granularity == "minute" else SourceTelemetryHour
        query = select(model).where(model.source_id == source_id,
                                    model.bucket >= start, model.bucket < end)
        if after is not None:
            query = query.where(model.bucket > after)
        return list(self.session.scalars(query.order_by(model.bucket).limit(limit)))

    def lock_state(self, source_id: UUID) -> SourceTelemetryState | None:
        self.session.execute(insert(SourceTelemetryState).values(
            source_id=source_id).on_conflict_do_nothing())
        return self.session.scalar(select(SourceTelemetryState).where(
            SourceTelemetryState.source_id == source_id).with_for_update(skip_locked=True))

    def latest_checkpoint(self, source_id: UUID, topic_identity: str) -> KafkaCheckpoint | None:
        return self.session.scalar(select(KafkaCheckpoint).where(
            KafkaCheckpoint.source_identity == source_id,
            KafkaCheckpoint.topic_identity == topic_identity).order_by(
            KafkaCheckpoint.observed_at.desc()).limit(1))

    def has_gap(self, source_id: UUID, topic_identity: str) -> bool:
        return self.session.scalar(select(KafkaOperationalEvent.id).where(
            KafkaOperationalEvent.source_identity == source_id,
            KafkaOperationalEvent.old_topic_identity == topic_identity,
            KafkaOperationalEvent.kind.in_(("retention_gap", "topic_recreated")),
        ).limit(1)) is not None

    def outcomes(self, source_id: UUID, connection_id: UUID, topic_identity: str,
                 partition: int, start: int, end: int):
        r = _processed_interval(connection_id, topic_identity, partition, start, end).c
        processed_minute = func.date_trunc("minute", r.backend_processed_at)
        return self.session.execute(select(
            r.result_status, r.normalizer_id, r.duplicate_of_id.is_not(None).label("duplicate"),
            func.count(), func.max(r.backend_processed_at),
        ).where(r.source_id == source_id).group_by(
            r.result_status, r.normalizer_id, r.duplicate_of_id.is_not(None), processed_minute,
        )).all()

    def errors(self, source_id: UUID, connection_id: UUID, topic_identity: str,
               partition: int, start: int, end: int):
        code = func.coalesce(ProcessingError.diagnostics[0]["code"].astext,
                             ProcessingError.stage)
        interval = _processed_interval(connection_id, topic_identity, partition, start, end)
        r = interval.c
        return self.session.execute(select(r.normalizer_id, code, func.count()).select_from(
            interval.join(ProcessingError, r.id == ProcessingError.processed_record_id)).where(
            r.source_id == source_id, r.duplicate_of_id.is_(None),
        ).group_by(r.normalizer_id, code)).all()

    def origin_unknown(self, source_id: UUID) -> bool:
        return self.session.scalar(select(AgentDelivery.delivery_id).where(
            AgentDelivery.source_id == source_id,
            AgentDelivery.origin_path_hash.is_(None)).limit(1)) is not None

    def file_results(self, source_id: UUID, paths: list[str]):
        if not paths:
            return []
        # Reverse index seeks: a growing history must not be scanned on each
        # five-second telemetry pass.
        result = []
        for path in paths[:32]:
            digest = hashlib.sha256(path.encode("utf-8")).hexdigest()
            offset = self.session.scalar(select(AgentDelivery.origin_offset).where(
                _delivery_source(source_id),
                AgentDelivery.origin_path_hash == digest,
                AgentDelivery.origin_path == path).order_by(
                AgentDelivery.origin_offset.desc()).limit(1))
            if offset is not None:
                result.append((path, offset, None))
        return result

    def file_boundary_results(self, source_id: UUID, files: list[dict]) -> set[str]:
        expected = {(file["path"], file["last_record_start"]) for file in files
                    if file["size"] > 0 and type(file.get("last_record_start")) is int}
        if not expected:
            return set()
        pairs = [(hashlib.sha256(path.encode("utf-8")).hexdigest(), offset)
                 for path, offset in expected]
        found = self.session.execute(select(AgentDelivery.origin_path,
                                            AgentDelivery.origin_offset).where(
            _delivery_source(source_id),
            tuple_(AgentDelivery.origin_path_hash, AgentDelivery.origin_offset).in_(pairs)
        ).distinct().limit(32)).all()
        return {path for path, offset in found if (path, offset) in expected}

    def file_result_offsets(self, source_id: UUID, path: str, initial_size: int,
                            after: int, limit: int) -> list[int]:
        digest = hashlib.sha256(path.encode("utf-8")).hexdigest()
        return list(self.session.scalars(select(AgentDelivery.origin_offset).where(
            _delivery_source(source_id),
            AgentDelivery.origin_path_hash == digest,
            AgentDelivery.origin_path == path,
            AgentDelivery.origin_offset > after,
            AgentDelivery.origin_offset < initial_size,
        ).distinct().order_by(AgentDelivery.origin_offset).limit(limit)))

    def _ensure_storage(self, source_id: UUID) -> None:
        self.session.execute(insert(SourceStorageTally).values(
            source_id=source_id).on_conflict_do_nothing())

    def storage(self, source_id: UUID) -> SourceStorageTally | None:
        self._ensure_storage(source_id)
        return self.session.get(SourceStorageTally, source_id)

    def storage_snapshot(self, source_id: UUID, connection_id: UUID, topic_identity: str | None,
                         committed: tuple[int, ...], limit: int) -> tuple[SourceStorageTally | None, int | None]:
        """Read the tally and the bounded, not yet counted suffix in one MVCC snapshot."""
        self._ensure_storage(source_id)
        # A previous archive read may have changed latency fields on an already
        # loaded tally. Preserve those writes, but refresh all counters from SQL.
        self.session.flush()
        record = ProcessedKafkaRecord
        tally = SourceStorageTally
        query = select(tally).join(Source, Source.id == tally.source_id).where(
            tally.source_id == source_id, Source.connection_id == connection_id,
            Source.kafka_topic_identity == topic_identity,
        ).execution_options(populate_existing=True)
        if not committed:
            # A paused input that never started has no topic or partitions.
            any_result = select(record.id).where(record.source_id == source_id).exists()
            result = self.session.execute(query.add_columns(any_result)).one_or_none()
            if result is None:
                return None, None
            storage, found = result
            return storage, None if found else 0

        # One range seek per partition on uq_processed_kafka_record_generation.
        # Do not stop at the checkpoint high watermark: new writes can already
        # have been archived. Limit physical rows *before* excluding retries.
        bounds = values(column("part", Integer), column("start_offset", BigInteger),
                        name="bounds").data(list(enumerate(committed)))
        generation = (record.connection_identity == connection_id,
                      record.kafka_topic_identity == topic_identity)
        suffix = select(
            record.source_id, record.kafka_offset, record.result_status, record.duplicate_of_id,
        ).where(*generation, record.kafka_partition == bounds.c.part,
                record.kafka_offset >= bounds.c.start_offset
        ).order_by(record.kafka_offset).limit(limit).lateral()
        rows = select(bounds.c.part, bounds.c.start_offset, suffix).select_from(
            bounds.join(suffix, true())).limit(limit).subquery()
        per_partition = select(
            func.count().label("size"),
            func.max(rows.c.kafka_offset - rows.c.start_offset).label("last_index"),
            func.count().filter(rows.c.source_id == source_id).label("owned"),
            func.count().filter(rows.c.duplicate_of_id.is_(None),
                                rows.c.result_status.in_(("complete", "partial"))).label("events"),
        ).group_by(rows.c.part).subquery()
        part = per_partition.c
        totals = select(
            func.sum(part.size).label("size"), func.sum(part.events).label("events"),
            func.bool_or((part.last_index != part.size - 1) | (part.owned != part.size)).label("gap"),
        ).subquery()
        extra_partition = select(record.id).where(
            *generation, record.kafka_partition >= len(committed)).exists()
        result = self.session.execute(
            query.join(totals, true()).add_columns(totals.c.size, totals.c.events,
                                                   totals.c.gap, extra_partition)
        ).one_or_none()
        if result is None:
            return None, None
        storage, size, events, gap, extra = result
        # The last allowed row is a sentinel. The next collection can retry
        # with a larger remaining budget or a more advanced checkpoint.
        if extra or gap or (size or 0) >= limit:
            return storage, None
        return storage, int(events or 0)

    def sample_archive_frame(self, source_id: UUID):
        return self.session.execute(select(EventArchivePart, EventArchiveFrame).join(
            EventArchiveFrame, EventArchiveFrame.part_id == EventArchivePart.id).where(
            EventArchivePart.source_identity == source_id,
            EventArchivePart.retired_at.is_(None)).limit(1)).one_or_none()

    def record_archive_read(self, source_id: UUID, now: datetime,
                            latency_ms: int | None, reason: str | None) -> None:
        tally = self.storage(source_id)
        tally.last_read_at = now
        tally.last_read_latency_ms = latency_ms
        tally.last_read_error_reason = reason

    def save_minute(self, source_id: UUID, bucket: datetime, values: dict) -> None:
        row = self.session.get(SourceTelemetryMinute, (source_id, bucket))
        if row is None:
            self.session.add(SourceTelemetryMinute(source_id=source_id, bucket=bucket,
                                                   values=values))
        else:
            row.values = values

    def add_minute_results(self, source_id: UUID, bucket: datetime,
                           delta: dict, by_rule: dict) -> None:
        row = self.session.get(SourceTelemetryMinute, (source_id, bucket))
        values = dict(row.values) if row is not None else {
            "measured_at": None,
            "pending": {"state": "unknown", "value": None,
                        "reason": "measurement_missing"},
            "processing": {"state": "known", "value": None,
                           "observed_at": bucket.isoformat(),
                           "reason": "result_time_only"},
            "storage": {"state": "unknown", "value": None,
                        "reason": "measurement_missing"},
            "history": {"applicability": "applicable", "code": "unconfirmed",
                        "reason": "measurement_missing"},
        }
        totals = dict(values.get("delta", {}))
        for status, count in delta.items():
            totals[status] = totals.get(status, 0) + count
        rules = {key: dict(value) for key, value in values.get("rule_delta", {}).items()}
        for rule, counts in by_rule.items():
            rule_counts = rules.setdefault(rule, {})
            for status, count in counts.items():
                rule_counts[status] = rule_counts.get(status, 0) + count
        values["delta"] = totals
        values["rule_delta"] = rules
        if row is None:
            self.session.add(SourceTelemetryMinute(source_id=source_id, bucket=bucket,
                                                   values=values))
        else:
            row.values = values

    def add_hour_results(self, source_id: UUID, bucket: datetime, delta: dict) -> None:
        row = self.session.get(SourceTelemetryHour, (source_id, bucket))
        values = dict(row.values) if row is not None else {
            "observed_minutes": 0, "missing_minutes": 60,
            "pending_end": {"state": "unknown", "value": None,
                            "reason": "measurement_missing"},
            "pending_max": None,
            "storage_end": {"state": "unknown", "value": None,
                            "reason": "measurement_missing"},
            "measured_at": None,
        }
        processed = dict(values.get("processed", {}))
        late = dict(values.get("late_processed", {}))
        for status, count in delta.items():
            processed[status] = processed.get(status, 0) + count
            late[status] = late.get(status, 0) + count
        values["processed"] = processed
        values["late_processed"] = late
        if row is None:
            self.session.add(SourceTelemetryHour(source_id=source_id, bucket=bucket,
                                                 values=values))
        else:
            row.values = values

    def rollup_hour(self, source_id: UUID, bucket: datetime) -> None:
        rows = list(self.session.scalars(select(SourceTelemetryMinute).where(
            SourceTelemetryMinute.source_id == source_id,
            SourceTelemetryMinute.bucket >= bucket,
            SourceTelemetryMinute.bucket < bucket + timedelta(hours=1)).order_by(
            SourceTelemetryMinute.bucket).limit(60)))
        if not rows:
            return
        values = [row.values for row in rows]
        previous = self.session.get(SourceTelemetryHour, (source_id, bucket))
        prior = previous.values if previous else {}
        late = dict(prior.get("late_processed", {}))
        observed = max(prior.get("observed_minutes", 0),
                       sum(value.get("measured_at") is not None for value in values))
        backlog_values = [value["pending"]["value"] for value in values
                          if value.get("pending", {}).get("state") == "known"]
        previous_max = prior.get("pending_max")
        if previous_max is not None:
            backlog_values.append(previous_max)
        measured = [value for value in values if value.get("measured_at") is not None]
        last_measured = measured[-1] if measured else {}
        prior_measured_at = prior.get("measured_at")
        # A late result can outlive the measured minute. Keep the hour's
        # measurement and both of its end values together until a newer sample.
        if prior_measured_at is not None and (
                not last_measured or last_measured["measured_at"] < prior_measured_at):
            last_measured = {
                "measured_at": prior_measured_at,
                "pending": prior.get("pending_end"),
                "storage": prior.get("storage_end"),
            }
        missing = {"state": "unknown", "value": None, "reason": "measurement_missing"}
        payload = {
            "observed_minutes": observed,
            "missing_minutes": 60 - observed,
            "pending_end": last_measured.get("pending") or missing,
            "pending_max": max(backlog_values) if backlog_values else None,
            "processed": {key: late.get(key, 0) + sum(
                          value.get("delta", {}).get(key, 0) for value in values)
                          for key in ("complete", "partial", "failed")},
            "late_processed": late,
            "storage_end": last_measured.get("storage") or missing,
            "measured_at": last_measured.get("measured_at"),
        }
        self.session.execute(insert(SourceTelemetryHour).values(
            source_id=source_id, bucket=bucket, values=payload).on_conflict_do_update(
            index_elements=[SourceTelemetryHour.source_id, SourceTelemetryHour.bucket],
            set_={"values": payload}))

    def prune(self, source_id: UUID, now: datetime) -> None:
        old_minutes = list(self.session.scalars(select(SourceTelemetryMinute).where(
            SourceTelemetryMinute.source_id == source_id,
            SourceTelemetryMinute.bucket < now - timedelta(days=7)).order_by(
            SourceTelemetryMinute.bucket).limit(128)))
        transferred: dict[datetime, dict[str, int]] = {}
        for row in old_minutes:
            hour = row.bucket.replace(minute=0, second=0, microsecond=0)
            counts = transferred.setdefault(hour, {})
            for status, amount in row.values.get("delta", {}).items():
                counts[status] = counts.get(status, 0) + amount
        for hour, counts in transferred.items():
            summary = self.session.get(SourceTelemetryHour, (source_id, hour))
            if summary is None:
                # A committed minute always has an hour rollup. Preserve its
                # result if a legacy or interrupted write broke that rule.
                self.add_hour_results(source_id, hour, counts)
                continue
            payload = dict(summary.values)
            late = dict(payload.get("late_processed", {}))
            for status, amount in counts.items():
                late[status] = late.get(status, 0) + amount
            payload["late_processed"] = late
            summary.values = payload
        if old_minutes:
            self.session.execute(delete(SourceTelemetryMinute).where(
                SourceTelemetryMinute.source_id == source_id,
                SourceTelemetryMinute.bucket.in_([row.bucket for row in old_minutes])))
        old_hours = list(self.session.scalars(select(SourceTelemetryHour.bucket).where(
            SourceTelemetryHour.source_id == source_id,
            SourceTelemetryHour.bucket < now - timedelta(days=90)).order_by(
            SourceTelemetryHour.bucket).limit(128)))
        if old_hours:
            self.session.execute(delete(SourceTelemetryHour).where(
                SourceTelemetryHour.source_id == source_id,
                SourceTelemetryHour.bucket.in_(old_hours)))

    def commit(self) -> None:
        self.session.commit()
