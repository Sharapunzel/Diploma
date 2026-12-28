"""Archive copy, selective read and recovery orchestration."""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable
from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import UUID, uuid4

from ...aggregation.event_time import MAX_MEMORY_BYTES
from ...core.errors import DomainError
from ...event_archive_types import MAX_FRAME_BYTES, MAX_PART_BYTES, ArchiveFileError, FrameInfo
from ...repositories.protocols.event_archive import EventArchiveRepository
from ..protocols.archive_files import ArchiveFileStorage

COPY_PAGE_LIMIT = 256
RELEASE_PAGE_LIMIT = 256
RELEASE_DEFAULT_LIMIT = 16
SEARCH_FRAME_LIMIT = 4096
SEARCH_SECONDS = 5.0
LOGGER = logging.getLogger(__name__)


def _utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _record(log, event_time: datetime | None) -> dict:
    stamp = _utc(event_time)
    return {
        "id": str(log.id),
        "source_identity": str(log.source_identity),
        "source_id": str(log.source_id) if log.source_id else None,
        "connection_id": str(log.connection_id) if log.connection_id else None,
        "normalizer_id": str(log.normalizer_id) if log.normalizer_id else None,
        "processed_record_id": str(log.processed_record_id) if log.processed_record_id else None,
        "normalizer_version": log.normalizer_version,
        "normalizer_name": log.normalizer_name,
        "source_name": log.source_name,
        "connection_name": log.connection_name,
        "kafka_topic": log.kafka_topic,
        "kafka_partition": log.kafka_partition,
        "kafka_offset": log.kafka_offset,
        "deduplication_key": log.deduplication_key,
        "normalization_status": log.normalization_status,
        "normalization_diagnostics": log.normalization_diagnostics,
        "fluent_bit_collected_at": log.fluent_bit_collected_at.isoformat(),
        "backend_received_at": log.backend_received_at.isoformat(),
        "backend_processed_at": log.backend_processed_at.isoformat(),
        "created_at": log.created_at.isoformat(),
        "event_time": stamp.isoformat() if stamp else None,
        "event_time_reason": log.event_time_reason,
        "raw": log.raw,
        "ecs_data": log.ecs_data,
    }


def _archived_log(record: dict):
    values = record.copy()
    for key in ("id", "source_identity", "source_id", "connection_id", "normalizer_id",
                "processed_record_id"):
        values[key] = UUID(values[key]) if values.get(key) else None
    for key in ("fluent_bit_collected_at", "backend_received_at", "backend_processed_at",
                "created_at", "event_time"):
        values[key] = datetime.fromisoformat(values[key]) if values.get(key) else None
    values["event_time_utc"] = values.pop("event_time")
    return SimpleNamespace(**values)


class EventArchiveServiceImpl:
    def __init__(self, repository: EventArchiveRepository, files: ArchiveFileStorage | None,
                 *, allow_release: bool = False, fault: Callable[[str], None] | None = None):
        self.repository = repository
        self.files = files
        self.allow_release = allow_release
        self.fault = fault or (lambda _: None)
        self.cleanup_cursor: UUID | None = None
        self.copy_cursor: UUID | None = None
        self.release_cursor: UUID | None = None
        self.index_cursor: UUID | None = None

    def _files(self, unavailable="archive_root_unavailable") -> ArchiveFileStorage:
        if self.files is None:
            raise DomainError(unavailable, "Archive storage is unavailable", 503)
        return self.files

    def generation(self, source_identity: UUID) -> int:
        return self.repository.generation(source_identity)

    def aggregate_generation(self, source_identity: UUID) -> int:
        # Even a catalog cache hit needs a configured archive for this source.
        self._files("archive_unavailable")
        return self.generation(source_identity)

    def coordinates_ready(self, source_identity: UUID) -> bool:
        return not self.repository.incomplete_coordinates(source_identity)

    def index_next_page(self) -> int:
        """Backfill coordinates of archive-only locators from verified frames."""
        source_identity = self.repository.missing_coordinate_source(self.index_cursor)
        if source_identity is None:
            return 0
        self.index_cursor = source_identity
        if not self.repository.try_lock(source_identity):
            return 0
        try:
            page = self.repository.missing_coordinate_page(source_identity, 256)
            if not page:
                return 0
            failed_id = page[0][0].event_id
            try:
                files = self._files()
                cache = {}
                updates = []
                for locator, part, frame in page:
                    failed_id = locator.event_id
                    key = part.id, frame.ordinal
                    if key not in cache:
                        info = FrameInfo(frame.ordinal, frame.file_offset, frame.compressed_bytes,
                                         frame.uncompressed_bytes, frame.event_count, frame.raw_sha256,
                                         frame.min_event_time, frame.max_event_time)
                        try:
                            records = files.read_frame(part.relative_path, part.id, info,
                                                       part.file_bytes, part.index_bytes)
                        except ArchiveFileError as error:
                            raise DomainError("archive_unavailable", "Archive data is unavailable", 503,
                                              {"reason": str(error)}) from error
                        by_id = {UUID(record["id"]): record for record in records}
                        if not self.repository.active_ids(part.id, frame.ordinal).issubset(by_id):
                            raise DomainError("archive_corrupt", "Archive data is inconsistent", 503)
                        cache[key] = by_id
                    record = cache[key].get(locator.event_id)
                    record_time = (_utc(datetime.fromisoformat(record["event_time"]))
                                   if record is not None and record.get("event_time") else None)
                    if (record is None or UUID(record["source_identity"]) != source_identity
                            or record_time != _utc(locator.event_time)):
                        raise DomainError("archive_corrupt", "Archive data is inconsistent", 503)
                    updates.append((locator, record))
                self.repository.update_coordinates(updates)
                return len(updates)
            except DomainError as error:
                reason = error.details.get("reason") if isinstance(error.details, dict) else None
                self.repository.record_coordinate_failure(
                    failed_id, f"coordinate_index:{error.code}:{reason or ''}")
                raise
        finally:
            self.repository.unlock(source_identity)

    def is_deleted(self, source_identity: UUID, event_id: UUID) -> bool:
        return self.repository.is_tombstoned(source_identity, event_id)

    def has_deleted_history(self, source_identity: UUID, start: datetime | None,
                            end: datetime | None) -> bool:
        return self.repository.has_deleted_history(source_identity, start, end)

    def archive_next_page(self, target_source_identity: UUID | None = None) -> int:
        files = self._files()
        cleanup_sources = ([target_source_identity] if target_source_identity else
                           self.repository.cleanup_sources(32, self.cleanup_cursor))
        for source_identity in cleanup_sources:
            self.cleanup_cursor = source_identity
            if self.repository.try_lock(source_identity):
                try:
                    try:
                        self._cleanup_orphans(files, source_identity)
                    except ArchiveFileError as error:
                        LOGGER.error("archive_cleanup_failed source=%s reason=%s", source_identity, error)
                        continue
                    for retired in self.repository.retired_parts(source_identity):
                        try:
                            files.remove_part(retired.relative_path, missing_ok=True)
                            self.repository.record_freed_file(retired.id)
                        except (ArchiveFileError, OSError):
                            continue
                finally:
                    self.repository.unlock(source_identity)
        copy_sources = ([target_source_identity] if target_source_identity else
                        self.repository.candidate_sources(32, self.copy_cursor))
        for source_identity in copy_sources:
            self.copy_cursor = source_identity
            if not self.repository.try_lock(source_identity):
                continue
            page = []
            try:
                try:
                    self._cleanup_orphans(files, source_identity)
                except ArchiveFileError as error:
                    LOGGER.error("archive_cleanup_failed source=%s reason=%s", source_identity, error)
                    continue
                page = self.repository.uncopied_page(source_identity, COPY_PAGE_LIMIT)
                if not page:
                    continue
                _, first_time = page[0]
                event_time = _utc(first_time)
                day = event_time.date() if event_time else None
                records = []
                part_bytes = 0
                for log, projected_time in page:
                    stamp = _utc(projected_time)
                    if (stamp.date() if stamp else None) == day:
                        record = _record(log, projected_time)
                        line_bytes = len(files.line_bytes(record))
                        if line_bytes > MAX_FRAME_BYTES:
                            self.repository.report_failure(log.id, "event_too_large")
                            return 0
                        next_bytes = part_bytes + line_bytes + (1 if records else 0)
                        if next_bytes > MAX_PART_BYTES:
                            break
                        records.append(record)
                        part_bytes = next_bytes
                records.sort(key=lambda row: (row["event_time"] or "", row["id"]))
                part = files.prepare(uuid4(), source_identity, day, records)
                self.fault("before_catalog_commit")
                try:
                    if self.repository.publish(part):
                        self.fault("after_catalog_commit")
                        return part.event_count
                except Exception:
                    # A lost commit response is resolved by the catalog on the next pass.
                    self.repository.session.rollback()
                    raise
                # A confirmed rejected selection cannot become visible; remove only our file.
                if part.relative_path not in self.repository.known_paths(source_identity):
                    files.remove_part(part.relative_path)
                return 0
            finally:
                self.repository.unlock(source_identity)
        return 0

    def _cleanup_orphans(self, files: ArchiveFileStorage, source_identity: UUID) -> None:
        files.cleanup_orphans(source_identity, self.repository.known_paths(source_identity))

    def search(self, source_identity: UUID, filters: list, start: datetime | None,
               end: datetime | None, *, snapshot_boundary: datetime,
               byte_budget: int = 16 * 1024 * 1024,
               after: tuple[datetime, UUID] | None = None,
               sort: str = "desc", limit: int = 101,
               hot_boundary: tuple[datetime, UUID] | None = None) -> list[tuple]:
        try:
            with self.repository.read_lock(source_identity):
                return self._search_page_locked(source_identity, filters, start, end,
                                                snapshot_boundary=snapshot_boundary,
                                                byte_budget=byte_budget, after=after,
                                                sort=sort, limit=limit, hot_boundary=hot_boundary)
        except RuntimeError as error:
            if str(error) == "archive_busy":
                raise DomainError("archive_busy", "Archive is busy", 503) from error
            raise

    def _search_page_locked(self, source_identity, filters, start, end, *, snapshot_boundary,
                            byte_budget, after, sort, limit, hot_boundary):
        files = self.files
        scanned_after = after
        started = time.monotonic()
        raw_bytes = 0
        cache = {}
        result = []
        page_size = 16
        while len(result) < limit:
            candidates = self.repository.search_candidates(
                source_identity, start, end, scanned_after, sort, snapshot_boundary, page_size)
            if hot_boundary is not None:
                # Candidates are ordered by the same strict pair as the cursor.
                # Once the spare hot row wins, even an archive filter match
                # cannot change this page or its continuation.
                candidates = [row for row in candidates
                              if ((row[0].event_time, row[0].event_id) > hot_boundary
                                  if sort == "desc" else
                                  (row[0].event_time, row[0].event_id) < hot_boundary)]
            if not candidates:
                break
            batch = []
            for locator, part, frame in candidates:
                if time.monotonic() - started > SEARCH_SECONDS:
                    raise DomainError("archive_query_budget_exceeded", "Archive query is too broad", 503)
                key = (part.id, frame.ordinal)
                if key not in cache:
                    if files is None:
                        files = self._files()
                    raw_bytes += frame.uncompressed_bytes
                    if raw_bytes > byte_budget or len(cache) >= SEARCH_FRAME_LIMIT:
                        raise DomainError("archive_query_budget_exceeded", "Archive query is too broad", 503)
                    info = FrameInfo(frame.ordinal, frame.file_offset, frame.compressed_bytes,
                                     frame.uncompressed_bytes, frame.event_count, frame.raw_sha256,
                                     frame.min_event_time, frame.max_event_time)
                    try:
                        records = files.read_frame(part.relative_path, part.id, info,
                                                   part.file_bytes, part.index_bytes)
                    except ArchiveFileError as error:
                        raise DomainError("archive_unavailable", "Archive data is unavailable", 503,
                                          {"reason": str(error)}) from error
                    active = self.repository.active_ids(part.id, frame.ordinal)
                    by_id = {UUID(row["id"]): row for row in records}
                    if not active.issubset(by_id):
                        raise DomainError("archive_corrupt", "Archive data is inconsistent", 503)
                    cache[key] = by_id
                record = cache[key].get(locator.event_id)
                if (record is None or record.get("event_time") is None
                        or UUID(record["source_identity"]) != source_identity
                        or _utc(datetime.fromisoformat(record["event_time"])) != _utc(locator.event_time)):
                    raise DomainError("archive_corrupt", "Archive data is inconsistent", 503)
                batch.append((locator, record))
            matches = self.repository.matching_ids([record for _, record in batch], filters)
            for locator, record in batch:
                scanned_after = (locator.event_time, locator.event_id)
                if locator.event_id in matches:
                    result.append((locator.event_id, locator.event_time, record["ecs_data"],
                                   record["normalization_status"]))
                    if len(result) >= limit:
                        break
            if len(candidates) < page_size:
                break
        return result

    def records(self, source_identity: UUID, start: datetime | None,
                end: datetime | None, *, snapshot_boundary: datetime,
                byte_budget: int = 16 * 1024 * 1024,
                include_invalid: bool = False) -> list[dict]:
        """Return verified archive records for a bounded ECS-time selection."""
        try:
            with self.repository.read_lock(source_identity):
                return self._records_locked(source_identity, start, end,
                                            snapshot_boundary=snapshot_boundary,
                                            byte_budget=byte_budget,
                                            include_invalid=include_invalid)
        except RuntimeError as error:
            if str(error) == "archive_busy":
                raise DomainError("archive_busy", "Archive is busy", 503) from error
            raise

    def _records_locked(self, source_identity: UUID, start: datetime | None,
                        end: datetime | None, *, snapshot_boundary: datetime,
                        byte_budget: int, include_invalid: bool) -> list[dict]:
        frame_rows = self.repository.frames(source_identity, start, end,
                                            include_invalid=include_invalid)
        if len(frame_rows) > SEARCH_FRAME_LIMIT:
            raise DomainError("archive_query_budget_exceeded", "Archive query is too broad", 503)
        if not frame_rows:
            return []
        files = self._files()
        started = time.monotonic()
        raw_bytes = 0
        result = []
        seen: set[UUID] = set()
        for part, frame in frame_rows:
            raw_bytes += frame.uncompressed_bytes
            if raw_bytes > byte_budget or time.monotonic() - started > SEARCH_SECONDS:
                raise DomainError("archive_query_budget_exceeded", "Archive query is too broad", 503)
            info = FrameInfo(frame.ordinal, frame.file_offset, frame.compressed_bytes,
                             frame.uncompressed_bytes, frame.event_count, frame.raw_sha256,
                             frame.min_event_time, frame.max_event_time)
            try:
                records = files.read_frame(part.relative_path, part.id, info, part.file_bytes,
                                           part.index_bytes)
            except ArchiveFileError as error:
                raise DomainError("archive_unavailable", "Archive data is unavailable", 503,
                                  {"reason": str(error)}) from error
            active_ids = self.repository.active_ids(part.id, frame.ordinal)
            if not active_ids.issubset({UUID(row["id"]) for row in records}):
                raise DomainError("archive_corrupt", "Archive data is inconsistent", 503)
            for record in records:
                identity = UUID(record["id"])
                if identity not in active_ids or identity in seen:
                    continue
                if UUID(record["source_identity"]) != source_identity:
                    raise DomainError("archive_corrupt", "Archive data is inconsistent", 503)
                seen.add(identity)
                timestamp = datetime.fromisoformat(record["event_time"]) if record["event_time"] else None
                if ((timestamp is None and not include_invalid)
                        or (timestamp is not None and start is not None and timestamp < start)
                        or (timestamp is not None and end is not None and timestamp >= end)
                        or datetime.fromisoformat(record["created_at"]) > snapshot_boundary):
                    continue
                result.append(record)
        return result

    def aggregate_records(self, source_identity: UUID, start: datetime | None,
                          end: datetime | None, *, snapshot_boundary: datetime,
                          include_invalid: bool = False, budget=None) -> list[dict]:
        # Legacy consumers (including overlap warmup) retain their selection cap.
        result = []
        projected_bytes = 0
        for page in self.aggregate_pages(source_identity, start, end,
                snapshot_boundary=snapshot_boundary, include_invalid=include_invalid, budget=budget):
            for projected in page:
                projected_bytes += len(json.dumps(projected, separators=(",", ":"),
                                                  ensure_ascii=False).encode("utf-8"))
                if projected_bytes > MAX_MEMORY_BYTES // 2:
                    raise DomainError("archive_query_budget_exceeded",
                                      "Aggregate archive selection is too broad", 503)
                result.append(projected)
        return result

    def aggregate_pages(self, source_identity, start, end, *, snapshot_boundary,
                        include_invalid=False, budget=None, after_event=None):
        """One verified frame at a time. Active event locators have a unique event_id."""
        try:
            with self.repository.read_lock(source_identity):
                yield from self._aggregate_records_locked(source_identity, start, end,
                    snapshot_boundary=snapshot_boundary, include_invalid=include_invalid,
                    budget=budget, after_event=after_event)
        except RuntimeError as error:
            if str(error) == "archive_busy":
                raise DomainError("archive_busy", "Archive is busy", 503) from error
            raise

    def _aggregate_records_locked(self, source_identity, start, end, *,
                                  snapshot_boundary, include_invalid, budget, after_event):
        files = None
        after = None

        if after_event is not None:
            # Seek directly to the checkpoint frame. Reverify that one frame,
            # including any records after the cursor in the same frame.
            location = self.repository.locator(source_identity, after_event)
            if location is None:
                raise DomainError("archive_corrupt", "Archive checkpoint is missing", 503)
            event, _, _ = location
            after = event.part_id, event.frame_ordinal - 1

        chunk_bytes = 0
        chunk_frames = 0
        chunk_started = time.monotonic()
        fields = ("id", "source_id", "connection_id", "processed_record_id",
                  "kafka_topic", "kafka_partition", "kafka_offset", "event_time_reason",
                  "backend_processed_at", "normalization_diagnostics", "ecs_data")
        while True:
            if budget is not None:
                budget.check()
            page = self.repository.frame_page(source_identity, start, end, after, 256,
                                              include_invalid=include_invalid)
            if not page:
                break
            if files is None:
                files = self._files("archive_unavailable")
            for part, frame in page:
                if budget is not None:
                    budget.check()
                elapsed = time.monotonic() - chunk_started
                if (chunk_bytes + frame.uncompressed_bytes > 16 * 1024 * 1024
                        or chunk_frames >= SEARCH_FRAME_LIMIT or elapsed > SEARCH_SECONDS):
                    chunk_bytes = 0
                    chunk_frames = 0
                    chunk_started = time.monotonic()
                if frame.uncompressed_bytes > 16 * 1024 * 1024:
                    raise DomainError("archive_query_budget_exceeded", "Archive frame is too broad", 503)
                info = FrameInfo(frame.ordinal, frame.file_offset, frame.compressed_bytes,
                                 frame.uncompressed_bytes, frame.event_count, frame.raw_sha256,
                                 frame.min_event_time, frame.max_event_time)
                try:
                    records = files.read_frame(part.relative_path, part.id, info,
                                               part.file_bytes, part.index_bytes)
                except ArchiveFileError as error:
                    raise DomainError("archive_unavailable", "Archive data is unavailable", 503,
                                      {"reason": str(error)}) from error
                chunk_bytes += frame.uncompressed_bytes
                chunk_frames += 1
                if time.monotonic() - chunk_started > SEARCH_SECONDS:
                    raise DomainError("archive_query_budget_exceeded", "Archive query is too broad", 503)
                active_ids = self.repository.active_ids(part.id, frame.ordinal)
                if not active_ids.issubset({UUID(row["id"]) for row in records}):
                    raise DomainError("archive_corrupt", "Archive data is inconsistent", 503)
                result = []
                for record in records:
                    identity = UUID(record["id"])
                    if identity not in active_ids:
                        continue
                    if UUID(record["source_identity"]) != source_identity:
                        raise DomainError("archive_corrupt", "Archive data is inconsistent", 503)
                    active_ids.remove(identity)
                    if after_event is not None:
                        if identity == after_event:
                            after_event = None
                        continue
                    timestamp = datetime.fromisoformat(record["event_time"]) if record["event_time"] else None
                    if ((timestamp is None and not include_invalid)
                            or (timestamp is not None and start is not None and timestamp < start)
                            or (timestamp is not None and end is not None and timestamp >= end)
                            or datetime.fromisoformat(record["created_at"]) > snapshot_boundary):
                        continue
                    projected = {field: record[field] for field in fields}
                    projected["event_time"] = record["event_time"]
                    result.append(projected)
                if after_event is not None:
                    raise DomainError("archive_corrupt", "Archive checkpoint is inconsistent", 503)
                if result:
                    yield result
                after = part.id, frame.ordinal
            if len(page) < 256:
                break

    def get(self, source_identity: UUID, event_id: UUID):
        try:
            with self.repository.read_lock(source_identity):
                return self._get_locked(source_identity, event_id)
        except RuntimeError as error:
            if str(error) == "archive_busy":
                raise DomainError("archive_busy", "Archive is busy", 503) from error
            raise

    def _get_locked(self, source_identity: UUID, event_id: UUID):
        if self.repository.is_tombstoned(source_identity, event_id):
            raise DomainError("event_deleted", "Event was deleted", 410)
        locator = self.repository.locator(source_identity, event_id)
        if locator is None:
            return None
        _, part, frame = locator
        files = self._files()
        info = FrameInfo(frame.ordinal, frame.file_offset, frame.compressed_bytes,
                         frame.uncompressed_bytes, frame.event_count, frame.raw_sha256,
                         frame.min_event_time, frame.max_event_time)
        try:
            records = files.read_frame(part.relative_path, part.id, info, part.file_bytes,
                                       part.index_bytes)
        except ArchiveFileError as error:
            raise DomainError("archive_unavailable", "Archive data is unavailable", 503,
                              {"reason": str(error)}) from error
        matches = [row for row in records if row.get("id") == str(event_id)]
        if len(matches) != 1 or matches[0].get("source_identity") != str(source_identity):
            raise DomainError("archive_corrupt", "Archive data is inconsistent", 503)
        return _archived_log(matches[0])

    def search_processing(self, request, filters: list, after, snapshot_boundary,
                          limit: int) -> list[tuple]:
        """Legacy processing-time search over archived records, bounded explicitly."""
        started = time.monotonic()
        result = []
        raw_bytes = 0
        cache = {}
        sources = self.repository.archive_sources()
        if request.source_ids is not None:
            sources = [source for source in sources if source in request.source_ids]
        for source_identity in sources:
            if self.repository.incomplete_coordinates(source_identity):
                raise DomainError("archive_index_incomplete", "Archive coordinates are unavailable", 503)
            try:
                with self.repository.read_lock(source_identity):
                    scanned_after = after
                    source_results = 0
                    while source_results < limit:
                        if time.monotonic() - started > SEARCH_SECONDS:
                            raise DomainError("archive_query_budget_exceeded", "Archive query is too broad", 503)
                        page = self.repository.processing_candidates(
                            source_identity, request, scanned_after, snapshot_boundary, 16)
                        if not page:
                            break
                        candidates = []
                        for locator, part, frame in page:
                            if time.monotonic() - started > SEARCH_SECONDS:
                                raise DomainError("archive_query_budget_exceeded", "Archive query is too broad", 503)
                            key = part.id, frame.ordinal
                            if key not in cache:
                                raw_bytes += frame.uncompressed_bytes
                                if raw_bytes > 16 * 1024 * 1024 or len(cache) >= SEARCH_FRAME_LIMIT:
                                    raise DomainError("archive_query_budget_exceeded", "Archive query is too broad", 503)
                                info = FrameInfo(frame.ordinal, frame.file_offset,
                                                 frame.compressed_bytes, frame.uncompressed_bytes,
                                                 frame.event_count, frame.raw_sha256,
                                                 frame.min_event_time, frame.max_event_time)
                                try:
                                    rows = self._files().read_frame(part.relative_path, part.id, info,
                                                                    part.file_bytes, part.index_bytes)
                                except ArchiveFileError as error:
                                    raise DomainError("archive_unavailable", "Archive data is unavailable", 503,
                                                      {"reason": str(error)}) from error
                                active = self.repository.active_ids(part.id, frame.ordinal)
                                by_id = {UUID(row["id"]): row for row in rows}
                                if not active.issubset(by_id):
                                    raise DomainError("archive_corrupt", "Archive data is inconsistent", 503)
                                cache[key] = by_id
                            record = cache[key].get(locator.event_id)
                            if (record is None or UUID(record["source_identity"]) != source_identity
                                    or datetime.fromisoformat(record["backend_processed_at"])
                                       != locator.backend_processed_at):
                                raise DomainError("archive_corrupt", "Archive data is inconsistent", 503)
                            scanned_after = locator.backend_processed_at, locator.event_id
                            if (request.raw_query is None or
                                    request.raw_query.casefold() in record["raw"].casefold()):
                                candidates.append(record)
                        matched = self.repository.matching_legacy_ids(candidates, filters) if candidates else set()
                        for record in candidates:
                            if UUID(record["id"]) not in matched:
                                continue
                            log = _archived_log(record)
                            ecs = record["ecs_data"].get("ecs")
                            version = str(ecs["version"]) if isinstance(ecs, dict) and isinstance(
                                ecs.get("version"), (str, int, float)) else None
                            result.append((log, log.raw[:500], version))
                            source_results += 1
                            if source_results >= limit:
                                break
                        if len(page) < 16:
                            break
            except RuntimeError as error:
                if str(error) == "archive_busy":
                    raise DomainError("archive_busy", "Archive is busy", 503) from error
                raise
        result.sort(key=lambda row: (row[0].backend_processed_at, row[0].id), reverse=True)
        return result[:limit]

    def release_next_page(self) -> int:
        if not self.allow_release:
            return 0
        for source_identity in self.repository.release_sources(32, self.release_cursor):
            self.release_cursor = source_identity
            try:
                released = self.release_hot(source_identity, RELEASE_PAGE_LIMIT)
                if released:
                    return released
            except DomainError as error:
                LOGGER.warning("archive_release_waiting source=%s reason=%s details=%s",
                               source_identity, error.code, error.details)
        return 0

    def release_hot(self, source_identity: UUID, limit: int = RELEASE_DEFAULT_LIMIT) -> int:
        """Release only catalogued, verified rows outside active calculations."""
        if not self.allow_release:
            raise DomainError("archive_release_disabled", "Archive release is disabled", 403)
        if not 1 <= limit <= RELEASE_PAGE_LIMIT:
            raise DomainError("archive_release_limit_invalid", "Invalid release limit", 422)
        if not self.repository.try_lock(source_identity):
            raise DomainError("archive_busy", "Archive is busy", 503)
        try:
            ids = self.repository.release_candidates(source_identity, limit)
            if not ids:
                blocked_ids = self.repository.release_candidates(
                    source_identity, 1, exclude_blocked=False)
                if blocked_ids:
                    blocker = self.repository.blocking_aggregate_for_events(
                        source_identity, blocked_ids)
                    if blocker is not None:
                        raise DomainError("archive_release_blocked",
                                          "Aggregate calculation is active", 409,
                                          {"aggregate_id": str(blocker)})
                return 0
            blocker = self.repository.blocking_aggregate_for_events(source_identity, ids)
            if blocker is not None:
                raise DomainError("archive_release_blocked", "Aggregate calculation is active", 409,
                                  {"aggregate_id": str(blocker)})
            files = self._files()
            part_ids = self.repository.affected_parts(ids)
            verified: set[UUID] = set()
            for part in part_ids:
                frames = self.repository.frames_for_part(part.id)
                info = tuple(FrameInfo(frame.ordinal, frame.file_offset,
                                       frame.compressed_bytes, frame.uncompressed_bytes,
                                       frame.event_count, frame.raw_sha256,
                                       frame.min_event_time, frame.max_event_time)
                             for frame in frames)
                try:
                    files.verify_part(part.relative_path, part.id, info,
                                      part.file_sha256, part.file_bytes)
                    for frame in info:
                        verified.update(UUID(row["id"]) for row in files.read_frame(
                            part.relative_path, part.id, frame, part.file_bytes,
                            part.index_bytes))
                except (OSError, ArchiveFileError) as error:
                    raise DomainError("archive_unavailable", "Archive data is unavailable", 503,
                                      {"reason": str(error)}) from error
            if not set(ids) <= verified:
                raise DomainError("archive_corrupt", "Archive data is inconsistent", 503)
            try:
                return self.repository.delete_hot_confirmed(source_identity, ids)
            except ValueError as error:
                self.repository.session.rollback()
                raise DomainError("archive_release_blocked", "Archive release was blocked", 409,
                                  {"reason": str(error)}) from error
        finally:
            self.repository.unlock(source_identity)
