"""Exact, recoverable ECS event deletion through the archive worker."""

from __future__ import annotations

import hashlib
from dataclasses import replace
from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy.exc import DBAPIError

from ...core.errors import DomainError
from ...event_archive_types import ArchiveFileError, FrameInfo
from ...repositories.protocols.event_archive import EventArchiveRepository
from ..protocols.archive_files import ArchiveFileStorage
from ..protocols.event_archive_deletion import ArchiveDeletionPreview, ArchiveDeletionResult

MAX_SELECTED_EVENTS = 100000


def _fingerprint(source_identity: UUID, start: datetime, end: datetime, selected: list[tuple]) -> str:
    digest = hashlib.sha256()
    digest.update(f"{source_identity}|{start.astimezone(UTC).isoformat()}|"
                  f"{end.astimezone(UTC).isoformat()}|".encode())
    for event_id, event_time, hot_bytes, archive_bytes, part_id in selected:
        digest.update(event_id.bytes)
        digest.update(event_time.astimezone(UTC).isoformat().encode())
        digest.update(f"|{hot_bytes}|{archive_bytes}|{part_id}|".encode())
    return digest.hexdigest()


def _validate_range(start: datetime, end: datetime) -> None:
    if (start.tzinfo is None or start.utcoffset() is None or end.tzinfo is None
            or end.utcoffset() is None or end <= start):
        raise DomainError("archive_deletion_range_invalid", "Invalid event time range", 422)


def _result(operation) -> ArchiveDeletionResult:
    return ArchiveDeletionResult(operation.id, operation.status, operation.selected_count,
                                 operation.deleted_hot_count, operation.freed_file_bytes,
                                 operation.failure_code, operation.source_identity)


class EventArchiveDeletionServiceImpl:
    def __init__(self, repository: EventArchiveRepository, files: ArchiveFileStorage | None):
        self.repository = repository
        self.files = files

    def _reported_result(self, operation) -> ArchiveDeletionResult:
        result = _result(operation)
        if operation.status == "completed" and any(
                part.retired_by_operation_id == operation.id
                for part in self.repository.retired_parts(operation.source_identity)):
            return replace(result, status="cleanup_pending")
        return result

    def status(self, actor_id: UUID, idempotency_key: str) -> ArchiveDeletionResult | None:
        operation = self.repository.operation_by_key(actor_id, idempotency_key)
        return self._reported_result(operation) if operation else None

    def status_by_id(self, source_identity: UUID, operation_id: UUID) -> ArchiveDeletionResult:
        operation = self.repository.operation(operation_id)
        if operation is None or operation.source_identity != source_identity:
            raise DomainError("archive_deletion_missing", "Operation not found", 404)
        return self._reported_result(operation)

    def enqueue_single(self, actor_id: UUID, source_identity: UUID,
                       event_id: UUID) -> ArchiveDeletionResult:
        existing = self.repository.operation_by_single_event(event_id)
        if existing is not None and existing.source_identity != source_identity:
            raise DomainError("event_not_found", "Event not found", 404)
        if not self.repository.try_lock(source_identity):
            raise DomainError("archive_busy", "Archive is busy", 503)
        try:
            existing = self.repository.operation_by_single_event(event_id)
            if existing is not None:
                if existing.status == "failed":
                    self.repository.reopen_failed_deletion(existing.id)
                return self._reported_result(self.repository.operation(existing.id))
            self.repository.begin_consistent_confirmation()
            selected = self.repository.single_selection(source_identity, event_id)
            if selected is None:
                raise DomainError("event_not_found", "Event not found", 404)
            blocker = self.repository.blocking_aggregate_for_events(source_identity, [event_id])
            if blocker is not None:
                raise DomainError("archive_deletion_blocked", "Aggregate calculation is active",
                                  409, {"aggregate_id": str(blocker)})
            operation_id = uuid4()
            fingerprint = hashlib.sha256(f"single:{source_identity}:{event_id}".encode()).hexdigest()
            self.repository.begin_deletion(operation_id, actor_id, f"single:{event_id}",
                source_identity, datetime.min.replace(tzinfo=UTC),
                datetime.max.replace(tzinfo=UTC), fingerprint, [selected])
            return self._reported_result(self.repository.operation(operation_id))
        finally:
            self.repository.unlock(source_identity)

    def preview(self, source_identity: UUID, start: datetime,
                end: datetime) -> ArchiveDeletionPreview:
        _validate_range(start, end)
        if not self.repository.own_source(source_identity):
            raise DomainError("source_not_found", "Own source not found", 404)
        try:
            with self.repository.read_lock(source_identity):
                selected = self.repository.selection(source_identity, start, end)
                if len(selected) > MAX_SELECTED_EVENTS:
                    raise DomainError("archive_deletion_too_large", "Select a smaller range", 422)
                touched = self.repository.affected_parts([item[0] for item in selected])
                selected_ids = {item[0] for item in selected}
                fully_removed = sum(part.file_bytes for part in touched
                                    if self.repository.part_ids(part.id) <= selected_ids)
        except RuntimeError as error:
            if str(error) == "archive_busy":
                raise DomainError("archive_busy", "Archive is busy", 503) from error
            raise
        times = [item[1] for item in selected]
        return ArchiveDeletionPreview(
            source_identity, start, end, _fingerprint(source_identity, start, end, selected),
            len(selected), sum(item[2] > 0 for item in selected),
            sum(item[2] == 0 and item[3] > 0 for item in selected),
            sum(item[2] > 0 and item[3] > 0 for item in selected),
            sum(item[2] for item in selected), sum(item[3] for item in selected),
            len(touched), min(times) if times else None, max(times) if times else None,
            fully_removed,
        )

    def confirm(self, actor_id: UUID, idempotency_key: str,
                preview: ArchiveDeletionPreview, *, defer: bool = False) -> ArchiveDeletionResult:
        if not 1 <= len(idempotency_key) <= 128:
            raise DomainError("archive_deletion_key_invalid", "Invalid operation key", 422)
        _validate_range(preview.event_from, preview.event_to)
        existing = self.repository.operation_by_key(actor_id, idempotency_key)
        if existing is not None and (
                existing.source_identity != preview.source_identity
                or existing.event_from != preview.event_from
                or existing.event_to != preview.event_to
                or existing.selection_sha256 != preview.selection_sha256):
            raise DomainError("archive_deletion_key_conflict", "Operation key was used", 409)
        if not self.repository.try_lock(preview.source_identity):
            raise DomainError("archive_busy", "Archive is busy", 503)
        try:
            self.repository.begin_consistent_confirmation()
            existing = self.repository.operation_by_key(actor_id, idempotency_key)
            if existing is None:
                if not self.repository.own_source(preview.source_identity):
                    raise DomainError("source_not_found", "Own source not found", 404)
                selected = self.repository.selection(preview.source_identity,
                                                     preview.event_from, preview.event_to)
                if len(selected) > MAX_SELECTED_EVENTS:
                    raise DomainError("archive_deletion_too_large", "Select a smaller range", 422)
                if _fingerprint(preview.source_identity, preview.event_from,
                                preview.event_to, selected) != preview.selection_sha256:
                    raise DomainError("archive_deletion_preview_stale", "Preview changed", 409)
                blocker = self.repository.blocking_aggregate(preview.source_identity,
                                                              preview.event_from, preview.event_to)
                if blocker is not None:
                    raise DomainError("archive_deletion_blocked", "Aggregate calculation is active", 409,
                                      {"aggregate_id": str(blocker)})
                operation_id = uuid4()
                self.repository.begin_deletion(operation_id, actor_id, idempotency_key,
                                               preview.source_identity, preview.event_from,
                                               preview.event_to, preview.selection_sha256,
                                               selected)
            else:
                operation_id = existing.id
                if existing.status == "failed":
                    self.repository.reopen_failed_deletion(operation_id)
            return (self._reported_result(self.repository.operation(operation_id)) if defer
                    else self._finish_locked(operation_id))
        except DBAPIError as error:
            self.repository.session.rollback()
            if getattr(error.orig, "sqlstate", None) == "40001":
                raise DomainError("archive_deletion_preview_stale", "Preview changed", 409) from error
            raise
        finally:
            self.repository.unlock(preview.source_identity)

    def finish_next(self) -> ArchiveDeletionResult | None:
        for operation_id, source_identity in self.repository.pending_operations():
            if not self.repository.try_lock(source_identity):
                continue
            try:
                return self._finish_locked(operation_id)
            finally:
                self.repository.unlock(source_identity)
        return None

    def _finish_locked(self, operation_id: UUID) -> ArchiveDeletionResult:
        if self.files is None:
            raise DomainError("archive_root_unavailable", "Archive storage is unavailable", 503)
        operation = self.repository.operation(operation_id)
        if operation is None:
            raise DomainError("archive_deletion_missing", "Operation not found", 404)
        if operation.status == "completed":
            self._cleanup_retired(operation.source_identity)
            return _result(operation)
        if operation.status == "failed":
            return _result(operation)
        members = self.repository.operation_members(operation_id)
        selected_ids = {member.event_id for member in members}
        parts = self.repository.affected_parts(list(selected_ids))
        replacements = []
        try:
            for part in parts:
                records = []
                active = self.repository.part_ids(part.id)
                for frame in self.repository.frames_for_part(part.id):
                    info = FrameInfo(frame.ordinal, frame.file_offset, frame.compressed_bytes,
                                     frame.uncompressed_bytes, frame.event_count,
                                     frame.raw_sha256, frame.min_event_time, frame.max_event_time)
                    for record in self.files.read_frame(part.relative_path, part.id, info,
                                                        part.file_bytes, part.index_bytes):
                        identity = UUID(record["id"])
                        if identity in active and identity not in selected_ids:
                            records.append(record)
                if {UUID(record["id"]) for record in records} != active - selected_ids:
                    raise ArchiveFileError("archive_part_inconsistent")
                records.sort(key=lambda item: (item["event_time"] or "", item["id"]))
                replacement = self.files.prepare(uuid4(), part.source_identity,
                                                 part.event_day, records) if records else None
                replacements.append((part, replacement))
            self.repository.complete_deletion(operation_id, replacements)
        except (ArchiveFileError, ValueError) as error:
            self.repository.session.rollback()
            self.repository.fail_deletion(operation_id, str(error))
            self._remove_unpublished(replacements)
            raise DomainError("archive_deletion_failed", "Archive deletion failed", 503,
                              {"reason": str(error)}) from error
        except Exception:
            # The commit outcome may be unknown. A retry reads durable operation state.
            self.repository.session.rollback()
            raise
        self._cleanup_retired(operation.source_identity)
        return _result(self.repository.operation(operation_id))

    def _remove_unpublished(self, replacements: list[tuple]) -> None:
        known = self.repository.known_paths(replacements[0][0].source_identity) if replacements else set()
        for _, replacement in replacements:
            if replacement and replacement.relative_path not in known:
                self.files.remove_part(replacement.relative_path, missing_ok=True)

    def _cleanup_retired(self, source_identity: UUID) -> None:
        pending = False
        for part in self.repository.retired_parts(source_identity):
            try:
                self.files.remove_part(part.relative_path, missing_ok=True)
                self.repository.record_freed_file(part.id)
            except (OSError, ArchiveFileError):
                # The completed operation stays durable and cleanup can be retried.
                pending = True
        if pending:
            raise DomainError("archive_deletion_cleanup_pending", "Archive file cleanup is pending", 503)
