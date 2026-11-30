from __future__ import annotations

import ipaddress
import logging
import math
from datetime import datetime
from uuid import UUID

from ...core.errors import DomainError
from ...ecs import EcsCatalog, ValidatedEcsFilter
from ...repositories.protocols import UnitOfWork
from ...repositories.protocols.parsed_logs import ParsedLogRepository
from ...schemas.parsed_logs import (
    EcsFieldDTO,
    EcsFieldPage,
    EcsSchemaDTO,
    ParsedLogBulkDeleteRequest,
    ParsedLogBulkDeleteResponse,
    ParsedLogDetail,
    ParsedLogSearchRequest,
    ParsedLogSearchResponse,
    ParsedLogSummary,
)

LOGGER = logging.getLogger("app.parsed_logs")
from ...services.protocols.parsed_logs import CursorCodec


class EcsCatalogServiceImpl:
    def __init__(self, catalog: EcsCatalog):
        self.catalog = catalog

    def schema(self) -> EcsSchemaDTO:
        return EcsSchemaDTO(
            version=self.catalog.version,
            field_count=len(self.catalog.fields),
            upstream=self.catalog.provenance.upstream,
            tag=self.catalog.provenance.tag,
            source_file=self.catalog.provenance.source_file,
            retrieved_on=self.catalog.provenance.retrieved_on,
            sha256=self.catalog.provenance.sha256,
        )

    def fields(
        self, query: str | None, field_type: str | None, level: str | None,
        filterable: bool | None, limit: int, offset: int,
        mappable: bool | None = None,
    ) -> EcsFieldPage:
        fields, total = self.catalog.list_fields(
            query, field_type, level, filterable, limit, offset, mappable
        )
        return EcsFieldPage(
            items=[EcsFieldDTO.from_field(field) for field in fields],
            total=total, limit=limit, offset=offset,
        )

    def field(self, field_name: str) -> EcsFieldDTO:
        field = self.catalog.get(field_name)
        if field is None:
            raise DomainError("ecs_field_not_found", "ECS field not found", 404)
        return EcsFieldDTO.from_field(field)


class ParsedLogServiceImpl:
    def __init__(
        self,
        repository: ParsedLogRepository,
        unit_of_work: UnitOfWork,
        catalog: EcsCatalog,
        cursor_codec: CursorCodec,
        archive=None,
        archive_reader=None,
        archive_deletion=None,
    ):
        self.repository = repository
        self.unit_of_work = unit_of_work
        self.catalog = catalog
        self.cursor_codec = cursor_codec
        self.archive = archive
        self.archive_reader = archive_reader
        self.archive_deletion = archive_deletion

    def search(self, request: ParsedLogSearchRequest) -> ParsedLogSearchResponse:
        filters: list[ValidatedEcsFilter] = []
        for index, item in enumerate(request.ecs_filters):
            field = self.catalog.get(item.field)
            if field is None:
                raise DomainError(
                    "ecs_filter_invalid", "ECS filter field is unknown", 422,
                    {"index": index, "field": item.field, "reason": "unknown_field"},
                )
            if not field.filterable or item.operator not in field.operators:
                raise DomainError(
                    "ecs_filter_invalid", "ECS filter is not supported", 422,
                    {
                        "index": index, "field": item.field,
                        "reason": "non_filterable_field" if not field.filterable else "unsupported_operator",
                    },
                )
            try:
                value = self._validate_filter_value(field.type, item.operator, item.value)
            except DomainError as error:
                raise DomainError(
                    "ecs_filter_invalid", error.message, 422,
                    {"index": index, "field": item.field, "reason": "invalid_value_type"},
                ) from None
            filters.append(ValidatedEcsFilter(field, item.operator, value))

        try:
            cursor = self.cursor_codec.decode(request.cursor, request)
            snapshot_boundary = (
                cursor[2] if cursor is not None else self.repository.snapshot_boundary()
            )
            rows = self.repository.search(
                source_ids=request.source_ids,
                connection_ids=request.connection_ids,
                normalizer_ids=request.normalizer_ids,
                kafka_topics=request.kafka_topics,
                kafka_partitions=request.kafka_partitions,
                raw_query=request.raw_query,
                processed_from=request.processed_from,
                processed_to=request.processed_to,
                collected_from=request.collected_from,
                collected_to=request.collected_to,
                ecs_filters=filters,
                after=cursor[:2] if cursor is not None else None,
                snapshot_boundary=snapshot_boundary,
                limit=request.limit + 1,
            )
            if self.archive_reader is not None:
                archived = self.archive_reader.search_processing(
                    request, filters, cursor[:2] if cursor is not None else None,
                    snapshot_boundary, request.limit + 1,
                )
                combined = {row[0].id: row for row in archived}
                combined.update({row[0].id: row for row in rows})
                rows = sorted(combined.values(), key=lambda row: (
                    row[0].backend_processed_at, row[0].id), reverse=True)[:request.limit + 1]
        except DomainError:
            self.unit_of_work.rollback()
            raise
        except Exception as error:  # noqa: BLE001 -- rollback and sanitize adapter failures.
            self.unit_of_work.rollback()
            LOGGER.error(
                "parsed_log_search_failed",
                extra={"error_type": type(error).__name__},
            )
            raise DomainError("internal_error", "Internal server error", 500) from None
        has_more = len(rows) > request.limit
        rows = rows[:request.limit]
        summaries = [
            ParsedLogSummary.from_search_row(log, preview, version)
            for log, preview, version in rows
        ]
        next_cursor = None
        if has_more and rows:
            last_log = rows[-1][0]
            next_cursor = self.cursor_codec.encode(
                last_log.backend_processed_at, last_log.id, snapshot_boundary, request
            )
        return ParsedLogSearchResponse(
            items=summaries, has_more=has_more, next_cursor=next_cursor
        )

    @staticmethod
    def _validate_filter_value(field_type: str, operator: str, value: object) -> object:
        if operator in {"exists", "not_exists"}:
            return None
        valid = True
        if field_type in {"integer", "long", "short", "byte"}:
            valid = isinstance(value, int) and not isinstance(value, bool)
        elif field_type in {"float", "double", "scaled_float", "half_float", "unsigned_long"}:
            valid = (
                isinstance(value, (int, float))
                and not isinstance(value, bool)
                and (not isinstance(value, float) or math.isfinite(value))
            )
        elif field_type == "boolean":
            valid = isinstance(value, bool)
        elif field_type == "date":
            valid = isinstance(value, str)
            if valid:
                try:
                    parsed = datetime.fromisoformat(value)
                    valid = parsed.tzinfo is not None and parsed.utcoffset() is not None
                    if valid:
                        value = parsed
                except ValueError:
                    valid = False
        elif field_type == "ip":
            if isinstance(value, str):
                try:
                    value = str(ipaddress.ip_address(value))
                except ValueError:
                    valid = False
            else:
                valid = False
        elif field_type in {"keyword", "constant_keyword", "wildcard", "text", "match_only_text"}:
            valid = isinstance(value, str)
        if not valid:
            raise DomainError("ecs_filter_value_invalid", "ECS filter value has the wrong type", 422)
        return value

    def get(self, log_id: UUID) -> ParsedLogDetail:
        log = self.repository.find_by_id(log_id)
        if log is None and self.archive_reader is not None:
            source_id = self.archive_reader.repository.source_for_event(log_id)
            if source_id is not None:
                log = self.archive_reader.get(source_id, log_id)
        if log is None:
            raise DomainError("parsed_log_not_found", "Parsed log not found", 404)
        return ParsedLogDetail.from_model(log)

    def delete(self, log_id: UUID, actor_id: UUID | None = None):
        def queue(source_identity):
            if self.archive_deletion is None or actor_id is None:
                raise DomainError("archive_delete_requires_worker",
                                  "Archived event deletion requires archive cleanup", 409)
            return self.archive_deletion.enqueue_single(actor_id, source_identity, log_id)

        locked_source = None
        copied_during_lock = False
        source_identity = None
        try:
            log = self.repository.find_by_id(log_id)
            if log is None:
                if self.archive is not None:
                    source_identity = self.archive.source_for_event(log_id)
                    if source_identity is not None and (
                            self.archive.has_active_locator(log_id)
                            or self.archive.operation_by_single_event(log_id) is not None):
                        return queue(source_identity)
                raise DomainError("parsed_log_not_found", "Parsed log not found", 404)
            if self.archive is not None and log.source_identity is not None:
                source_identity = log.source_identity
                if (self.archive.locator(source_identity, log_id) is not None
                        or self.archive.operation_by_single_event(log_id) is not None):
                    return queue(source_identity)
                if not self.archive.try_lock(log.source_identity):
                    raise DomainError("archive_busy", "Archive is busy", 503)
                locked_source = log.source_identity
                if self.archive.locator(log.source_identity, log_id) is not None:
                    copied_during_lock = True
                elif not self.archive.tombstone_single(log.source_identity, log_id):
                    raise DomainError("parsed_log_not_found", "Parsed log not found", 404)
            else:
                self.repository.delete(log)
            if not copied_during_lock:
                self.unit_of_work.commit()
        except DomainError:
            self.unit_of_work.rollback()
            raise
        except Exception as error:  # noqa: BLE001 -- rollback and sanitize all adapter failures.
            self.unit_of_work.rollback()
            LOGGER.error(
                "parsed_log_delete_failed",
                extra={"error_type": type(error).__name__},
            )
            raise DomainError("internal_error", "Internal server error", 500) from None
        finally:
            if locked_source is not None:
                self.archive.unlock(locked_source)
        if copied_during_lock:
            return queue(source_identity)
        return None

    def delete_many(
        self, request: ParsedLogBulkDeleteRequest
    ) -> ParsedLogBulkDeleteResponse:
        if request.source_id is None and request.processed_from is None and request.timestamp_from is None:
            raise DomainError(
                "deletion_scope_required", "A source or time range is required", 422
            )
        locked = False
        try:
            if self.archive is not None:
                locked = self.archive.try_bulk_lock()
                if not locked:
                    raise DomainError("archive_busy", "Archive is busy", 503)
                if self.archive.bulk_delete_conflicts(
                    request.source_id, request.timestamp_from, request.timestamp_to
                ):
                    raise DomainError("parsed_log_bulk_archive_conflict",
                                      "Archived history requires deletion by one source and "
                                      "an ECS @timestamp range; use "
                                      "/api/v1/events/sources/{source_id}/deletions/preview", 409)
            deleted = self.repository.delete_many(
                request.source_id, request.processed_from, request.processed_to,
                request.timestamp_from, request.timestamp_to,
            )
            self.unit_of_work.commit()
        except DomainError:
            self.unit_of_work.rollback()
            raise
        except Exception as error:  # noqa: BLE001 -- rollback and sanitize all adapter failures.
            self.unit_of_work.rollback()
            LOGGER.error(
                "parsed_log_bulk_delete_failed",
                extra={"error_type": type(error).__name__},
            )
            raise DomainError("internal_error", "Internal server error", 500) from None
        finally:
            if locked:
                self.archive.unlock_bulk()
        return ParsedLogBulkDeleteResponse(deleted_count=deleted)
