from __future__ import annotations

import base64
import hashlib
import ipaddress
import json
import math
from collections.abc import Mapping
from datetime import datetime
from uuid import UUID

from cryptography.fernet import Fernet, InvalidToken

from ...core.errors import DomainError
from ...ecs import EcsCatalog
from ...repositories.protocols.events import EventQueryRepository, EventSourceRepository
from ...repositories.protocols.findings import FindingRepository
from ...schemas.events import (
    EventCard,
    EventFieldDTO,
    EventFieldPage,
    EventSearchRequest,
    EventSearchResponse,
    KafkaEventCard,
    KafkaEventSearchItem,
    LocalEventDetails,
    LocalEventMetadata,
)
from ...services.protocols.event_archive import EventArchiveService
from ...services.protocols.events import EventQueryProvider


def _event_operators(field) -> tuple[str, ...]:
    if field.type in {"keyword", "constant_keyword", "wildcard", "text", "match_only_text"}:
        return (
            "eq",
            "neq",
            "in",
            "contains",
            "starts_with",
            "ends_with",
            "exists",
            "not_exists",
        )
    if field.type in {"integer", "long", "float", "double", "scaled_float", "short", "byte"}:
        return ("eq", "neq", "in", "gt", "gte", "lt", "lte", "contains", "exists", "not_exists") if field.is_array else (
            "eq", "neq", "in", "gt", "gte", "lt", "lte", "exists", "not_exists"
        )
    if field.type == "date":
        return ("eq", "in", "contains", "exists", "not_exists") if field.is_array else (
            "eq", "in", "gt", "gte", "lt", "lte", "exists", "not_exists"
        )
    if field.type == "boolean":
        return ("eq", "in", "contains", "exists", "not_exists") if field.is_array else (
            "eq", "in", "exists", "not_exists"
        )
    if field.type == "ip":
        return ("eq", "neq", "in", "contains", "exists", "not_exists") if field.is_array else (
            "eq", "neq", "in", "exists", "not_exists"
        )
    return ()


class LocalEventIdCodec:
    def __init__(self, secret: str):
        self._cipher = Fernet(
            base64.urlsafe_b64encode(hashlib.sha256(secret.encode("utf-8") + b"events-id").digest())
        )

    def encode(self, identity: UUID) -> str:
        return self._cipher.encrypt(str(identity).encode("ascii")).decode("ascii")

    def decode(self, value: str) -> UUID:
        try:
            return UUID(self._cipher.decrypt(value.encode("ascii"), ttl=None).decode("ascii"))
        except (InvalidToken, TypeError, ValueError, UnicodeError):
            raise DomainError("event_not_found", "Event not found", 404) from None


class PostgreSqlEventQueryProvider:
    source_type = "kafka"

    def __init__(self, repository: EventQueryRepository, catalog: EcsCatalog, secret: str,
                 archive: EventArchiveService | None = None, *, findings: FindingRepository | None = None):
        self.findings = findings
        self.repository = repository
        self.catalog = catalog
        self.archive = archive
        secret_bytes = secret.encode("utf-8")
        self.ids = LocalEventIdCodec(secret)
        self.cursors = Fernet(
            base64.urlsafe_b64encode(hashlib.sha256(secret_bytes + b"events-cursor").digest())
        )

    def fields(self, source_id: UUID, q: str | None, limit: int, offset: int) -> EventFieldPage:
        matches = [
            field
            for field in self.catalog.fields.values()
            if field.filterable and (q is None or q.casefold() in field.name.casefold())
        ]
        matches.sort(key=lambda item: item.name)
        return EventFieldPage(
            items=[
                EventFieldDTO(
                    name=item.name,
                    type=item.type,
                    operators=list(_event_operators(item)),
                )
                for item in matches[offset : offset + limit]
            ],
            total=len(matches),
            limit=limit,
            offset=offset,
        )

    @staticmethod
    def _typed_value(field, operator: str, value):
        if operator in {"exists", "not_exists"}:
            return None
        values = value if operator == "in" else [value]
        if operator == "in" and (not isinstance(value, list) or not 1 <= len(value) <= 20):
            raise ValueError
        converted = []
        for item in values:
            if field.type in {"integer", "long", "short", "byte"}:
                if isinstance(item, bool) or not isinstance(item, int):
                    raise ValueError
            elif field.type in {"float", "double", "scaled_float", "half_float", "unsigned_long"}:
                if (
                    isinstance(item, bool)
                    or not isinstance(item, (int, float))
                    or not math.isfinite(item)
                ):
                    raise ValueError
            elif field.type == "boolean":
                if not isinstance(item, bool):
                    raise ValueError
            elif field.type == "date":
                if not isinstance(item, str):
                    raise ValueError
                item = datetime.fromisoformat(item)
                if item.tzinfo is None or item.utcoffset() is None:
                    raise ValueError
                item = item.isoformat()
            elif field.type == "ip":
                if not isinstance(item, str):
                    raise ValueError
                item = str(ipaddress.ip_address(item))
            else:
                if not isinstance(item, str) or len(item) > 512:
                    raise ValueError
            converted.append(item)
        return converted if operator == "in" else converted[0]

    @staticmethod
    def _fingerprint(source_id: UUID, request: EventSearchRequest) -> str:
        data = request.model_dump(mode="json", exclude={"cursor", "limit"})
        data["filters"] = sorted(data["filters"], key=lambda item: json.dumps(item, sort_keys=True))
        value = json.dumps(
            {"source": str(source_id), "request": data}, sort_keys=True, separators=(",", ":")
        )
        return hashlib.sha256(value.encode()).hexdigest()

    def _opaque_id(self, identity: UUID) -> str:
        return self.ids.encode(identity)

    def _decode_id(self, value: str) -> UUID:
        return self.ids.decode(value)

    def has_deleted_history(self, source_id: UUID, start: datetime | None,
                            end: datetime | None) -> bool:
        return bool(self.archive and self.archive.has_deleted_history(source_id, start, end))

    def search(self, source_id: UUID, request: EventSearchRequest) -> EventSearchResponse:
        rule = None
        filters = []
        if request.finding_id:
            from ...aggregation.rules import AggregateRule, compile_rule
            from .findings import _event_range

            snapshot = self.findings.snapshot(request.finding_id) if self.findings else None
            if not snapshot or snapshot[2].get("source_id") != str(source_id):
                raise DomainError("finding_not_found", "Finding not found", 404)
            data = snapshot[2]
            bounds, _ = _event_range(data, source_id)
            if (not bounds or not request.timestamp_from or not request.timestamp_to
                    or request.timestamp_from < bounds.timestamp_from
                    or request.timestamp_to > bounds.timestamp_to):
                raise DomainError("finding_range_invalid", "Выберите время внутри диапазона находки.", 422)
            if data.get("kind") == "entity":
                if not all(data.get(k) for k in ("entity_key", "entity_field", "entity_value_json")):
                    raise DomainError("finding_entity_missing", "Сущность недоступна.", 409)
                filters.append((data["entity_field"], "snapshot_entity", data["entity_value_json"]))
            elif (data.get("aggregate_rule") or {}).get("where"):
                # Ordinary membership includes the whole input, before the global condition.
                try:
                    rule = compile_rule(AggregateRule.model_validate(data["aggregate_rule"]), self.catalog)
                except ValueError:
                    raise DomainError("finding_rule_unavailable", "Условие отбора недоступно.", 409) from None

        for index, item in enumerate(request.filters):
            field = self.catalog.get(item.field)
            if field is None or not field.filterable:
                raise DomainError(
                    "event_filter_invalid",
                    "Event filter field is unknown or not searchable",
                    422,
                    {"index": index, "reason": "unknown_field"},
                )
            if item.operator not in _event_operators(field):
                raise DomainError(
                    "event_filter_invalid",
                    "Event filter operator is unsupported",
                    422,
                    {"index": index, "reason": "unsupported_operator"},
                )
            try:
                value = self._typed_value(field, item.operator, item.value)
            except (ValueError, TypeError, OverflowError):
                raise DomainError(
                    "event_filter_invalid",
                    "Event filter value has the wrong type",
                    422,
                    {"index": index, "reason": "invalid_value"},
                ) from None
            filters.append((field, item.operator, value))
        fingerprint = self._fingerprint(source_id, request)
        after = None
        boundary = self.repository.snapshot_boundary()
        generation = self.archive.generation(source_id) if self.archive else 0
        if request.cursor is not None:
            try:
                payload = json.loads(self.cursors.decrypt(request.cursor.encode("ascii"), ttl=None))
                if (
                    not isinstance(payload, dict)
                    or set(payload) != {"source", "filters", "timestamp", "id", "snapshot", "generation"}
                    or payload["source"] != str(source_id)
                    or payload["filters"] != fingerprint
                ):
                    raise ValueError
                timestamp = datetime.fromisoformat(payload["timestamp"])
                boundary = datetime.fromisoformat(payload["snapshot"])
                if payload["generation"] != generation:
                    raise DomainError("archive_cursor_stale", "Archive changed; start a new search", 409)
                if timestamp.tzinfo is None or boundary.tzinfo is None:
                    raise ValueError
                after = (timestamp, UUID(payload["id"]))
            except (InvalidToken, TypeError, ValueError, KeyError, UnicodeError):
                raise DomainError("invalid_cursor", "Cursor is invalid", 422) from None
        rows = self.repository.search(
            source_id,
            filters,
            request.timestamp_from,
            request.timestamp_to,
            request.sort,
            after,
            boundary,
            request.limit + 1,
        )
        if self.archive:
            hot_boundary = None
            if len(rows) == request.limit + 1:
                hot_boundary = (rows[-1][1], rows[-1][0])
            archived = self.archive.search(
                source_id, filters, request.timestamp_from, request.timestamp_to,
                snapshot_boundary=boundary, after=after, sort=request.sort,
                limit=request.limit + 1, hot_boundary=hot_boundary,
            )
            if self.archive.generation(source_id) != generation:
                raise DomainError("archive_cursor_stale", "Archive changed; start a new search", 409)
            combined = {row[0]: row for row in archived}
            combined.update({row[0]: row for row in rows})
            if after is not None:
                combined = {identity: row for identity, row in combined.items()
                            if ((row[1], identity) < after if request.sort == "desc"
                                else (row[1], identity) > after)}
            rows = sorted(combined.values(), key=lambda row: (row[1], row[0]),
                          reverse=request.sort == "desc")[:request.limit + 1]
        more = len(rows) > request.limit
        rows = rows[: request.limit]
        participants = (self.findings.participants(request.finding_id, [row[0] for row in rows])
                        if request.finding_id and self.findings else {})
        if rule is not None and self.findings:
            candidates = {row[0]: row[2] for row in rows if participants.get(row[0]) == "participant"}
            if candidates:
                for identity in candidates.keys() - self.findings.matching(rule, candidates):
                    participants[identity] = "filtered"
        items = [
            KafkaEventSearchItem(
                participation=participants.get(identity, "unconfirmed") if request.finding_id else None,
                source_id=source_id,
                source_type=self.source_type,
                id=self._opaque_id(identity),
                event_timestamp=timestamp,
                fields=fields,
                normalization_status=status,
            )
            for identity, timestamp, fields, status in rows
        ]
        next_cursor = None
        if more and rows:
            identity, timestamp, _, _ = rows[-1]
            payload = json.dumps(
                {
                    "source": str(source_id),
                    "filters": fingerprint,
                    "timestamp": timestamp.isoformat(),
                    "id": str(identity),
                    "snapshot": boundary.isoformat(),
                    "generation": generation,
                },
                separators=(",", ":"),
            )
            next_cursor = self.cursors.encrypt(payload.encode("utf-8")).decode("ascii")
        return EventSearchResponse(items=items, has_more=more, next_cursor=next_cursor)

    def get(self, source_id: UUID, event_id: str) -> EventCard:
        identity = self._decode_id(event_id)
        if self.archive and self.archive.is_deleted(source_id, identity):
            raise DomainError("event_deleted", "Event was deleted", 410)
        log = self.repository.get(source_id, identity)
        if log is None and self.archive:
            log = self.archive.get(source_id, identity)
        if log is None:
            raise DomainError("event_not_found", "Event not found", 404)
        timestamp = log.ecs_data.get("@timestamp")
        try:
            event_time = datetime.fromisoformat(timestamp)
            if event_time.tzinfo is None:
                raise ValueError
        except (AttributeError, TypeError, ValueError):
            event_time = None
        return KafkaEventCard(
            source_id=source_id,
            source_type="kafka",
            id=event_id,
            event_timestamp=event_time,
            fields=log.ecs_data,
            details=LocalEventDetails(
                raw=log.raw,
                metadata=LocalEventMetadata(
                    connection_id=log.connection_id,
                    normalizer_id=log.normalizer_id,
                    source_name=log.source_name,
                    connection_name=log.connection_name,
                    normalizer_name=log.normalizer_name,
                    normalizer_version=log.normalizer_version,
                    normalization_status=log.normalization_status,
                    normalization_diagnostics=log.normalization_diagnostics,
                    kafka_topic=log.kafka_topic,
                    kafka_partition=log.kafka_partition,
                    kafka_offset=log.kafka_offset,
                    fluent_bit_collected_at=log.fluent_bit_collected_at,
                    backend_received_at=log.backend_received_at,
                    backend_processed_at=log.backend_processed_at,
                    created_at=log.created_at,
                ),
            ),
        )


class EventQueryServiceImpl:
    def __init__(
        self,
        source_repository: EventSourceRepository,
        providers: Mapping[str, EventQueryProvider],
    ):
        self.source_repository = source_repository
        self.providers = dict(providers)

    def _provider(self, source_id: UUID) -> EventQueryProvider:
        source = self.source_repository.source_type(source_id)
        if source is None:
            raise DomainError("source_not_found", "Source not found", 404)
        source_type, is_enabled = source
        if source_type == "external" and not is_enabled:
            raise DomainError("source_disabled", "Source is disabled", 409)
        provider = self.providers.get(source_type)
        if provider is None:
            if source_type == "external":
                raise DomainError(
                    "event_source_unavailable", "Reading external sources is not implemented", 501
                )
            raise DomainError("event_source_unsupported", "Source type is not supported", 422)
        return provider

    def fields(self, source_id: UUID, q: str | None, limit: int, offset: int) -> EventFieldPage:
        return self._provider(source_id).fields(source_id, q, limit, offset)

    def search(self, source_id: UUID, request: EventSearchRequest) -> EventSearchResponse:
        provider = self._provider(source_id)
        if request.finding_id and provider.source_type != "kafka":
            raise DomainError("finding_not_found", "Finding not found", 404)
        return provider.search(source_id, request)

    def participant_page(self, source_id, request):
        provider = self._provider(source_id)
        if not isinstance(provider, PostgreSqlEventQueryProvider) or not request.finding_id:
            raise DomainError("finding_not_found", "Finding not found", 404)
        page = provider.search(source_id, request)
        return {provider.ids.decode(item.id) for item in page.items
                if item.participation == "participant"}, page.next_cursor

    def has_deleted_history(self, source_id: UUID, request: EventSearchRequest) -> bool:
        provider = self._provider(source_id)
        method = getattr(provider, "has_deleted_history", None)
        return bool(method and method(source_id, request.timestamp_from, request.timestamp_to))

    def get(self, source_id: UUID, event_id: str) -> EventCard:
        return self._provider(source_id).get(source_id, event_id)
