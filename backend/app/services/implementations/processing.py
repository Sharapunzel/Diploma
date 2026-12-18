from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from ...models import ParsedLog, ProcessedKafkaRecord, ProcessingError
from ...normalization.compiler import RuleValidationError
from ...normalization.convert import ConversionError, parse_timestamp
from ...normalization.engine import NormalizationEngine
from ...normalization.schema import Diagnostic
from ...repositories.protocols import UnitOfWork
from ...repositories.protocols.processing import (
    AgentDeliveryIdentity,
    BatchHistory,
    KafkaCoordinates,
    PendingProcessingResult,
    ProcessingClock,
    ProcessingContext,
    ProcessingRepository,
)
from ..protocols.processing import ProcessingInput, ProcessMessageResult
from .ingest_timing import IngestTiming, span
from .wal_guard import CaptureGuard, CaptureUnavailable

LOGGER = logging.getLogger("app.durable_processing")
MAX_PROCESSING_BATCH = 64
MAX_PROCESSING_BATCH_BYTES = 512 * 1024
MAX_MANAGED_LOG_BYTES = 1024 * 1024


class ProcessingConfigurationError(RuntimeError):
    """The selected source or normalizer cannot currently be processed."""


class ProcessingStorageError(RuntimeError):
    """No durable result was confirmed; the caller may retry the record."""


class ProcessingSystemError(RuntimeError):
    """Unexpected processing failure that must not be recorded as bad input."""


class _InvalidJson(ValueError):
    pass


def _log_processing_failure(error: Exception) -> None:
    # SQLAlchemy exceptions can include raw logs and statement parameters.
    original = getattr(error, "orig", None)
    diagnostics = getattr(original, "diag", None)
    LOGGER.error(
        "durable_processing_failed",
        extra={
            "error_type": type(error).__name__,
            "sqlstate": getattr(original, "sqlstate", None),
            "constraint": getattr(diagnostics, "constraint_name", None),
            "column": getattr(diagnostics, "column_name", None),
        },
    )


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for key, item in pairs:
        if key in value:
            raise _InvalidJson
        value[key] = item
    return value


def _reject_non_json_constant(_: str) -> None:
    raise _InvalidJson


def _diagnostic(code: str, *, field: str | None = None) -> list[dict[str, Any]]:
    item = Diagnostic(code=code, field=field)
    return [item.model_dump(mode="json", exclude_none=True)]


def _safe_diagnostics(items: list[Diagnostic]) -> list[dict[str, Any]]:
    return [item.model_dump(mode="json", exclude_none=True) for item in items]


def _has_unrepresentable_postgres_text(value: Any) -> bool:
    if isinstance(value, str):
        return "\x00" in value or any("\ud800" <= character <= "\udfff" for character in value)
    if isinstance(value, dict):
        return any(
            _has_unrepresentable_postgres_text(key)
            or _has_unrepresentable_postgres_text(item)
            for key, item in value.items()
        )
    if isinstance(value, list):
        return any(_has_unrepresentable_postgres_text(item) for item in value)
    return False


def _decode_envelope(payload: bytes | None):
    if payload is None:
        return None, "envelope", _diagnostic("null_payload"), None
    try:
        decoded = payload.decode("utf-8", errors="strict")
    except UnicodeDecodeError:
        return None, "decode", _diagnostic("invalid_utf8"), None
    try:
        envelope = json.loads(
            decoded,
            object_pairs_hook=_unique_object,
            parse_constant=_reject_non_json_constant,
        )
    except (json.JSONDecodeError, _InvalidJson, RecursionError, ValueError):
        return None, "decode", _diagnostic("invalid_json"), None
    if not isinstance(envelope, dict) or set(envelope) != {"timestamp", "log"}:
        return None, "envelope", _diagnostic("invalid_envelope"), None
    if not isinstance(envelope["log"], str):
        return None, "envelope", _diagnostic("invalid_envelope", field="log"), None
    try:
        collected_at = parse_timestamp(envelope["timestamp"])
    except ConversionError:
        return None, "envelope", _diagnostic("invalid_envelope", field="timestamp"), None
    try:
        envelope["log"].encode("utf-8", errors="strict")
    except UnicodeEncodeError:
        return None, "envelope", _diagnostic("invalid_envelope", field="log"), None
    if "\x00" in envelope["log"]:
        return None, "envelope", _diagnostic("invalid_envelope", field="log"), None
    return envelope, None, [], collected_at


class DurableProcessingServiceImpl:
    def __init__(
        self,
        repository: ProcessingRepository,
        unit_of_work: UnitOfWork,
        engine: NormalizationEngine,
        clock: ProcessingClock | None = None,
        capture_guard: CaptureGuard | None = None,
        timing: IngestTiming | None = None,
    ) -> None:
        self.repository = repository
        self.unit_of_work = unit_of_work
        self.engine = engine
        self.clock = clock or (lambda: datetime.now(UTC))
        self.capture_guard = capture_guard
        self.timing = timing
        self._batch_history: BatchHistory | None = None
        self._batch_context: ProcessingContext | None = None
        self._pending_results: list[PendingProcessingResult] | None = None

    def process_batch(
        self, source_id: UUID, records: Sequence[ProcessingInput]
    ) -> tuple[ProcessMessageResult, ...]:
        if self._batch_history is not None or not 1 <= len(records) <= MAX_PROCESSING_BATCH:
            raise ProcessingConfigurationError("processing_batch_size_invalid")
        first = records[0].coordinates
        for index, record in enumerate(records):
            if (record.coordinates.connection_id != first.connection_id
                    or record.coordinates.kafka_topic_identity != first.kafka_topic_identity
                    or record.coordinates.topic != first.topic
                    or record.coordinates.partition != first.partition
                    or record.coordinates.offset != first.offset + index):
                raise ProcessingConfigurationError("processing_batch_coordinates_invalid")
            self._validate_call(record.coordinates, record.payload, record.received_at)
            if record.delivery is not None and record.delivery.source_id != source_id:
                raise ProcessingConfigurationError("agent_delivery_source_mismatch")
        if (sum(len(item.payload or b"") for item in records)
                > MAX_PROCESSING_BATCH_BYTES):
            raise ProcessingConfigurationError("processing_batch_bytes_invalid")
        try:
            delivery_keys = [item.delivery.key for item in records if item.delivery is not None]
            try:
                with span(self.timing, "find_batch_history"):
                    self._batch_history = self.repository.find_batch_history(
                        first, records[-1].coordinates.offset, set(delivery_keys),
                    )
            except Exception as error:
                self.unit_of_work.rollback()
                raise ProcessingStorageError("processing_batch_history_unavailable") from error
            # A repeated ID may depend on the result of an earlier row in this
            # transaction. Keep the existing sequential path for such batches.
            if (len(records) > 1 and not self._batch_history.offsets
                    and len(delivery_keys) == len(self._batch_history.deliveries)
                    and not any(self._batch_history.deliveries.values())):
                self._pending_results = []
            results = tuple(
                self.process(source_id, item.coordinates, item.payload, item.received_at,
                             item.rejected_size, item.delivery)
                for item in records
            )
            if self._pending_results is not None:
                try:
                    with span(self.timing, "store_result"):
                        stored = self.repository.store_new_results(self._pending_results)
                    results = tuple(
                        result if result.processed_record_id in stored
                        else ProcessMessageResult("already_processed") for result in results
                    )
                except Exception as error:  # noqa: BLE001 -- mask SQL parameters on write failures.
                    self.unit_of_work.rollback()
                    _log_processing_failure(error)
                    raise ProcessingStorageError("processing_result_not_committed") from None
            try:
                with span(self.timing, "db_commit"):
                    self.unit_of_work.commit()
            except Exception as error:
                self.unit_of_work.rollback()
                raise ProcessingStorageError("processing_batch_not_confirmed") from error
            return results
        finally:
            self._pending_results = None
            self._batch_context = None
            self._batch_history = None

    def process(
        self,
        source_id: UUID,
        coordinates: KafkaCoordinates,
        payload: bytes | None,
        received_at: datetime,
        rejected_size: int | None = None,
        delivery: AgentDeliveryIdentity | None = None,
    ) -> ProcessMessageResult:
        history = self._batch_history
        if history is None:
            self._validate_call(coordinates, payload, received_at)
            if delivery is not None and delivery.source_id != source_id:
                raise ProcessingConfigurationError("agent_delivery_source_mismatch")
        record_id = uuid4()
        operation = "storage"
        try:
            if history is None:
                with span(self.timing, "find_result"):
                    processed = self.repository.find_result(coordinates) is not None
            else:
                processed = coordinates.offset in history.offsets
            if processed:
                if history is None:
                    with span(self.timing, "db_commit"):
                        self.unit_of_work.commit()
                return ProcessMessageResult("already_processed")

            with span(self.timing, "resolve_context"):
                context = self._batch_context or self.repository.resolve_context(source_id)
            if context is None:
                raise ProcessingConfigurationError("source_context_unavailable")
            self._validate_context(context, source_id, coordinates)
            if history is not None:
                self._batch_context = context
            if delivery is not None:
                # A miss is valid only on the first occurrence. A later one
                # must see writes by this batch or a winning concurrent claim.
                if history is not None and delivery.key in history.deliveries:
                    prior_delivery = history.deliveries.pop(delivery.key)
                else:
                    prior_delivery = self.repository.find_delivery(delivery)
                if prior_delivery is not None:
                    processed_at = self._processed_at(received_at)
                    duplicate = ProcessedKafkaRecord(
                        id=record_id, connection_id=context.connection_id,
                        connection_identity=context.connection_id,
                        kafka_topic_identity=context.kafka_topic_identity,
                        source_id=context.source_id, normalizer_id=context.normalizer_id,
                        kafka_topic=coordinates.topic,
                        kafka_partition=coordinates.partition,
                        kafka_offset=coordinates.offset,
                        result_status=prior_delivery[1], duplicate_of_id=prior_delivery[0],
                        backend_received_at=received_at,
                        backend_processed_at=processed_at,
                    )
                    self.repository.store_duplicate(duplicate)
                    if history is None:
                        self.unit_of_work.commit()
                    return ProcessMessageResult("already_processed")
            operation = "processing"
            try:
                with span(self.timing, "compile_rule"):
                    self.engine.compile(
                        context.rule,
                        normalizer_id=context.normalizer_id,
                        version=context.normalizer_version,
                    )
            except RuleValidationError as error:
                raise ProcessingConfigurationError("normalizer_rule_invalid") from error

            if rejected_size is not None:
                envelope, stage, diagnostics, collected_at = (
                    None, "decode", _diagnostic("payload_too_large"), None,
                )
            else:
                with span(self.timing, "decode_envelope"):
                    envelope, stage, diagnostics, collected_at = _decode_envelope(payload)
            processed_at = self._processed_at(received_at)
            status = "failed"
            normalized = None
            if envelope is not None:
                with span(self.timing, "normalize_rule"):
                    normalize_kwargs = {
                        "normalizer_id": context.normalizer_id,
                        "version": context.normalizer_version,
                    }
                    if delivery is not None:
                        normalize_kwargs["max_log_bytes"] = MAX_MANAGED_LOG_BYTES
                    normalized = self.engine.normalize(context.rule, envelope,
                                                       **normalize_kwargs)
                collected_at = normalized.fluent_bit_collected_at or collected_at
                status = normalized.status
                if status == "failed":
                    stage = "normalization"
                    diagnostics = _safe_diagnostics(normalized.diagnostics)
                    if not diagnostics:
                        diagnostics = _diagnostic("normalization_failed")
                elif (
                    normalized.ecs_data is not None
                    and _has_unrepresentable_postgres_text(normalized.ecs_data)
                ):
                    status = "failed"
                    stage = "normalization"
                    diagnostics = _diagnostic("unrepresentable_ecs_text")

            record = ProcessedKafkaRecord(
                id=record_id,
                connection_id=context.connection_id,
                connection_identity=context.connection_id,
                kafka_topic_identity=context.kafka_topic_identity,
                source_id=context.source_id,
                normalizer_id=context.normalizer_id,
                kafka_topic=coordinates.topic,
                kafka_partition=coordinates.partition,
                kafka_offset=coordinates.offset,
                result_status=status,
                backend_received_at=received_at,
                backend_processed_at=processed_at,
            )
            if status == "failed":
                result = ProcessingError(
                    connection_id=context.connection_id,
                    source_id=context.source_id,
                    source_identity=context.source_id,
                    normalizer_id=context.normalizer_id,
                    connection_name=context.connection_name,
                    source_name=context.source_name,
                    normalizer_name=context.normalizer_name,
                    normalizer_version=context.normalizer_version,
                    kafka_topic=coordinates.topic,
                    kafka_partition=coordinates.partition,
                    kafka_offset=coordinates.offset,
                    raw_payload=payload if payload is not None else b"",
                    stage=stage or "normalization",
                    diagnostics=diagnostics,
                    fluent_bit_collected_at=collected_at,
                    backend_received_at=received_at,
                    backend_processed_at=processed_at,
                )
            else:
                if normalized is None or normalized.ecs_data is None:
                    raise ProcessingSystemError("normalizer_returned_no_ecs_data")
                result = ParsedLog(
                    source_id=context.source_id,
                    source_identity=context.source_id,
                    connection_id=context.connection_id,
                    normalizer_id=context.normalizer_id,
                    normalizer_version=context.normalizer_version,
                    normalizer_name=context.normalizer_name,
                    source_name=context.source_name,
                    connection_name=context.connection_name,
                    kafka_topic=coordinates.topic,
                    kafka_partition=coordinates.partition,
                    kafka_offset=coordinates.offset,
                    deduplication_key=str(record_id),
                    fluent_bit_collected_at=normalized.fluent_bit_collected_at,
                    backend_received_at=received_at,
                    backend_processed_at=processed_at,
                    raw=envelope["log"],
                    ecs_data=normalized.ecs_data,
                    normalization_status=status,
                    normalization_diagnostics=_safe_diagnostics(normalized.diagnostics),
                )
                operation = "storage"
                if self.capture_guard is None:
                    raise CaptureUnavailable("guard_unconfigured")
                with span(self.timing, "capture_guard"):
                    capture = self.capture_guard.status()
                    # The decoder can commit progress and acknowledge the slot
                    # between the two SELECTs. Recheck both once. Neither an
                    # old progress value nor a slot alone can authorize a write.
                    if (not capture.ready and capture.reason == "slot_ahead_of_materialization"
                            and capture.confirmed_lsn is not None):
                        capture = self.capture_guard.status()
                if not capture.ready:
                    raise CaptureUnavailable(capture.reason)
            operation = "storage"
            if self._pending_results is not None:
                self._pending_results.append(PendingProcessingResult(record, result, delivery))
                inserted = True
            else:
                store = (self.repository.store_error if isinstance(result, ProcessingError)
                         else self.repository.store_event)
                with span(self.timing, "store_result"):
                    inserted = (store(record, result, delivery) if delivery is not None
                                else store(record, result))

            if history is None:
                with span(self.timing, "db_commit"):
                    self.unit_of_work.commit()
            if not inserted:
                return ProcessMessageResult("already_processed")
            outcome = {
                "complete": "stored_complete",
                "partial": "stored_partial",
                "failed": "stored_failed",
            }[status]
            return ProcessMessageResult(outcome, record_id)
        except CaptureUnavailable as error:
            self.unit_of_work.rollback()
            raise ProcessingStorageError(f"availability_capture_{error}") from None
        except ProcessingConfigurationError:
            self.unit_of_work.rollback()
            raise
        except ProcessingSystemError:
            self.unit_of_work.rollback()
            raise
        except Exception as error:  # noqa: BLE001 -- storage failures stay retryable.
            self.unit_of_work.rollback()
            _log_processing_failure(error)
            if operation == "processing":
                raise ProcessingSystemError("processing_runtime_failure") from None
            raise ProcessingStorageError("processing_result_not_committed") from None

    def _processed_at(self, received_at: datetime) -> datetime:
        processed_at = self.clock()
        if processed_at.tzinfo is None or processed_at.utcoffset() is None:
            raise ProcessingSystemError("processing_clock_must_be_timezone_aware")
        return max(processed_at, received_at)

    @staticmethod
    def _validate_call(
        coordinates: KafkaCoordinates, payload: bytes | None, received_at: datetime
    ) -> None:
        if payload is not None and not isinstance(payload, bytes):
            raise ProcessingConfigurationError("payload_must_be_bytes")
        if (
            not coordinates.topic.strip()
            or not isinstance(coordinates.kafka_topic_identity, str)
            or not coordinates.kafka_topic_identity.strip()
            or coordinates.partition < 0
            or coordinates.offset < 0
        ):
            raise ProcessingConfigurationError("kafka_coordinates_invalid")
        if received_at.tzinfo is None or received_at.utcoffset() is None:
            raise ProcessingConfigurationError("received_at_must_be_timezone_aware")

    @staticmethod
    def _validate_context(
        context: ProcessingContext,
        source_id: UUID,
        coordinates: KafkaCoordinates,
    ) -> None:
        if (
            context.source_id != source_id
            or context.connection_id != coordinates.connection_id
            or context.topic != coordinates.topic
            or context.kafka_topic_identity != coordinates.kafka_topic_identity
            or context.normalizer_version < 1
            or not context.connection_name.strip()
            or not context.source_name.strip()
            or not context.normalizer_name.strip()
            or not isinstance(context.rule, dict)
        ):
            raise ProcessingConfigurationError("source_context_mismatch")
