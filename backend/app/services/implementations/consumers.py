from __future__ import annotations

import json
import logging
from collections import defaultdict, deque
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, replace
from os import getenv
from threading import BoundedSemaphore, Event, RLock, Thread
from time import monotonic
from uuid import UUID, uuid4

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from ...adapters.replication_slot import PostgreSQLReplicationSlotAdapter
from ...kafka import (
    MAX_INGEST_RECORD_BYTES,
    MAX_MANAGED_KAFKA_BYTES,
    ConfluentKafkaConsumer,
    KafkaAssignment,
    KafkaConnectionConfig,
    KafkaConsumer,
    KafkaConsumerError,
    KafkaConsumerFactory,
    KafkaMessage,
    KafkaMetadataClient,
    KafkaMetadataError,
    KafkaPartition,
    KafkaRevocation,
)
from ...repositories.protocols.consumers import ConsumerSourceConfig
from ...repositories.protocols.processing import AgentDeliveryIdentity, KafkaCoordinates
from ...repositories.sqlalchemy import SqlAlchemyUnitOfWork
from ...repositories.sqlalchemy.capture import SqlAlchemyCaptureStateRepository
from ...repositories.sqlalchemy.consumers import (
    RetentionGapConflict,
    SqlAlchemyConsumerStateRepository,
)
from ...repositories.sqlalchemy.processing import SqlAlchemyProcessingRepository
from ..protocols.processing import DurableProcessingService, ProcessingInput, ProcessMessageResult
from .consumer_evidence import ConsumerEvidenceService
from .ingest_timing import IngestTiming, span
from .processing import (
    MAX_PROCESSING_BATCH,
    MAX_PROCESSING_BATCH_BYTES,
    DurableProcessingServiceImpl,
    ProcessingConfigurationError,
    ProcessingStorageError,
    ProcessingSystemError,
)
from .wal_guard import CaptureGuard

LOGGER = logging.getLogger("app.kafka_consumers")
_PROCESSING_SLOTS = BoundedSemaphore(6)
_FAST_LAG_THRESHOLD = 128
_FAST_QUEUE_LIMIT = 128
_FAST_QUEUE_BYTES = 1024 * 1024
_FAST_SOURCE_MESSAGE_LIMIT = 640
_FAST_SOURCE_BYTES = 8 * 1024 * 1024
_FAST_BATCH_WAIT_SECONDS = 0.5
_FAST_POLL_SECONDS = 0.01
_FAST_SPARSE_SEEK_SECONDS = 10.0


def _bounded_message(message: KafkaMessage) -> KafkaMessage:
    managed = any(key == "diploma-agent-id" for key, _ in message.headers)
    limit = MAX_MANAGED_KAFKA_BYTES if managed else MAX_INGEST_RECORD_BYTES
    if message.value is not None and len(message.value) > limit:
        return replace(message, value=b"", rejected_size=len(message.value))
    return message


def _managed_metadata(message: KafkaMessage, source_id: UUID
                      ) -> tuple[AgentDeliveryIdentity | None, int | None]:
    values: dict[str, bytes | None] = {}
    for key, value in message.headers:
        if key.startswith("diploma-"):
            if key in values:
                raise ProcessingSystemError("duplicate_agent_metadata")
            values[key] = value
    if not values:
        return None, message.rejected_size
    required = {"diploma-agent-id", "diploma-source-id", "diploma-delivery-id"}
    optional = {"diploma-payload-too-large", "diploma-origin-path", "diploma-origin-offset"}
    if not required.issubset(values) or set(values) - required - optional:
        raise ProcessingSystemError("invalid_agent_metadata")
    try:
        path_bytes = values.get("diploma-origin-path")
        offset_bytes = values.get("diploma-origin-offset")
        path = None
        offset = None
        if path_bytes is not None and offset_bytes is not None:
            try:
                candidate_path = path_bytes.decode("utf-8")
                candidate_offset = int(offset_bytes.decode("ascii"))
            except (UnicodeDecodeError, ValueError):
                pass
            else:
                if (candidate_path and len(candidate_path) <= 1024
                        and not any(ord(char) < 32 for char in candidate_path)
                        and 0 <= candidate_offset <= 2**63 - 1):
                    path, offset = candidate_path, candidate_offset
        identity = AgentDeliveryIdentity(
            UUID((values["diploma-agent-id"] or b"").decode("ascii")),
            UUID((values["diploma-source-id"] or b"").decode("ascii")),
            UUID((values["diploma-delivery-id"] or b"").decode("ascii")),
            path,
            offset,
        )
    except (UnicodeDecodeError, ValueError) as error:
        raise ProcessingSystemError("invalid_agent_metadata") from error
    if identity.source_id != source_id:
        raise ProcessingSystemError("agent_source_mismatch")
    marker = values.get("diploma-payload-too-large")
    if marker not in (None, b"1"):
        raise ProcessingSystemError("invalid_agent_metadata")
    return identity, (MAX_INGEST_RECORD_BYTES + 1 if marker == b"1"
                      else message.rejected_size)


@dataclass
class _BatchFlight:
    messages: tuple[KafkaMessage, ...]
    future: Future[tuple[ProcessMessageResult, ...]]
    retry_at: float = 0.0


def kafka_consumer_reason(operation: str, error: KafkaConsumerError) -> str:
    kind = error.kind if error.kind in {
        "timeout", "tls", "authentication", "authorization", "commit_failed",
        "configuration",
    } else "unavailable"
    suffix = {
        "tls": "tls_failed",
        "authentication": "authentication_failed",
        "authorization": "acl_denied",
        "commit_failed": "commit_failed",
        "configuration": "security_configuration_invalid",
    }.get(kind, kind)
    return f"kafka_{operation}_{suffix}"


@dataclass(frozen=True)
class ConsumerWorkerState:
    status: str
    reason: str | None = None


class _SourceWorker:
    def __init__(
        self,
        config: ConsumerSourceConfig,
        session_factory: sessionmaker[Session],
        engine,
        metadata_client: KafkaMetadataClient,
        factory: KafkaConsumerFactory,
        metadata_timeout: float,
        poll_timeout: float,
        retry_delay: float,
    ) -> None:
        self.config = config
        self.session_factory = session_factory
        self.engine = engine
        self.metadata_client = metadata_client
        self.factory = factory
        self.metadata_timeout = metadata_timeout
        self.poll_timeout = poll_timeout
        self.retry_delay = retry_delay
        self.stop_requested = Event()
        self.lifecycle_stop_requested = Event()
        self.thread = Thread(
            target=self._run,
            name=f"kafka-source-{config.source_id}",
            daemon=False,
        )
        self._state = ConsumerWorkerState("starting")
        self._state_lock = RLock()
        self.consumer: KafkaConsumer | None = None
        # A blocked partition needs only its Kafka position. The payload is
        # replayed after seek, so failures across many partitions stay bounded.
        self.blocked: dict[int, tuple[KafkaPartition, str, float]] = {}
        self.buffered: dict[int, dict[int, KafkaMessage]] = defaultdict(dict)
        self.expected_offsets: dict[int, int] = {}
        self.gap_paused: set[int] = set()
        self.buffer_reseek: set[int] = set()
        self.gap_retry_due: dict[int, float] = {}
        self.sparse_seek_pending: dict[int, int] = {}
        self.stopped_partitions: dict[int, str] = {}
        self._next_checkpoint = 0.0
        self._worker_instance = uuid4()
        self.timing = IngestTiming(config.source_id) if getenv("DIPLOMA_INGEST_TIMING") == "1" else None
        self.fast_mode = False
        self.fast_executor: ThreadPoolExecutor | None = None
        self.fast_queues: dict[int, deque[KafkaMessage]] = defaultdict(deque)
        self.fast_first_seen: dict[int, float] = {}
        self.fast_flights: dict[int, _BatchFlight] = {}
        self.fast_paused: set[int] = set()
        self.fast_reseek: set[int] = set()
        self.fast_retry_due: dict[int, tuple[int, float]] = {}
        self.fast_sparse_deadline: dict[int, float] = {}
        self._next_fast_check = 0.0
        self._next_timing_state = 0.0

    def _record_checkpoint(self) -> None:
        """Publish the confirmed prefix, never offsets from prefetched messages."""
        # commit() polls the adapter for its callback. A rebalance may already
        # have revoked this assignment before the worker sees the queued event.
        if isinstance(self.consumer, ConfluentKafkaConsumer) and (
            not self.consumer.assigned or self.consumer.events
        ):
            self._worker_instance = uuid4()
            return
        if (self.consumer is None or self.blocked or self.buffered or self.stopped_partitions
                or self.fast_retry_due or any(batch.retry_at for batch in self.fast_flights.values())
                or self.gap_paused or self.sparse_seek_pending or self.buffer_reseek
                or not self.expected_offsets or self.stop_requested.is_set()):
            self._worker_instance = uuid4()
            return
        pending = self.fast_flights.keys() | self.fast_queues.keys()
        if not pending <= self.expected_offsets.keys() or not self.fast_reseek <= pending:
            self._worker_instance = uuid4()
            return
        try:
            if not self._repository(
                lambda repository, session: ConsumerEvidenceService(
                    repository, SqlAlchemyUnitOfWork(session),
                ).has_active_probe(self.config.source_id)
            ):
                self._worker_instance = uuid4()
                return
            config = KafkaConnectionConfig(self.config.bootstrap_servers, self.config.security_protocol)
            targeted = getattr(self.metadata_client, "metadata_for_topic", None)
            metadata = (targeted(config, self.config.topic_name, self.metadata_timeout)
                        if callable(targeted) else self.metadata_client.metadata(config, self.metadata_timeout))
            topic = next((item for item in metadata.topics if item.name == self.config.topic_name), None)
            if (topic is None or not topic.identity or topic.identity != self.config.kafka_topic_identity
                    or set(self.expected_offsets) != set(range(topic.partition_count))):
                self._worker_instance = uuid4()
                return
            requested = tuple(KafkaPartition(self.config.topic_name, part, self.expected_offsets[part])
                              for part in sorted(self.expected_offsets))
            committed = self.consumer.committed(requested, self.metadata_timeout)
            if len(committed) != len(requested):
                self._worker_instance = uuid4()
                return
            snapshots = {}
            for item, position in zip(requested, committed, strict=True):
                low, high = self.consumer.watermarks(item.topic, item.partition, self.metadata_timeout)
                if position is None or position != item.offset or not 0 <= low <= position <= high:
                    self._worker_instance = uuid4()
                    return
                if item.partition in pending:
                    flight = self.fast_flights.get(item.partition)
                    queue = self.fast_queues.get(item.partition)
                    # The whole outstanding suffix must still be in the
                    # broker's backlog. Never report a drained busy partition.
                    batches = flight.messages if flight else ()
                    outstanding = (*batches, *(queue or ()))
                    if (not outstanding or outstanding[0].offset != position
                            or outstanding[-1].offset >= high):
                        self._worker_instance = uuid4()
                        return
                snapshots[str(item.partition)] = {"low": low, "high": high, "committed": position}
            instance = self._worker_instance
            if pending:
                # A progress sample is not a heartbeat proving uninterrupted
                # coverage. Isolate it from both neighbours in saved_coverage.
                instance = uuid4()
                self._worker_instance = uuid4()
            with self.session_factory() as session:
                ConsumerEvidenceService(SqlAlchemyConsumerStateRepository(session),
                                        SqlAlchemyUnitOfWork(session)).record_checkpoint(
                    self.config.source_id, self.config.kafka_topic_identity, snapshots, instance,
                )
        except (KafkaConsumerError, KafkaMetadataError, SQLAlchemyError):
            self._worker_instance = uuid4()
            LOGGER.warning("source_checkpoint_unavailable", extra={"source_id": str(self.config.source_id)})

    @property
    def state(self) -> ConsumerWorkerState:
        with self._state_lock:
            return self._state

    def diagnostic_snapshot(
        self,
    ) -> tuple[ConsumerWorkerState, tuple[tuple[int, str], ...], tuple[int, ...]]:
        with self._state_lock:
            return (self._state, tuple(sorted(self.stopped_partitions.items())),
                    tuple(sorted(set(self.expected_offsets) | set(self.stopped_partitions))))

    def diagnostic_overview_snapshot(self) -> tuple[ConsumerWorkerState, bool, bool]:
        with self._state_lock:
            return self._state, bool(self.stopped_partitions), self.thread.is_alive()

    def _set_expected_offset(self, partition: int, offset: int) -> None:
        with self._state_lock:
            self.expected_offsets[partition] = offset

    def _record_processing_stop(self) -> None:
        try:
            with self.session_factory() as session:
                ConsumerEvidenceService(SqlAlchemyConsumerStateRepository(session),
                                        SqlAlchemyUnitOfWork(session)).mark_stopped(self.config.source_id)
        except SQLAlchemyError:
            LOGGER.warning("processing_stop_not_persisted", extra={"source_id": str(self.config.source_id)})

    def _end_processing_stop(self) -> None:
        try:
            with self.session_factory() as session:
                ConsumerEvidenceService(SqlAlchemyConsumerStateRepository(session),
                                        SqlAlchemyUnitOfWork(session)).mark_resumed(self.config.source_id)
        except SQLAlchemyError:
            LOGGER.warning("processing_resume_not_persisted", extra={"source_id": str(self.config.source_id)})

    def _replace_expected_offsets(self, offsets: dict[int, int]) -> None:
        with self._state_lock:
            self.expected_offsets = offsets

    def _clear_expected_offsets(self) -> None:
        with self._state_lock:
            self.expected_offsets.clear()

    def _set_state(self, status: str, reason: str | None = None) -> None:
        if status in {"retrying", "stopped"}:
            self._worker_instance = uuid4()
        with self._state_lock:
            self._state = ConsumerWorkerState(status, reason)
        LOGGER.info(
            "kafka_consumer_state",
            extra={
                "source_id": str(self.config.source_id),
                "connection_id": str(self.config.connection_id),
                "topic": self.config.topic_name,
                "status": status,
                "reason": reason,
            },
        )

    def start(self) -> None:
        self.thread.start()

    def stop(self, *, lifecycle: bool = False) -> None:
        if lifecycle:
            self.lifecycle_stop_requested.set()
        self.stop_requested.set()

    def join(self, timeout: float | None = None) -> bool:
        self.thread.join(timeout)
        return not self.thread.is_alive()

    @property
    def is_alive(self) -> bool:
        return self.thread.is_alive()

    def _repository(self, callback):
        with self.session_factory() as session:
            repository = SqlAlchemyConsumerStateRepository(session)
            result = callback(repository, session)
            return result

    def _topic_is_safe(self, *, full_metadata: bool = False) -> bool:
        with span(self.timing, "topic_safety"):
            return self._topic_is_safe_unmeasured(full_metadata=full_metadata)

    def _topic_is_safe_unmeasured(self, *, full_metadata: bool = False) -> bool:
        try:
            config = KafkaConnectionConfig(
                self.config.bootstrap_servers, self.config.security_protocol
            )
            targeted = getattr(self.metadata_client, "metadata_for_topic", None)
            with span(self.timing, "metadata_lookup"):
                metadata = (
                    targeted(config, self.config.topic_name, self.metadata_timeout)
                    if callable(targeted)
                    else self.metadata_client.metadata(config, self.metadata_timeout)
                )
        except KafkaMetadataError as error:
            self._set_state(
                "retrying", kafka_consumer_reason("metadata", KafkaConsumerError(error.kind))
            )
            return False
        topic = next(
            (item for item in metadata.topics if item.name == self.config.topic_name),
            None,
        )
        if topic is None:
            self._set_state("retrying", "topic_not_found")
            return False
        identity = topic.identity
        if not isinstance(identity, str) or not identity.strip():
            try:
                history = self._repository(
                    lambda repository, _: repository.has_durable_history(
                        self.config.connection_id, self.config.topic_name
                    )
                )
            except SQLAlchemyError:
                self._set_state("retrying", "storage_unavailable")
                return False
            self._set_state(
                "stopped",
                "topic_identity_unavailable_after_history"
                if history
                else "topic_identity_unavailable",
            )
            return False
        stored = self.config.kafka_topic_identity
        cluster_id = metadata.cluster_identity
        if not isinstance(cluster_id, str) or not cluster_id.strip():
            self._set_state("stopped", "cluster_identity_unavailable")
            return False
        try:
            def read_history(repository, _):
                with span(self.timing, "bind_cluster"):
                    bound = repository.bind_cluster(self.config.connection_id, cluster_id)
                if not bound:
                    return False, False, None
                with span(self.timing, "legacy_history"):
                    legacy = repository.has_legacy_history(
                        self.config.connection_id, self.config.topic_name
                    )
                with span(self.timing, "durable_topic_identities"):
                    history = repository.durable_topic_history(self.config.source_id, identity)
                return True, legacy, history

            with span(self.timing, "topic_safety_history"):
                bound, legacy, history = self._repository(read_history)
        except SQLAlchemyError:
            self._set_state("retrying", "storage_unavailable")
            return False
        if not bound:
            self._set_state("stopped", "cluster_identity_conflict")
            return False
        if legacy:
            self._set_state("stopped", "legacy_topic_identity_unknown")
            return False
        if stored is not None and stored != identity:
            try:
                def archive(repository, session):
                    changed = repository.archive_recreated(
                        self.config.source_id, stored, identity
                    )
                    if changed:
                        session.commit()
                    else:
                        session.rollback()
                    return changed

                archived = self._repository(archive)
            except SQLAlchemyError:
                self._set_state("retrying", "storage_unavailable")
                return False
            self._set_state("stopped", "topic_recreated" if archived else "source_configuration_changed")
            return False
        if history.has_any and (stored is None or history.has_foreign_identity):
            self._set_state("stopped", "topic_identity_history_mismatch")
            return False
        if stored == identity:
            return True

        def store_identity(repository, session) -> bool:
            changed = repository.set_topic_identity_if_current(
                self.config.source_id, stored, identity
            )
            if changed:
                session.commit()
            else:
                session.rollback()
            return changed

        try:
            changed = self._repository(store_identity)
        except SQLAlchemyError:
            self._set_state("retrying", "storage_unavailable")
            return False
        if not changed:
            self._set_state("stopped", "source_configuration_changed")
            return False
        self.config = replace(self.config, kafka_topic_identity=identity)
        return True

    def _assign(self, event: KafkaAssignment) -> bool:
        if event.topic != self.config.topic_name or not self._topic_is_safe():
            if self.state.status == "stopped":
                self.stop_requested.set()
            return False
        assert self.consumer is not None
        requested = tuple(
            KafkaPartition(self.config.topic_name, partition, 0)
            for partition in event.partitions
        )
        try:
            committed = self.consumer.committed(requested, self.metadata_timeout)
            positions: list[KafkaPartition] = []
            initial_positions: list[KafkaPartition] = []
            retry_assignment = False
            for partition, position in zip(requested, committed, strict=True):
                if partition.partition in self.stopped_partitions:
                    continue
                partition_retry = False
                low, high = self.consumer.watermarks(
                    partition.topic, partition.partition, self.metadata_timeout
                )
                try:
                    known_end = self._repository(
                        lambda repository, _, part=partition.partition: repository.known_gap_end(
                            self.config.connection_id,
                            self.config.kafka_topic_identity,
                            part,
                        )
                    )
                except SQLAlchemyError:
                    self._set_state("retrying", "retention_history_unavailable")
                    retry_assignment = True
                    continue
                if known_end is not None and low < known_end:
                    self._stop_partition(partition.partition, "retention_watermark_regressed")
                    continue
                initial_commit = False
                if position is None:
                    try:
                        history = self._repository(
                            lambda repository, _, partition_number=partition.partition: repository.has_durable_history(
                                self.config.connection_id,
                                self.config.topic_name,
                                partition_number,
                                self.config.kafka_topic_identity,
                            )
                        )
                    except SQLAlchemyError:
                        self._set_state("retrying", "retention_history_unavailable")
                        retry_assignment = True
                        continue
                    if history:
                        self._stop_partition(partition.partition, "position_unknown_after_history")
                        continue
                    position = low
                    initial_commit = high - low >= _FAST_LAG_THRESHOLD
                if low < 0 or high < low or position > high:
                    self._stop_partition(partition.partition, "position_outside_available_range")
                    continue
                while position < low:
                    try:
                        recorded = self._repository(
                            lambda repository, _, part=partition.partition, start=position, end=low: repository.record_retention_gap(
                                self.config.source_id,
                                self.config.kafka_topic_identity,
                                part,
                                start,
                                end,
                            )
                        )
                    except RetentionGapConflict:
                        self._stop_partition(partition.partition, "retention_watermark_regressed")
                        break
                    except SQLAlchemyError:
                        self._set_state("retrying", "retention_gap_storage_unavailable")
                        retry_assignment = True
                        partition_retry = True
                        break
                    if not recorded:
                        self._set_state("stopped", "source_configuration_changed")
                        self.stop_requested.set()
                        return False
                    position = low
                    low, high = self.consumer.watermarks(
                        partition.topic, partition.partition, self.metadata_timeout
                    )
                    if low < 0 or high < low:
                        self._stop_partition(partition.partition, "position_outside_available_range")
                        break
                    if low < position:
                        self._stop_partition(partition.partition, "retention_watermark_regressed")
                        break
                if partition_retry:
                    continue
                if partition.partition in self.stopped_partitions:
                    continue
                if low < 0 or high < low or position > high:
                    self._stop_partition(partition.partition, "position_outside_available_range")
                    continue
                positions.append(
                    KafkaPartition(partition.topic, partition.partition, position)
                )
                if initial_commit:
                    initial_positions.append(positions[-1])
            if positions:
                self.consumer.assign(tuple(positions))
            if initial_positions:
                # A high-backlog first assignment must survive rebalance before its
                # first batch finishes. This acknowledges no records below low.
                self.consumer.commit(tuple(initial_positions), self.metadata_timeout)
            self._replace_expected_offsets({
                item.partition: item.offset for item in positions
            })
            if not retry_assignment:
                if not positions and self.stopped_partitions:
                    self._set_state("stopped", "all_partitions_stopped")
                    self.stop_requested.set()
                else:
                    if not self.stopped_partitions:
                        self._end_processing_stop()
                    self._set_state("waiting", "some_partitions_stopped" if self.stopped_partitions else None)
            return not retry_assignment
        except KafkaConsumerError as error:
            self._set_state("retrying", kafka_consumer_reason("position", error))
            return False

    def _stop_partition(self, partition: int, reason: str) -> None:
        self._worker_instance = uuid4()
        with self._state_lock:
            self.stopped_partitions[partition] = reason
        self._record_processing_stop()
        LOGGER.error(
            "kafka_partition_stopped",
            extra={"source_id": str(self.config.source_id), "partition": partition, "reason": reason},
        )

    def _block(self, message: KafkaMessage, action: str) -> None:
        assert self.consumer is not None
        self._worker_instance = uuid4()
        partition = KafkaPartition(message.topic, message.partition, message.offset)
        self.blocked[message.partition] = (
            partition,
            action,
            monotonic() + self.retry_delay,
        )
        try:
            self.consumer.pause((partition,))
        except KafkaConsumerError as error:
            self._set_state("retrying", kafka_consumer_reason("pause", error))

    def _retry_blocked(self) -> None:
        if self.consumer is None:
            return
        for partition, (marker, action, due) in tuple(self.blocked.items()):
            if due > monotonic():
                continue
            try:
                if action == "commit":
                    if not self._topic_is_safe():
                        if self.state.status == "stopped":
                            self.stop_requested.set()
                            return
                        self.blocked[partition] = (
                            marker, action, monotonic() + self.retry_delay
                        )
                        continue
                    self.consumer.commit(
                        (KafkaPartition(marker.topic, partition, marker.offset + 1),),
                        self.metadata_timeout,
                    )
                    self._set_expected_offset(partition, marker.offset + 1)
                else:
                    self.consumer.seek(marker)
                self.consumer.resume((marker,))
                del self.blocked[partition]
                self._set_state("waiting")
            except KafkaConsumerError as error:
                self.blocked[partition] = (
                    marker,
                    action,
                    monotonic() + self.retry_delay,
                )
                operation = "commit" if action == "commit" else "position"
                self._set_state("retrying", kafka_consumer_reason(operation, error))

    def _maybe_enable_fast(self) -> None:
        if (self.fast_mode or self.consumer is None or not self.expected_offsets
                or self.blocked or self.buffered or self.gap_paused
                or monotonic() < self._next_fast_check):
            return
        self._next_fast_check = monotonic() + 1.0
        try:
            backlog = max(
                self.consumer.watermarks(self.config.topic_name, part, self.metadata_timeout)[1] - offset
                for part, offset in self.expected_offsets.items()
            )
        except KafkaConsumerError:
            return
        if backlog < _FAST_LAG_THRESHOLD:
            return
        self.fast_executor = ThreadPoolExecutor(
            max_workers=min(3, len(self.expected_offsets)),
            thread_name_prefix=f"ingest-{self.config.source_id}",
        )
        self.fast_mode = True
        LOGGER.info("kafka_batch_processing_enabled", extra={
            "source_id": str(self.config.source_id), "lag": backlog,
            "batch_limit": MAX_PROCESSING_BATCH, "queue_limit": _FAST_QUEUE_LIMIT,
        })

    def _process_batch(
        self, messages: tuple[KafkaMessage, ...], config: ConsumerSourceConfig
    ) -> tuple[ProcessMessageResult, ...]:
        with _PROCESSING_SLOTS, self.session_factory() as session:
            service: DurableProcessingService = DurableProcessingServiceImpl(
                SqlAlchemyProcessingRepository(session),
                SqlAlchemyUnitOfWork(session),
                self.engine,
                capture_guard=CaptureGuard(
                    SqlAlchemyCaptureStateRepository(session),
                    PostgreSQLReplicationSlotAdapter(session),
                ),
                timing=self.timing,
            )
            records = []
            for message in messages:
                delivery, rejected_size = _managed_metadata(message, config.source_id)
                records.append(ProcessingInput(
                    KafkaCoordinates(
                        connection_id=config.connection_id,
                        topic=message.topic,
                        partition=message.partition,
                        offset=message.offset,
                        kafka_topic_identity=config.kafka_topic_identity,
                    ),
                    message.value, message.received_at, rejected_size, delivery,
                ))
            records = tuple(records)
            with span(self.timing, "process_batch_total"):
                if (len(records) == 1 and
                        len(records[0].payload or b"") > MAX_PROCESSING_BATCH_BYTES):
                    item = records[0]
                    return (service.process(config.source_id, item.coordinates,
                                            item.payload, item.received_at,
                                            item.rejected_size, item.delivery),)
                return service.process_batch(config.source_id, records)

    def _fast_pause(self, partition: int, offset: int) -> None:
        if partition in self.fast_paused:
            return
        assert self.consumer is not None
        # A failed pause can still have taken effect at the broker adapter.
        # Either way, a discarded message needs a later seek and resume.
        self.fast_paused.add(partition)
        try:
            self.consumer.pause((KafkaPartition(self.config.topic_name, partition, offset),))
        except KafkaConsumerError as error:
            self._set_state("retrying", kafka_consumer_reason("pause", error))

    def _fast_resume(self, partition: int) -> None:
        owned_count, owned_bytes = self._fast_owned()
        if (partition not in self.fast_paused or partition in self.fast_retry_due
                or partition in self.gap_paused
                or len(self.fast_queues.get(partition, ())) > MAX_PROCESSING_BATCH
                or owned_count >= _FAST_SOURCE_MESSAGE_LIMIT
                or owned_bytes >= _FAST_SOURCE_BYTES):
            return
        assert self.consumer is not None
        queue = self.fast_queues.get(partition)
        flight = self.fast_flights.get(partition)
        next_offset = (queue[-1].offset + 1 if queue else
                       flight.messages[-1].offset + 1 if flight else
                       self.expected_offsets[partition])
        marker = KafkaPartition(self.config.topic_name, partition, next_offset)
        try:
            # A normal capacity pause preserves the consumer position. Seek only
            # if a message arrived after the bounded queue had to discard it.
            if partition in self.fast_reseek:
                self.consumer.seek(marker)
            self.consumer.resume((marker,))
            self.fast_paused.remove(partition)
            self.fast_reseek.discard(partition)
        except KafkaConsumerError as error:
            self._set_state("retrying", kafka_consumer_reason("position", error))

    def _fast_owned(self) -> tuple[int, int]:
        retained = (
            [item for queue in self.fast_queues.values() for item in queue]
            + [item for flight in self.fast_flights.values() for item in flight.messages]
            + [item for messages in self.buffered.values() for item in messages.values()]
        )
        return len(retained), sum(len(item.value or b"") for item in retained)

    def _fast_can_hold(self, message: KafkaMessage) -> bool:
        count, size = self._fast_owned()
        return (count < _FAST_SOURCE_MESSAGE_LIMIT
                and size + len(message.value or b"") <= _FAST_SOURCE_BYTES)

    def _buffer_rewind(self, partition: int) -> None:
        """Drop unaccepted prefetch and replay from the durable offset."""
        assert self.consumer is not None
        self.buffered[partition].clear()
        self.buffer_reseek.add(partition)
        if partition in self.gap_paused:
            return
        self.gap_paused.add(partition)
        offset = self.expected_offsets.get(partition, 0)
        try:
            self.consumer.pause((KafkaPartition(self.config.topic_name, partition, offset),))
        except KafkaConsumerError as error:
            self._set_state("retrying", kafka_consumer_reason("pause", error))

    def _buffer_message(self, message: KafkaMessage) -> None:
        message = _bounded_message(message)
        partition = message.partition
        if partition in self.stopped_partitions or partition in self.buffer_reseek:
            return
        messages = self.buffered[partition]
        if message.offset in messages:
            return
        if not self._fast_can_hold(message):
            self._buffer_rewind(partition)
            return
        messages[message.offset] = message

    def _fast_message(self, message: KafkaMessage) -> None:
        message = _bounded_message(message)
        partition = message.partition
        if partition in self.stopped_partitions or partition in self.fast_retry_due:
            return
        expected = self.expected_offsets.get(partition)
        if expected is None:
            if self._fast_can_hold(message):
                self.buffered[partition].setdefault(message.offset, message)
            return
        flight = self.fast_flights.get(partition)
        if flight is not None:
            expected = flight.messages[-1].offset + 1
        queue = self.fast_queues.get(partition)
        if queue:
            expected = queue[-1].offset + 1
        if message.offset < expected:
            return
        if self.sparse_seek_pending.get(partition) == message.offset:
            self.sparse_seek_pending.pop(partition, None)
            self.fast_sparse_deadline.pop(partition, None)
        if message.offset > expected:
            if self.sparse_seek_pending.get(partition) == expected:
                # A seek may follow prefetched later offsets. Keep polling for
                # the requested offset; a real sparse range fails at the deadline.
                self.fast_sparse_deadline.setdefault(
                    partition, monotonic() + _FAST_SPARSE_SEEK_SECONDS
                )
                return
            if not self.buffered[partition] and not self._fast_can_hold(message):
                self.fast_reseek.add(partition)
                self._fast_pause(partition, expected)
                return
            if not self.buffered[partition]:
                self.buffered[partition][message.offset] = message
            if partition not in self.gap_paused:
                self._fast_pause(partition, expected)
                self.gap_paused.add(partition)
            return
        if (not self._fast_can_hold(message)
                or (queue is not None and (len(queue) >= _FAST_QUEUE_LIMIT
                or (queue and sum(len(item.value or b"") for item in queue)
                    + len(message.value or b"") > _FAST_QUEUE_BYTES)))):
            self.fast_reseek.add(partition)
            self._fast_pause(partition, expected)
            return
        queue = self.fast_queues[partition]
        if not queue:
            self.fast_first_seen[partition] = monotonic()
        queue.append(message)
        if (len(queue) >= _FAST_QUEUE_LIMIT
                or sum(len(item.value or b"") for item in queue) >= _FAST_QUEUE_BYTES):
            self._fast_pause(partition, message.offset + 1)

    def _fast_fail(self, partition: int, first: KafkaMessage, reason: str) -> None:
        self.fast_flights.pop(partition, None)
        self.fast_queues.pop(partition, None)
        self.fast_first_seen.pop(partition, None)
        self.buffered.pop(partition, None)
        self.gap_paused.discard(partition)
        self.fast_retry_due[partition] = (first.offset, monotonic() + self.retry_delay)
        self._worker_instance = uuid4()
        self._set_state("retrying", reason)
        self._fast_pause(partition, first.offset)

    def _fast_tick(self) -> None:
        if not self.fast_mode or self.consumer is None:
            return
        now = monotonic()
        for partition, deadline in tuple(self.fast_sparse_deadline.items()):
            if now < deadline:
                continue
            expected = self.sparse_seek_pending.get(partition)
            self.fast_sparse_deadline.pop(partition, None)
            if expected is None or partition in self.stopped_partitions:
                continue
            if not self._topic_is_safe():
                self.fast_sparse_deadline[partition] = monotonic() + _FAST_SPARSE_SEEK_SECONDS
                continue
            try:
                low, high = self.consumer.watermarks(
                    self.config.topic_name, partition, self.metadata_timeout
                )
            except KafkaConsumerError:
                self.fast_sparse_deadline[partition] = monotonic() + _FAST_SPARSE_SEEK_SECONDS
                continue
            if low > expected or high <= expected:
                # A moved low watermark requires the ordinary durable retention
                # gap path. No available later record means absence is unproven.
                if low > expected:
                    self.sparse_seek_pending.pop(partition, None)
                else:
                    self.fast_sparse_deadline[partition] = monotonic() + _FAST_SPARSE_SEEK_SECONDS
                continue
            self._stop_partition(partition, "offset_missing_within_watermarks")
            self.buffered.pop(partition, None)
            self.fast_queues.pop(partition, None)
            self.fast_first_seen.pop(partition, None)
            self.sparse_seek_pending.pop(partition, None)
            self.gap_paused.discard(partition)
            try:
                self.consumer.pause((KafkaPartition(self.config.topic_name, partition, expected),))
                self.fast_paused.add(partition)
            except KafkaConsumerError as error:
                self._set_state("retrying", kafka_consumer_reason("pause", error))
            if len(self.stopped_partitions) == len(self.expected_offsets):
                self._set_state("stopped", "all_partitions_stopped")
                self.stop_requested.set()
                return
        for partition, flight in tuple(self.fast_flights.items()):
            if not flight.future.done() or now < flight.retry_at:
                continue
            try:
                results = flight.future.result()
                if len(results) != len(flight.messages):
                    raise ProcessingSystemError("processing_batch_result_count_invalid")
            except ProcessingConfigurationError:
                self._set_state("stopped", "processing_configuration_invalid")
                self.stop_requested.set()
                return
            except (ProcessingStorageError, ProcessingSystemError) as error:
                reason = str(error)
                if not reason.startswith("availability_capture_"):
                    reason = "processing_not_durable"
                self._fast_fail(partition, flight.messages[0], reason)
                continue
            except Exception:  # Unknown DB outcome must be retried.
                LOGGER.exception("kafka_batch_processing_failed", extra={"source_id": str(self.config.source_id)})
                self._fast_fail(partition, flight.messages[0], "processing_not_durable")
                continue
            if not self._topic_is_safe():
                if self.state.status == "stopped":
                    self.stop_requested.set()
                    return
                flight.retry_at = monotonic() + self.retry_delay
                continue
            last = flight.messages[-1]
            try:
                with span(self.timing, "kafka_commit_total"):
                    self.consumer.commit(
                        (KafkaPartition(last.topic, partition, last.offset + 1),),
                        self.metadata_timeout,
                    )
            except KafkaConsumerError as error:
                self._set_state("retrying", kafka_consumer_reason("commit", error))
                flight.retry_at = monotonic() + self.retry_delay
                continue
            self._set_expected_offset(partition, last.offset + 1)
            del self.fast_flights[partition]
            self._set_state("waiting")
            if self.timing is not None:
                for result in results:
                    self.timing.completed(result.outcome)
            self._fast_resume(partition)
        for partition, (offset, due) in tuple(self.fast_retry_due.items()):
            if now < due:
                continue
            if not self._topic_is_safe():
                if self.state.status == "stopped":
                    self.stop_requested.set()
                    return
                self.fast_retry_due[partition] = (offset, monotonic() + self.retry_delay)
                continue
            marker = KafkaPartition(self.config.topic_name, partition, offset)
            try:
                self.consumer.seek(marker)
                self.consumer.resume((marker,))
                self.fast_paused.discard(partition)
                self.fast_reseek.discard(partition)
                del self.fast_retry_due[partition]
                self._set_state("waiting")
            except KafkaConsumerError as error:
                self.fast_retry_due[partition] = (offset, monotonic() + self.retry_delay)
                self._set_state("retrying", kafka_consumer_reason("position", error))
        for partition, queue in tuple(self.fast_queues.items()):
            if partition in self.fast_flights or partition in self.fast_retry_due or not queue:
                continue
            if (len(queue) < MAX_PROCESSING_BATCH
                    and now - self.fast_first_seen[partition] < _FAST_BATCH_WAIT_SECONDS):
                continue
            if not self._topic_is_safe():
                if self.state.status == "stopped":
                    self.stop_requested.set()
                return
            batch: list[KafkaMessage] = []
            total_bytes = 0
            while queue and len(batch) < MAX_PROCESSING_BATCH:
                size = len(queue[0].value or b"")
                if batch and total_bytes + size > MAX_PROCESSING_BATCH_BYTES:
                    break
                message = queue.popleft()
                batch.append(message)
                total_bytes += size
            if queue:
                self.fast_first_seen[partition] = monotonic()
            else:
                del self.fast_queues[partition]
                self.fast_first_seen.pop(partition, None)
            assert self.fast_executor is not None
            self.fast_flights[partition] = _BatchFlight(
                tuple(batch), self.fast_executor.submit(self._process_batch, tuple(batch), self.config),
            )
            self._set_state("processing")
            self._fast_resume(partition)
        for partition in tuple(self.fast_paused):
            self._fast_resume(partition)

    def _record_timing_state(self) -> None:
        if self.timing is None or monotonic() < self._next_timing_state:
            return
        self._next_timing_state = monotonic() + 5
        logging.getLogger("uvicorn.error").info("ingest_worker_state %s", json.dumps({
            "source_id": str(self.config.source_id),
            "status": self.state.status,
            "expected": self.expected_offsets,
            "queues": {part: (len(queue), queue[0].offset, queue[-1].offset)
                       for part, queue in self.fast_queues.items() if queue},
            "flights": {part: (flight.messages[0].offset, flight.messages[-1].offset,
                               flight.future.done()) for part, flight in self.fast_flights.items()},
            "paused": sorted(self.fast_paused),
            "reseek": sorted(self.fast_reseek),
            "gap_paused": sorted(self.gap_paused),
            "sparse_seek": self.sparse_seek_pending,
            "buffered": {part: sorted(messages)[:3] for part, messages in self.buffered.items()},
            "retry": sorted(self.fast_retry_due),
        }, separators=(",", ":")))

    def _fast_reset(self) -> None:
        for flight in self.fast_flights.values():
            try:
                flight.future.result()
            except Exception:
                LOGGER.exception("kafka_batch_processing_reset_failed", extra={"source_id": str(self.config.source_id)})
        self.fast_flights.clear()
        self.fast_queues.clear()
        self.fast_first_seen.clear()
        self.fast_paused.clear()
        self.fast_reseek.clear()
        self.fast_retry_due.clear()
        self.fast_sparse_deadline.clear()
        self.sparse_seek_pending.clear()
        self.fast_mode = False
        if self.fast_executor is not None:
            self.fast_executor.shutdown(wait=True, cancel_futures=True)
            self.fast_executor = None

    def _handle_message(self, message: KafkaMessage) -> None:
        message = _bounded_message(message)
        if self.fast_mode:
            self._fast_message(message)
            return
        if message.partition in self.stopped_partitions:
            return
        if message.partition in self.buffer_reseek:
            return
        expected = self.expected_offsets.get(message.partition)
        if (
            expected is not None
            and message.offset > expected
            and self.sparse_seek_pending.get(message.partition) == expected
        ):
            self._stop_partition(message.partition, "offset_missing_within_watermarks")
            assert self.consumer is not None
            self.consumer.pause((KafkaPartition(message.topic, message.partition, expected),))
            self.buffered.pop(message.partition, None)
            self.sparse_seek_pending.pop(message.partition, None)
            if len(self.stopped_partitions) == len(self.expected_offsets):
                self._set_state("stopped", "all_partitions_stopped")
                self.stop_requested.set()
            return
        if expected is not None and message.offset == expected:
            self.sparse_seek_pending.pop(message.partition, None)
        if expected is None or message.offset > expected or message.partition in self.blocked:
            self._buffer_message(message)
            if message.partition in self.buffer_reseek:
                return
            if expected is not None and message.offset > expected and message.partition not in self.gap_paused:
                assert self.consumer is not None
                self.gap_paused.add(message.partition)
                try:
                    self.consumer.pause((KafkaPartition(message.topic, message.partition, message.offset),))
                except KafkaConsumerError as error:
                    self._set_state("retrying", kafka_consumer_reason("pause", error))
            return
        if message.offset < expected:
            return
        self._set_state("processing")
        self._process(message)

    def _drain_buffered(self) -> bool:
        for partition, messages in tuple(self.buffered.items()):
            if partition in self.stopped_partitions:
                del self.buffered[partition]
                continue
            if partition in self.blocked:
                continue
            if self.gap_retry_due.get(partition, 0) > monotonic():
                continue
            expected = self.expected_offsets.get(partition)
            if expected is not None:
                for old_offset in tuple(messages):
                    if old_offset < expected:
                        del messages[old_offset]
            if (self.fast_mode and (partition in self.fast_flights
                                    or self.fast_queues.get(partition)
                                    or partition in self.fast_retry_due)):
                # A continuous stream may never go idle. Already confirmed
                # prefetch must not suppress checkpoints for the entire source.
                # Keep the buffer sentinel when seek/resume is still required.
                if (expected is not None and not messages and partition not in self.gap_paused
                        and partition not in self.buffer_reseek):
                    del self.buffered[partition]
                continue
            if not messages:
                if partition in self.gap_paused and expected is not None:
                    if partition in self.buffer_reseek:
                        count, size = self._fast_owned()
                        if count >= _FAST_SOURCE_MESSAGE_LIMIT or size >= _FAST_SOURCE_BYTES:
                            continue
                    assert self.consumer is not None
                    marker = KafkaPartition(self.config.topic_name, partition, expected)
                    try:
                        self.consumer.seek(marker)
                        self.consumer.resume((marker,))
                    except KafkaConsumerError as error:
                        self._set_state("retrying", kafka_consumer_reason("position", error))
                        self.gap_retry_due[partition] = monotonic() + self.retry_delay
                        continue
                    self.gap_paused.remove(partition)
                    self.buffer_reseek.discard(partition)
                    self.fast_paused.discard(partition)
                    self.fast_reseek.discard(partition)
                    self.sparse_seek_pending.pop(partition, None)
                    self.fast_sparse_deadline.pop(partition, None)
                    self.gap_retry_due.pop(partition, None)
                if expected is not None or partition not in self.buffer_reseek:
                    del self.buffered[partition]
                continue
            if expected is not None and messages and min(messages) > expected:
                if self.sparse_seek_pending.get(partition) == expected:
                    continue
                assert self.consumer is not None
                try:
                    low, high = self.consumer.watermarks(
                        self.config.topic_name, partition, self.metadata_timeout
                    )
                    known_end = self._repository(
                        lambda repository, _, part=partition: repository.known_gap_end(
                            self.config.connection_id,
                            self.config.kafka_topic_identity,
                            part,
                        )
                    )
                    if known_end is not None and low < known_end:
                        self._stop_partition(partition, "retention_watermark_regressed")
                        self.consumer.pause((KafkaPartition(self.config.topic_name, partition, expected),))
                        del self.buffered[partition]
                        if len(self.stopped_partitions) == len(self.expected_offsets):
                            self._set_state("stopped", "all_partitions_stopped")
                            self.stop_requested.set()
                            return False
                        continue
                    if low < 0 or high < low or expected > high:
                        self._stop_partition(partition, "position_outside_available_range")
                        self.consumer.pause((KafkaPartition(self.config.topic_name, partition, expected),))
                        del self.buffered[partition]
                        if len(self.stopped_partitions) == len(self.expected_offsets):
                            self._set_state("stopped", "all_partitions_stopped")
                            self.stop_requested.set()
                            return False
                        continue
                    recovered = max(expected, low)
                    if low > expected:
                        recorded = self._repository(
                            lambda repository, _, start=expected, end=low, part=partition: repository.record_retention_gap(
                                self.config.source_id,
                                self.config.kafka_topic_identity,
                                part, start, end,
                            )
                        )
                        if not recorded:
                            self._set_state("stopped", "source_configuration_changed")
                            self.stop_requested.set()
                            return False
                    self.consumer.seek(KafkaPartition(self.config.topic_name, partition, recovered))
                    if partition in self.gap_paused:
                        self.consumer.resume((KafkaPartition(self.config.topic_name, partition, recovered),))
                        self.gap_paused.remove(partition)
                        self.fast_paused.discard(partition)
                        self.fast_reseek.discard(partition)
                    if low <= expected:
                        self.sparse_seek_pending[partition] = expected
                        if self.fast_mode:
                            self.fast_sparse_deadline[partition] = (
                                monotonic() + _FAST_SPARSE_SEEK_SECONDS
                            )
                    self._set_expected_offset(partition, recovered)
                    expected = recovered
                    for old_offset in tuple(messages):
                        if old_offset < recovered:
                            del messages[old_offset]
                    self.gap_retry_due.pop(partition, None)
                except RetentionGapConflict:
                    self._stop_partition(partition, "retention_watermark_regressed")
                    del self.buffered[partition]
                    continue
                except (SQLAlchemyError, KafkaConsumerError):
                    self._set_state("retrying", "gap_recovery_unavailable")
                    self.gap_retry_due[partition] = monotonic() + self.retry_delay
                    continue
            message = messages.pop(expected, None) if expected is not None else None
            if message is not None:
                if not self._topic_is_safe():
                    messages[message.offset] = message
                    return False
                self._handle_message(message)
            if not messages:
                del self.buffered[partition]
        return True

    def _process(self, message: KafkaMessage) -> None:
        assert self.consumer is not None
        try:
            delivery, rejected_size = _managed_metadata(message, self.config.source_id)
            with self.session_factory() as session:
                service: DurableProcessingService = DurableProcessingServiceImpl(
                    SqlAlchemyProcessingRepository(session),
                    SqlAlchemyUnitOfWork(session),
                    self.engine,
                    capture_guard=CaptureGuard(SqlAlchemyCaptureStateRepository(session),
                                               PostgreSQLReplicationSlotAdapter(session)),
                    timing=self.timing,
                )
                with span(self.timing, "process_total"):
                    result = service.process(
                        self.config.source_id,
                        coordinates=KafkaCoordinates(
                            connection_id=self.config.connection_id,
                            topic=message.topic,
                            partition=message.partition,
                            offset=message.offset,
                            kafka_topic_identity=self.config.kafka_topic_identity,
                        ),
                        payload=message.value,
                        received_at=message.received_at,
                        rejected_size=rejected_size,
                        delivery=delivery,
                    )
            if result.outcome not in {
                "stored_complete",
                "stored_partial",
                "stored_failed",
                "already_processed",
            }:
                raise ProcessingSystemError("unexpected_processing_outcome")
        except ProcessingConfigurationError:
            if self.timing is not None:
                self.timing.completed("configuration_error")
            self._set_state("stopped", "processing_configuration_invalid")
            self.stop_requested.set()
            return
        except (ProcessingStorageError, ProcessingSystemError) as error:
            if self.timing is not None:
                self.timing.completed("processing_retry")
            reason = str(error)
            if not reason.startswith("availability_capture_"):
                reason = "processing_not_durable"
            self._set_state("retrying", reason)
            self._block(message, "process")
            return
        if not self._topic_is_safe():
            if self.timing is not None:
                self.timing.completed("topic_check_retry")
            if self.state.status == "stopped":
                self.stop_requested.set()
            else:
                self._block(message, "commit")
            return
        try:
            with span(self.timing, "kafka_commit_total"):
                self.consumer.commit(
                    (KafkaPartition(message.topic, message.partition, message.offset + 1),),
                    self.metadata_timeout,
                )
            self._set_expected_offset(message.partition, message.offset + 1)
            self._set_state("waiting")
            if self.timing is not None:
                self.timing.completed(result.outcome)
        except KafkaConsumerError as error:
            if self.timing is not None:
                self.timing.completed("commit_retry")
            self._set_state("retrying", kafka_consumer_reason("commit", error))
            self._block(message, "commit")

    def _run(self) -> None:
        try:
            while not self.stop_requested.is_set():
                if not self._topic_is_safe():
                    if self.state.status == "stopped":
                        return
                    self.stop_requested.wait(self.retry_delay)
                    continue
                try:
                    self.consumer = self.factory.create(
                        KafkaConnectionConfig(
                            self.config.bootstrap_servers,
                            self.config.security_protocol,
                        ),
                        f"diploma-source-{self.config.source_id}",
                    )
                    set_commit_timing = getattr(self.consumer, "set_commit_timing", None)
                    if self.timing is not None and callable(set_commit_timing):
                        set_commit_timing(self.timing.record)
                    self.consumer.subscribe(self.config.topic_name)
                    break
                except KafkaConsumerError as error:
                    self._set_state("retrying", kafka_consumer_reason("consumer", error))
                    self.stop_requested.wait(self.retry_delay)
            pending_assignment: KafkaAssignment | None = None
            assignment_retry_at = monotonic()
            next_identity_check = monotonic()
            while not self.stop_requested.is_set() and self.consumer is not None:
                if monotonic() >= next_identity_check:
                    if not self._topic_is_safe(full_metadata=True):
                        if self.state.status == "stopped":
                            return
                        self.stop_requested.wait(self.retry_delay)
                        continue
                    next_identity_check = monotonic() + max(self.poll_timeout, self.retry_delay, 1)
                self._fast_tick()
                if self.stop_requested.is_set():
                    return
                self._retry_blocked()
                if not self._drain_buffered():
                    if self.state.status == "stopped":
                        return
                    self.stop_requested.wait(self.retry_delay)
                    continue
                if pending_assignment is not None and monotonic() >= assignment_retry_at:
                    if self.fast_mode:
                        self._fast_reset()
                    if self._assign(pending_assignment):
                        pending_assignment = None
                    elif not self.stop_requested.is_set():
                        assignment_retry_at = monotonic() + self.retry_delay
                        if not self.expected_offsets:
                            self.stop_requested.wait(self.retry_delay)
                    continue
                if pending_assignment is not None and not self.expected_offsets:
                    self.stop_requested.wait(self.retry_delay)
                    continue
                self._maybe_enable_fast()
                if (pending_assignment is None and self.expected_offsets
                        and monotonic() >= self._next_checkpoint):
                    self._next_checkpoint = monotonic() + 5
                    self._record_checkpoint()
                try:
                    timeout = min(self.poll_timeout, _FAST_POLL_SECONDS) if (
                        self.fast_queues or self.fast_flights or self.fast_retry_due
                    ) else self.poll_timeout
                    event = self.consumer.poll(timeout)
                except KafkaConsumerError as error:
                    self._set_state("retrying", kafka_consumer_reason("poll", error))
                    self.fast_sparse_deadline.clear()
                    self.stop_requested.wait(self.retry_delay)
                    continue
                if event is None:
                    if self.timing is not None:
                        self.timing.flush()
                        self._record_timing_state()
                    continue
                if isinstance(event, KafkaAssignment):
                    pending_assignment = event
                    assignment_retry_at = monotonic()
                elif isinstance(event, KafkaRevocation):
                    self._worker_instance = uuid4()
                    self._fast_reset()
                    self.blocked.clear()
                    self.buffered.clear()
                    self._clear_expected_offsets()
                    self.gap_paused.clear()
                    self.buffer_reseek.clear()
                    self.gap_retry_due.clear()
                    self.sparse_seek_pending.clear()
                    try:
                        self.consumer.unassign()
                    except KafkaConsumerError as error:
                        self._set_state("retrying", kafka_consumer_reason("revoke", error))
                    self._set_state("waiting")
                elif isinstance(event, KafkaMessage) and event.topic == self.config.topic_name:
                    if self.fast_mode or self._topic_is_safe():
                        self._handle_message(event)
                    elif self.state.status == "stopped":
                        return
                    else:
                        self._buffer_message(event)
        except Exception:
            self._record_processing_stop()
            LOGGER.exception(
                "kafka_consumer_unexpected_failure",
                extra={"source_id": str(self.config.source_id)},
            )
            self._set_state("stopped", "consumer_runtime_failure")
        finally:
            self._fast_reset()
            if self.timing is not None:
                self.timing.flush(force=True)
            self._record_processing_stop()
            if self.consumer is not None:
                try:
                    self.consumer.close()
                except Exception:  # noqa: BLE001 -- best-effort shutdown only.
                    LOGGER.warning("kafka_consumer_close_failed", extra={"source_id": str(self.config.source_id)})
            if self.state.status != "stopped":
                self._set_state("stopped", "stopped_by_lifecycle")


class KafkaSourceSupervisor:
    def __init__(
        self,
        session_factory: sessionmaker[Session],
        engine,
        metadata_client: KafkaMetadataClient,
        factory: KafkaConsumerFactory,
        metadata_timeout: float,
        poll_timeout: float,
        retry_delay: float,
        sync_interval: float,
    ) -> None:
        self.session_factory = session_factory
        self.engine = engine
        self.metadata_client = metadata_client
        self.factory = factory
        self.metadata_timeout = metadata_timeout
        self.poll_timeout = poll_timeout
        self.retry_delay = retry_delay
        self.sync_interval = sync_interval
        self._stop = Event()
        self._wake = Event()
        self._thread: Thread | None = None
        self._lock = RLock()
        self._workers: dict[UUID, _SourceWorker] = {}

    def start(self) -> None:
        with self._lock:
            if self._thread is not None:
                return
            self._thread = Thread(
                target=self._run, name="kafka-source-supervisor", daemon=False
            )
            self._thread.start()

    def wake(self) -> None:
        self._wake.set()

    def stop_source(self, source_id: UUID) -> None:
        with self._lock:
            worker = self._workers.get(source_id)
        if worker is not None:
            worker.stop(lifecycle=True)
        self.wake()

    def diagnostic_snapshots(
        self,
    ) -> dict[UUID, tuple[ConsumerWorkerState, tuple[tuple[int, str], ...], tuple[int, ...], bool]] | None:
        with self._lock:
            if self._thread is None or not self._thread.is_alive() or self._stop.is_set():
                return None
            workers = tuple(self._workers.items())
        return {source_id: (*worker.diagnostic_snapshot(), worker.is_alive)
                for source_id, worker in workers}

    def diagnostic_overview_snapshots(
        self,
    ) -> dict[UUID, tuple[ConsumerWorkerState, bool, bool]] | None:
        """Return compact current-process states; one entry per supervised source."""
        with self._lock:
            if self._thread is None or not self._thread.is_alive() or self._stop.is_set():
                return None
            workers = tuple(self._workers.items())
        return {
            source_id: worker.diagnostic_overview_snapshot()
            for source_id, worker in workers
        }

    def stop(self) -> bool:
        self._stop.set()
        self.wake()
        with self._lock:
            workers = tuple(self._workers.values())
            thread = self._thread
        for worker in workers:
            worker.stop()
        deadline = monotonic() + self.metadata_timeout + self.poll_timeout + self.retry_delay + 1
        stopped = True
        for worker in workers:
            stopped = worker.join(max(0, deadline - monotonic())) and stopped
        if thread is not None:
            thread.join(max(0, deadline - monotonic()))
        stopped = stopped and all(not worker.is_alive for worker in workers)
        stopped = stopped and (thread is None or not thread.is_alive())
        if not stopped:
            LOGGER.critical("kafka_supervisor_shutdown_refused")
        return stopped

    def _enabled(self) -> list[ConsumerSourceConfig]:
        with self.session_factory() as session:
            return SqlAlchemyConsumerStateRepository(session).list_enabled_sources()

    def _start_worker(self, config: ConsumerSourceConfig) -> None:
        worker = _SourceWorker(
            config,
            self.session_factory,
            self.engine,
            self.metadata_client,
            self.factory,
            self.metadata_timeout,
            self.poll_timeout,
            self.retry_delay,
        )
        self._workers[config.source_id] = worker
        worker.start()

    def _sync(self) -> None:
        desired = {item.source_id: item for item in self._enabled()}
        with self._lock:
            if self._stop.is_set():
                return
            for source_id, worker in tuple(self._workers.items()):
                config = desired.get(source_id)
                if worker.stop_requested.is_set() and not worker.is_alive:
                    if (
                        worker.lifecycle_stop_requested.is_set()
                        or config is None
                        or config != worker.config
                    ):
                        del self._workers[source_id]
                        continue
                    # Keep terminal failures visible and avoid rapid restart loops.
                    continue
                if config is None or config != worker.config:
                    worker.stop()
                    if worker.join(self.poll_timeout + self.retry_delay + 1):
                        del self._workers[source_id]
                    else:
                        LOGGER.error(
                            "kafka_worker_stop_incomplete",
                            extra={"source_id": str(source_id)},
                        )
            for source_id, config in desired.items():
                if source_id not in self._workers:
                    self._start_worker(config)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self._sync()
            except Exception:
                LOGGER.exception("kafka_supervisor_sync_failed")
            self._wake.wait(self.sync_interval)
            self._wake.clear()
