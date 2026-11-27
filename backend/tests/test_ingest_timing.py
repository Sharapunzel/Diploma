"""Opt-in ingest timings preserve the real processing and Kafka paths."""

from __future__ import annotations

import json
import subprocess
import sys
from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.kafka import ConfluentKafkaConsumer, KafkaConsumerError, KafkaPartition
from app.repositories.protocols.consumers import ConsumerSourceConfig
from app.repositories.protocols.processing import KafkaCoordinates, ProcessingContext
from app.services.implementations.consumers import _SourceWorker
from app.services.implementations.ingest_timing import (
    MAX_SAMPLES_PER_STAGE,
    IngestTiming,
)
from app.services.implementations.processing import DurableProcessingServiceImpl


def test_worker_timing_requires_explicit_opt_in(monkeypatch):
    config = ConsumerSourceConfig(
        uuid4(), uuid4(), ("kafka:9092",), "SASL_PLAINTEXT",
        "synthetic-topic", "synthetic-topic-id",
    )
    monkeypatch.delenv("DIPLOMA_INGEST_TIMING", raising=False)
    worker = _SourceWorker(config, None, None, None, None, 1, 0.1, 0.1)
    assert worker.timing is None
    monkeypatch.setenv("DIPLOMA_INGEST_TIMING", "1")
    measured = _SourceWorker(config, None, None, None, None, 1, 0.1, 0.1)
    assert isinstance(measured.timing, IngestTiming)


def test_processing_timing_logs_bounded_source_summary_without_input(caplog):
    source_id, connection_id, normalizer_id = uuid4(), uuid4(), uuid4()
    context = ProcessingContext(
        connection_id=connection_id, connection_name="synthetic connection",
        source_id=source_id, source_name="synthetic source", topic="synthetic-topic",
        kafka_topic_identity="synthetic-topic-id", normalizer_id=normalizer_id,
        normalizer_name="synthetic normalizer", normalizer_version=1, rule={},
    )

    class Repository:
        def find_result(self, coordinates):
            return None

        def resolve_context(self, requested_source):
            assert requested_source == source_id
            return context

        def store_event(self, record, event):
            assert event.raw == "synthetic private payload"
            return True

    class Engine:
        def compile(self, *args, **kwargs):
            pass

        def normalize(self, *args, **kwargs):
            return SimpleNamespace(
                fluent_bit_collected_at=datetime.now(UTC), status="complete",
                ecs_data={"message": "synthetic private payload"}, diagnostics=[],
            )

    class UnitOfWork:
        def commit(self):
            pass

        def rollback(self):
            pytest.fail("unexpected rollback")

    timing = IngestTiming(source_id)
    service = DurableProcessingServiceImpl(
        Repository(), UnitOfWork(), Engine(),
        capture_guard=SimpleNamespace(status=lambda: SimpleNamespace(ready=True)),
        timing=timing,
    )
    payload = json.dumps({
        "timestamp": datetime.now(UTC).isoformat(),
        "log": "synthetic private payload",
    }).encode()
    result = service.process(
        source_id,
        KafkaCoordinates(connection_id, "synthetic-topic", 0, 1, "synthetic-topic-id"),
        payload,
        datetime.now(UTC),
    )
    timing.completed(result.outcome)
    with caplog.at_level("INFO", logger="uvicorn.error"):
        timing.flush(force=True)
    message = next(record.message for record in caplog.records
                   if record.message.startswith("ingest_benchmark_timing "))
    summary = json.loads(message.removeprefix("ingest_benchmark_timing "))
    assert summary["source_id"] == str(source_id)
    assert summary["outcomes"] == {"stored_complete": 1}
    assert set(summary["stages"]) == {
        "find_result", "resolve_context", "compile_rule", "decode_envelope",
        "normalize_rule", "capture_guard", "store_result", "db_commit",
    }
    assert "synthetic private payload" not in message
    for _ in range(MAX_SAMPLES_PER_STAGE + 1):
        timing.record("store_result", 1000)
    assert timing._stages["store_result"].count == MAX_SAMPLES_PER_STAGE + 1
    assert len(timing._stages["store_result"].samples) == MAX_SAMPLES_PER_STAGE


def test_timing_log_reaches_uvicorn_container_stream():
    script = (
        "import logging.config; from uuid import uuid4; "
        "from uvicorn.config import LOGGING_CONFIG; "
        "from app.services.implementations.ingest_timing import IngestTiming; "
        "logging.config.dictConfig(LOGGING_CONFIG); "
        "timing=IngestTiming(uuid4()); timing.record('store_result', 1000); "
        "timing.completed('stored_complete'); timing.flush(force=True)"
    )
    result = subprocess.run(
        [sys.executable, "-B", "-c", script], capture_output=True, text=True, check=True,
    )
    assert "ingest_benchmark_timing {" in result.stderr
    summary = json.loads(result.stderr.split("ingest_benchmark_timing ", 1)[1])
    assert summary["outcomes"] == {"stored_complete": 1}
    assert summary["stages"]["store_result"]["count"] == 1


def test_kafka_commit_timing_preserves_callback_acknowledgement():
    class Client:
        def commit(self, *, offsets, asynchronous):
            assert asynchronous is True
            self.offsets = offsets

        def poll(self, timeout):
            self.consumer._on_commit(None, self.offsets)

    client = Client()
    consumer = ConfluentKafkaConsumer(client)
    client.consumer = consumer
    samples = []
    consumer.set_commit_timing(lambda stage, duration: samples.append((stage, duration)))
    consumer.commit((KafkaPartition("synthetic-topic", 0, 3),), 0.2)
    assert [stage for stage, _ in samples] == [
        "kafka_commit_request", "kafka_commit_wait", "kafka_commit_ack",
    ]
    assert all(duration >= 0 for _, duration in samples)


def test_kafka_commit_timing_does_not_change_request_failure_or_new_adapter():
    from confluent_kafka import KafkaError, KafkaException

    class RequestFailureClient:
        def commit(self, **kwargs):
            raise KafkaException(KafkaError(KafkaError._ALL_BROKERS_DOWN))

    old = ConfluentKafkaConsumer(RequestFailureClient())
    samples = []
    old.set_commit_timing(lambda stage, duration: samples.append(stage))
    with pytest.raises(KafkaConsumerError) as measured_error:
        old.commit((KafkaPartition("synthetic-topic", 0, 3),), 0.2)
    assert measured_error.value.kind == "unavailable"
    assert samples == ["kafka_commit_request"]

    recreated = ConfluentKafkaConsumer(RequestFailureClient())
    assert recreated._commit_timing is None
    with pytest.raises(KafkaConsumerError) as ordinary_error:
        recreated.commit((KafkaPartition("synthetic-topic", 0, 3),), 0.2)
    assert ordinary_error.value.kind == measured_error.value.kind
    assert samples == ["kafka_commit_request"]
