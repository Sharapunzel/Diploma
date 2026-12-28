"""Explicit TASK-67 Kafka-to-PostgreSQL comparison on isolated test resources.

Run with TASK67_HISTORY_ROWS=1000000 or 5000000 and TASK67_VARIANT=before
or after via ``scripts/agent_test_profiles.py kafka-integration --pytest``.
The before variant uses the original DISTINCT repository query and removes
only migration 0055 in its disposable database. It never changes the worktree.
Install psutil==5.9.8 in the isolated test environment for this benchmark.
Use TASK67_HISTORY_ROWS=comparison for the two final-version sizes in sequence.
Use TASK67_HISTORY_ROWS=matrix to run all four cases sequentially.
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import threading
import time
from collections import Counter
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import (
    AdminClient,
    NewTopic,
    _ConsumerGroupTopicPartitions,
    _TopicCollection,
)
from sqlalchemy import event, select, text
from topic_history_plans import history_plan, plan_summary

from app.db import Database
from app.ecs import PackagedEcsCatalog
from app.kafka import ConfluentKafkaConsumerFactory, ConfluentKafkaMetadataClient
from app.kafka_security import KafkaSecurityProfile
from app.models import (
    KafkaCheckpoint,
    KafkaConnection,
    ManagedAgent,
    ManagedInput,
    ManagedTopic,
    Normalizer,
    Source,
    SourceTelemetryState,
)
from app.normalization.engine import NormalizationEngine
from app.repositories.protocols.consumers import DurableTopicHistory
from app.repositories.sqlalchemy.consumers import SqlAlchemyConsumerStateRepository
from app.repositories.sqlalchemy.managed_ingest import SqlAlchemyManagedIngestUnit
from app.repositories.sqlalchemy.telemetry import SqlAlchemyTelemetryRepository
from app.schemas.agent_ingest import IngestBatch, IngestRecord
from app.services.implementations.agent_ingest import ManagedIngestService
from app.services.implementations.consumers import KafkaSourceSupervisor, _SourceWorker
from app.services.implementations.ingest_telemetry import (
    IngestTelemetryCollector,
    IngestTelemetryReadService,
)
from app.services.implementations.wal_guard import CaptureGuard, CaptureStatus

ROOT = Path(__file__).resolve().parents[2]
BGL = ROOT / ".dev/bgl-003-full/input/BGL-full.jsonl"
RULE = ROOT / "harness/experiments/003-bgl/normalizer-full.json"
PREFIX_HASH = "b33468005adc20860d8c14777098e9b89461e3647da841f7a683a7b549dd40cb"
RATE = 350
BOUNDARIES = (30, 70, 110, 150)

ORIGIN = r"C:\isolated\BGL-full.jsonl"
SIZE = os.getenv("TASK67_HISTORY_ROWS")
CASES = ([(size, version) for size in (1_000_000, 5_000_000)
          for version in (("after",) if SIZE == "comparison" else ("before", "after"))]
         if SIZE in ("matrix", "comparison")
         else [(SIZE, os.getenv("TASK67_VARIANT"))])


def _admin_config() -> dict:
    password = Path(os.environ["KAFKA_TEST_ADMIN_PASSWORD_FILE"]).read_text(
        encoding="utf-8"
    ).strip()
    return {
        "bootstrap.servers": os.environ["KAFKA_TEST_BOOTSTRAP_SERVERS"],
        "security.protocol": os.environ["KAFKA_TEST_SECURITY_PROTOCOL"],
        "sasl.mechanisms": "SCRAM-SHA-512",
        "sasl.username": "diploma-kafka-admin",
        "sasl.password": password,
    }


def _bgl_payloads(count: int) -> list[IngestRecord]:
    if not BGL.is_file():
        raise RuntimeError(f"Read-only BGL fixture is absent: {BGL}")
    digest = hashlib.sha256()
    records = []
    with BGL.open("rb") as stream:
        for index in range(max(count, 60_000)):
            offset = stream.tell()
            line = stream.readline()
            if not line.endswith(b"\n"):
                raise RuntimeError("Incomplete BGL fixture")
            digest.update(line)
            if index < count:
                records.append(IngestRecord(
                    delivery_id=uuid5(NAMESPACE_URL, f"{PREFIX_HASH}:{offset}"),
                    timestamp="2026-12-23T00:00:00+00:00", origin_path=ORIGIN,
                    origin_offset=offset, log=line.rstrip(b"\r\n").decode("utf-8"),
                ))
            if index == 59_999 and (stream.tell() != 9_092_656
                                    or digest.hexdigest() != PREFIX_HASH):
                raise RuntimeError("Unexpected BGL prefix")
    return records


def _produce_history(topic: str, rows: int, config: dict, capsys) -> tuple[int, int, int]:
    delivered = 0
    errors = []

    def completion(error, _):
        nonlocal delivered
        if error is not None:
            errors.append(str(error))
        else:
            delivered += 1

    producer = Producer({**config, "enable.idempotence": True, "compression.type": "lz4",
                         "queue.buffering.max.messages": 200_000})
    began = time.perf_counter()
    for number in range(rows):
        while True:
            try:
                producer.produce(topic, value=b"{}", partition=number % 3,
                                 on_delivery=completion)
                break
            except BufferError:
                producer.poll(0.1)
        if number % 10_000 == 0:
            producer.poll(0)
        if number and number % 1_000_000 == 0:
            with capsys.disabled():
                print("TASK67_HISTORY_PREPARED", number, flush=True)
    deadline = time.monotonic() + 300
    while producer.flush(5) and time.monotonic() < deadline:
        pass
    if delivered != rows or errors:
        raise RuntimeError(f"Synthetic Kafka history incomplete: {delivered}/{rows}, {errors[:1]}")
    with capsys.disabled():
        print("TASK67_HISTORY_KAFKA_SECONDS", round(time.perf_counter() - began, 3), flush=True)
    return tuple((rows + 2 - partition) // 3 for partition in range(3))


def _commit_history(group: str, topic: str, highs: tuple[int, int, int], config: dict) -> None:
    consumer = Consumer({**config, "group.id": group, "enable.auto.commit": False,
                         "auto.offset.reset": "earliest"})
    try:
        consumer.subscribe([topic])
        deadline = time.monotonic() + 30
        while not consumer.assignment() and time.monotonic() < deadline:
            consumer.poll(0.1)
        if len(consumer.assignment()) != 3:
            raise RuntimeError("Synthetic history group did not receive three partitions")
        result = consumer.commit(
            offsets=[TopicPartition(topic, part, high) for part, high in enumerate(highs)],
            asynchronous=False,
        )
        if any(part.error or part.offset != highs[part.partition] for part in result):
            raise RuntimeError("Synthetic history group commit failed")
    finally:
        consumer.close()


def _positions(admin: AdminClient, config: dict, group: str, topic: str) -> dict:
    request = _ConsumerGroupTopicPartitions(group, [TopicPartition(topic, part) for part in range(3)])
    committed = admin.list_consumer_group_offsets([request])[group].result(15)
    observer = Consumer({**config, "group.id": f"task67-observe-{uuid4()}",
                         "enable.auto.commit": False})
    try:
        result = []
        for part in range(3):
            low, high = observer.get_watermark_offsets(TopicPartition(topic, part), timeout=10)
            offset = next(row.offset for row in committed.topic_partitions
                          if row.topic == topic and row.partition == part)
            result.append({"partition": part, "low": low, "high": high,
                           "committed_next": offset})
    finally:
        observer.close()
    return {"partitions": result, "high": sum(row["high"] for row in result),
            "committed": sum(row["committed_next"] for row in result),
            "pending": sum(row["high"] - row["committed_next"] for row in result)}


def _saved(database: Database, source: UUID) -> dict:
    # This isolated source has no ParsedLog history: synthetic history exists
    # only in processed_kafka_records. The source_identity index therefore
    # counts exactly the new fragment without reading the 1m/5m ledger.
    query = text("""
        SELECT count(*) FROM logs.parsed_logs
        WHERE source_identity = :source AND normalization_status = 'complete'
    """)
    before = time.perf_counter()
    with database.engine.connect() as session:
        complete = session.execute(query, {"source": source}).scalar_one()
    after = time.perf_counter()
    return {"complete": complete, "ecs_before": before, "ecs_after": after,
            "ecs_at": (before + after) / 2, "count_seconds": after - before}


def _publish(producer, topic, agent, source, record, callback):
    key = str(record.delivery_id).encode("ascii")
    headers = [
        ("diploma-agent-id", str(agent).encode("ascii")),
        ("diploma-source-id", str(source).encode("ascii")),
        ("diploma-delivery-id", key),
        ("diploma-origin-path", record.origin_path.encode()),
        ("diploma-origin-offset", str(record.origin_offset).encode("ascii")),
    ]
    value = json.dumps({"timestamp": record.timestamp, "log": record.log},
                       ensure_ascii=False, separators=(",", ":")).encode()
    producer.produce(topic, key=key, headers=headers, value=value, on_delivery=callback)


def _compare_deliveries(expected, actual):
    if actual != expected:
        raise AssertionError("Kafka coordinates, delivery or ECS content differ")


@pytest.mark.parametrize("field", ["origin_offset", "delivery_id"])
def test_delivery_reconciliation_rejects_equal_count_substitution(field):
    record = (uuid4(), 0, "same")
    changed = (record[0], 1, "same") if field == "origin_offset" else (uuid4(), 0, "same")
    with pytest.raises(AssertionError, match="coordinates"):
        _compare_deliveries({(1, 2): record}, {(1, 2): changed})


def _verify_saved(database, source, connection, identity, topic, agent, highs,
                  positions, expected, drained):
    # Compare every new ledger coordinate, including uncommitted durable tails
    # at baseline shutdown. An inner join would hide missing outcomes.
    query = text("""
        SELECT r.kafka_partition, r.kafka_offset, d.delivery_id, d.origin_offset, e.raw,
               r.connection_identity = :connection AND r.kafka_topic_identity = :identity
               AND r.kafka_topic = :topic AND r.result_status = 'complete'
               AND r.duplicate_of_id IS NULL AND d.agent_id = :agent
               AND d.source_id = :source AND d.result_status = 'complete'
               AND d.origin_path = :path AND d.origin_path_hash = :digest
               AND e.source_identity = :source AND e.connection_id = :connection
               AND e.kafka_topic = :topic AND e.kafka_partition = r.kafka_partition
               AND e.kafka_offset = r.kafka_offset AND e.normalization_status = 'complete'
               AND e.ecs_data ? '@timestamp'
        FROM logs.processed_kafka_records r
        LEFT JOIN logs.parsed_logs e ON e.processed_record_id = r.id
        LEFT JOIN logs.agent_deliveries d ON d.processed_record_id = r.id
        WHERE r.source_id = :source AND (r.kafka_partition NOT IN (0,1,2)
            OR r.kafka_offset >= (ARRAY[:a,:b,:c])[r.kafka_partition + 1])
    """)
    actual = {}
    ends = list(highs)
    with database.engine.connect() as session:
        for part, offset, delivery, origin, raw, valid in session.execute(query, {
            "source": source, "connection": connection, "identity": identity,
            "topic": topic, "agent": agent, "path": ORIGIN,
            "digest": hashlib.sha256(ORIGIN.encode()).hexdigest(),
            "a": highs[0], "b": highs[1], "c": highs[2],
        }):
            assert valid and (part, offset) not in actual
            actual[part, offset] = (delivery, origin, raw)
            ends[part] = max(ends[part], offset + 1)
        for table in ("agent_deliveries", "parsed_logs", "processing_errors"):
            count = session.scalar(text(f"SELECT count(*) FROM logs.{table} WHERE source_id=:id"),
                                   {"id": source})
            assert count == (0 if table == "processing_errors" else len(actual))
    prefix = {}
    for part, item in enumerate(positions["partitions"]):
        assert item["low"] == 0 and item["partition"] == part
        assert highs[part] <= item["committed_next"] <= ends[part] <= item["high"]
        if drained:
            assert item["committed_next"] == item["high"]
        for offset in range(highs[part], ends[part]):
            record = expected[part, offset]
            prefix[part, offset] = (record.delivery_id, record.origin_offset, record.log)
    _compare_deliveries(prefix, actual)
    assert set(expected) == {(part, offset) for part, item in enumerate(positions["partitions"])
                             for offset in range(highs[part], item["high"])}


def _observe(database, source, highs, paused=False):
    started = time.perf_counter()
    with database.session_factory() as session:
        repo = SqlAlchemyTelemetryRepository(session)
        if not IngestTelemetryCollector(repo).collect_one():
            return None
        current = IngestTelemetryReadService(repo).live(source)["telemetry"]
        pending, processing = current["pending"], current["processing"]
        state = repo.state(source)
        sample = {"seconds": time.perf_counter() - started, "state": pending["state"],
                  "processing": processing["state"], "input": current["input_state"]}
        if pending["state"] != "known":
            assert pending["value"] is None
            return sample
        observed = datetime.fromisoformat(pending["observed_at"])
        sample["age"] = (datetime.now(UTC) - observed).total_seconds()
        if paused:
            parts = session.scalar(select(ManagedInput).where(
                ManagedInput.source_id == source)).drain_boundary["partitions"]
            assert pending["value"] == 0 and current["input_state"] == "paused"
        else:
            checkpoint = session.scalar(select(KafkaCheckpoint).where(
                KafkaCheckpoint.source_identity == source, KafkaCheckpoint.observed_at == observed))
            assert checkpoint and set(checkpoint.partitions) == {"0", "1", "2"}
            parts = {k: v["committed"] for k, v in checkpoint.partitions.items()}
            assert pending["value"] == sum(v["high"] - v["committed"]
                                           for v in checkpoint.partitions.values())
        sample.update(pending=pending["value"], committed=parts)
        if processing["state"] == "known":
            assert state.positions == parts
            complete = processing["value"]["totals"].get("complete", 0) - sum(highs)
            # Old ledger has no parsed rows. Count only the new confirmed prefix.
            independent = session.execute(text("""
                SELECT kafka_partition, count(*) FROM logs.parsed_logs
                WHERE source_identity=:source AND normalization_status='complete'
                  AND kafka_offset < (ARRAY[:a,:b,:c])[kafka_partition + 1]
                GROUP BY kafka_partition
            """), {"source": source, "a": parts["0"], "b": parts["1"], "c": parts["2"]})
            counts = dict(independent.all())
            assert complete == sum(counts.values())
            sample.update(complete=complete, by_partition=counts)
            stale = IngestTelemetryReadService(repo).source(
                source, state.measured_at + timedelta(seconds=31))
            assert stale["pending"]["state"] == "stale"
        return sample


def _inspect_queries(database, profile):
    """Only during diagnostics, replay the driver's SELECT on its own connection."""
    examples = profile["queries"] = {}
    seen = set()

    def inspect(conn, cursor, statement, params, context, many):
        if many or not statement.startswith("SELECT") or "logs.processed_kafka_records" not in statement:
            return
        categories = (
            ("history", "ORDER BY logs.processed_kafka_records.kafka_topic_identity DESC"),
            ("distinct", "SELECT DISTINCT logs.processed_kafka_records.kafka_topic_identity"),
            ("legacy", "kafka_topic_identity IS NULL"),
            ("batch", "kafka_offset BETWEEN"),
            ("storage", "LATERAL"),
            ("errors", "logs.processing_errors"),
            ("outcomes", "date_trunc"),
        )
        category = next((name for name, marker in categories if marker in statement), None)
        if not category:
            return
        driver = conn.connection.driver_connection
        pid = driver.info.backend_pid
        probe_start = time.perf_counter()
        if category == "history":
            with driver.cursor() as probe:
                probe.execute("""
                    SELECT count(*) FROM pg_prepared_statements
                    WHERE statement LIKE '%ORDER BY logs.processed_kafka_records.kafka_topic_identity DESC%'
                    AND statement NOT LIKE '%pg_prepared_statements%'
                """, prepare=False)
                profile["prepared"][pid, probe.fetchone()[0]] += 1
        if category in seen:
            if category == "history":
                profile["probe_seconds"] += time.perf_counter() - probe_start
            return
        seen.add(category)
        with driver.cursor() as probe:
            probe.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + statement,
                          params, prepare=False)
            plan = plan_summary(probe.fetchone()[0])
            root = plan["nodes"][0]
            examples[category] = {
                "pid": pid, "ms": plan["execution_ms"],
                "pages": root["Shared Hit Blocks"] + root["Shared Read Blocks"],
                "scans": [(node["Node Type"], node.get("Index Name"), node["Actual Rows"],
                           node.get("Rows Removed by Filter", 0), node["Actual Loops"])
                          for node in plan["nodes"] if "Scan" in node["Node Type"]],
            }
        if category in {"history", "distinct"}:
            profile["probe_seconds"] += time.perf_counter() - probe_start

    event.listen(database.engine, "after_cursor_execute", inspect)


def _instrument(monkeypatch, profile):
    process = _SourceWorker._process_batch
    check = SqlAlchemyConsumerStateRepository.durable_topic_history

    def batch(worker, messages, config):
        profile["batches"].append(len(messages))
        start = time.perf_counter()
        result = process(worker, messages, config)
        profile.setdefault("batch_ms", []).append((time.perf_counter() - start) * 1000)
        return result

    def timed(repo, source_id, expected_identity):
        overhead = profile["probe_seconds"]
        start = time.perf_counter()
        result = check(repo, source_id, expected_identity)
        elapsed = time.perf_counter() - start - (profile["probe_seconds"] - overhead)
        profile["checks_ms"].append(elapsed * 1000)
        return result

    monkeypatch.setattr(_SourceWorker, "_process_batch", batch)
    monkeypatch.setattr(SqlAlchemyConsumerStateRepository, "durable_topic_history", timed)


def _summary(profile):
    batches, checks = profile["batches"], profile["checks_ms"]
    times = sorted(profile.get("batch_ms", []))
    return {"sizes": dict(Counter(batches)), "calls": len(checks),
            "batch_ms": {"mean": sum(times) / len(times), "p50": times[(len(times) - 1) // 2],
                         "p95": times[(95 * len(times) - 1) // 100]} if times else None,
            "batches": len(batches), "ms": sum(checks), "queries": profile["queries"],
            "prepared": [(pid, count, n) for (pid, count), n in profile["prepared"].items()]}


def _pause_resume(database, supervisor, monkeypatch, profile, samples, producer, config,
                  admin, group, topic, source, agent, input_id, positions, highs, payloads, identity):
    # Separate diagnostic phase. Simulate the durable input state after a
    # completed drain, then queue a burst before restarting the consumer.
    with database.session_factory.begin() as session:
        entry = session.get(ManagedInput, input_id)
        entry.state = "paused"
        entry.drain_boundary = {
            "topic_identity": identity, "observed_at": datetime.now(UTC).isoformat(),
            "partitions": {str(p["partition"]): p["committed_next"]
                           for p in positions["partitions"]},
        }
        session.get(Source, source).is_enabled = False
    time.sleep(2.1)
    pause = _observe(database, source, highs, paused=True)
    assert pause["complete"] == len(payloads) and pause["pending"] == 0
    samples.append(pause)
    with database.session_factory.begin() as session:
        session.get(ManagedInput, input_id).state = "active"
        session.get(Source, source).is_enabled = True
    count = 1200
    first = payloads[0]
    new = [first.model_copy(update={
        "delivery_id": uuid5(NAMESPACE_URL, f"extra:{i}"),
        "origin_offset": 10_000_000 + i * (len(first.log.encode()) + 1),
    }) for i in range(count)]
    errors = []
    for record in [*new, first]:
        _publish(producer, topic, agent, source, record,
                 lambda error, msg: errors.append(error) if error else None)
    assert producer.flush(30) == 0 and not errors
    backlog = _positions(admin, config, group, topic)
    assert backlog["pending"] == count + 1
    _inspect_queries(database, profile)
    _instrument(monkeypatch, profile)
    resumed = KafkaSourceSupervisor(
        database.session_factory, supervisor.engine, supervisor.metadata_client,
        supervisor.factory, metadata_timeout=5, poll_timeout=0.1, retry_delay=0.1, sync_interval=0.1,
    )
    resumed.start()
    try:
        for _ in range(25):
            time.sleep(2.1)
            sample = _observe(database, source, highs)
            if sample:
                samples.append(sample)
                if sample.get("complete") == count + len(payloads) and sample.get("pending") == 0:
                    break
        else:
            raise AssertionError(f"Resume failed: {samples[-2:]}")
    finally:
        assert resumed.stop()
    assert _positions(admin, config, group, topic)["pending"] == 0
    with database.engine.connect() as conn:
        copies = conn.execute(text("""
            SELECT d.delivery_id FROM logs.agent_deliveries d
            JOIN logs.parsed_logs e ON e.processed_record_id = d.processed_record_id
            WHERE d.origin_offset >= 10000000 AND d.source_id = :source AND e.raw = :raw
              AND e.normalization_status = 'complete'
        """), {"source": source, "raw": first.log}).scalars().all()
        assert len(copies) == count and set(copies) == {r.delivery_id for r in new}
        assert conn.scalar(text("""
            SELECT count(*) FROM logs.processed_kafka_records r
            JOIN logs.agent_deliveries d ON r.duplicate_of_id = d.processed_record_id
            WHERE r.source_id = :source AND d.delivery_id = :delivery
        """), {"source": source, "delivery": first.delivery_id}) == 1
    assert _saved(database, source)["complete"] == len(payloads) + count


def _intervals(snapshots, boundaries):
    assert tuple(s["target"] for s in snapshots) == boundaries and len(boundaries) == 4
    result = []
    for first, last in pairwise(snapshots):
        assert first["ecs_before"] <= first["actual_seconds"] <= first["ecs_after"] < last["ecs_before"]
        assert last["ecs_before"] <= last["actual_seconds"] <= last["ecs_after"]
        assert first["supplied"] < last["supplied"] and first["broker_delivered"] < last["broker_delivered"]
        assert not first["producer_errors"] and not last["producer_errors"]
        elapsed = last["actual_seconds"] - first["actual_seconds"]
        delta = last["complete"] - first["complete"]
        assert delta >= 0
        result.append({"elapsed": elapsed, "complete": delta, "rate": delta / elapsed,
                       "supplied": last["supplied"] - first["supplied"],
                       "delivered": last["broker_delivered"] - first["broker_delivered"]})
    return result


def test_interval_evidence_uses_actual_times_and_rejects_missing_boundaries():
    rows = [{"target": t, "ecs_before": t, "actual_seconds": t + i / 10,
             "ecs_after": t + 0.5, "producer_errors": [], "complete": i * 4,
             "supplied": i * 10, "broker_delivered": i * 9}
            for i, t in enumerate(BOUNDARIES)]
    result = _intervals(rows, BOUNDARIES)
    assert len(result) == 3 and result[0]["rate"] == pytest.approx(4 / 40.1)
    with pytest.raises(AssertionError):
        _intervals(rows[:-1], BOUNDARIES)
    with pytest.raises(AssertionError):
        _intervals([*rows[:2], rows[1], rows[3]], BOUNDARIES)
    with pytest.raises(AssertionError):
        _intervals([*rows[:3], dict(rows[3], broker_delivered=18)], BOUNDARIES)


@pytest.fixture(scope="module")
def history_comparison():
    measured = {}
    yield measured
    if SIZE in ("comparison", "matrix"):
        assert set(measured) == {1_000_000, 5_000_000}, "Incomplete history comparison"


@pytest.mark.skipif(SIZE is None, reason="Set TASK67_HISTORY_ROWS for the isolated benchmark")
@pytest.mark.parametrize("rows,variant", CASES)
def test_kafka_history_throughput(isolated_migration_database, monkeypatch, capsys, rows, variant,
                                  history_comparison):
    try:
        import psutil
    except ImportError:
        pytest.fail("The explicit Kafka benchmark requires psutil==5.9.8")
    rows = int(rows)
    assert rows in {1000, 1_000_000, 5_000_000}
    if variant not in {"before", "after"}:
        raise RuntimeError("TASK67_VARIANT must be before or after")
    if variant == "before":
        # Exact pre-TASK-67 SELECT DISTINCT, adapted only to the new internal return type.
        def original_history(self, source_id, expected_identity):
            identities = set(self.session.scalars(
                select(SourceHistory.kafka_topic_identity).where(
                    SourceHistory.source_id == source_id
                ).distinct()
            ))
            return DurableTopicHistory(bool(identities), bool(identities - {expected_identity}))

        from app.models import ProcessedKafkaRecord as SourceHistory

        monkeypatch.setattr(SqlAlchemyConsumerStateRepository,
                            "durable_topic_history", original_history)

    monkeypatch.setattr(CaptureGuard, "status", lambda self: CaptureStatus(
        True, "ready", 0, 1024 * 1024 * 1024, "0/0", datetime.now(UTC),
    ))
    url, database = isolated_migration_database
    if variant == "before":
        _run_alembic_downgrade(url)
    config = _admin_config()
    admin = AdminClient(config)
    topic = f"task67-{uuid4().hex}"
    admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])[topic].result(15)
    try:
        metadata = admin.list_topics(topic=topic, timeout=15)
        description = admin.describe_topics(_TopicCollection([topic]))[topic].result(15)
        identity = str(description.topic_id)
        if not identity or identity == "0000000000000000000000":
            raise RuntimeError("Kafka topic identity unavailable")
        with database.session_factory.begin() as session:
            connection = KafkaConnection(
                name=f"task67-{uuid4()}", bootstrap_servers=[config["bootstrap.servers"]],
                security_protocol="PLAINTEXT", cluster_identity=metadata.cluster_id,
            )
            normalizer = Normalizer(name=f"task67-{uuid4()}",
                                    rule=json.loads(RULE.read_text(encoding="utf-8")))
            session.add_all((connection, normalizer))
            session.flush()
            source = Source(name=f"task67-{uuid4()}", connection_id=connection.id,
                            normalizer_id=normalizer.id, topic_name=topic,
                            kafka_topic_identity=identity, is_enabled=False)
            session.add(source)
            session.flush()
            source_id, connection_id, normalizer_id = source.id, connection.id, normalizer.id
            agent_id, input_id = uuid4(), uuid4()
            session.add(ManagedAgent(id=agent_id, name="isolated", connection_id=connection_id))
            session.flush()
            settings = {"kind": "file", "selector": ORIGIN}
            session.add(ManagedInput(
                id=input_id, agent_id=agent_id, source_id=source_id, draft_id=uuid4(),
                state="active", desired_settings=settings, applied_settings=settings,
                first_started_at=datetime.now(UTC),
            ))
            session.add(ManagedTopic(id=uuid4(), agent_id=agent_id, source_id=source_id,
                                     name=topic, state="ready", topic_identity=identity))

        before_preparation = time.perf_counter()
        highs = _produce_history(topic, rows, config, capsys)
        _commit_history(f"diploma-source-{source_id}", topic, highs, config)
        with database.engine.begin() as session:
            session.execute(text("""
                INSERT INTO logs.processed_kafka_records (
                    connection_id, connection_identity, source_id, normalizer_id,
                    kafka_topic, kafka_topic_identity, kafka_partition, kafka_offset,
                    result_status, backend_received_at, backend_processed_at
                )
                SELECT :connection, :connection, :source, :normalizer,
                       :topic, :identity, number % 3, number / 3,
                       'complete', clock_timestamp(), clock_timestamp()
                FROM generate_series(0, :last) AS number
            """), {"connection": connection_id, "source": source_id,
                   "normalizer": normalizer_id, "topic": topic,
                   "identity": identity, "last": rows - 1})
            session.execute(text("ANALYZE logs.processed_kafka_records"))
        prep_seconds = time.perf_counter() - before_preparation
        before_positions = _positions(admin, config, f"diploma-source-{source_id}", topic)
        if (before_positions["pending"] or before_positions["high"] != rows
                or before_positions["committed"] != rows):
            raise RuntimeError("Synthetic history offsets do not align")
        with database.session_factory.begin() as session:
            session.get(Source, source_id).is_enabled = True
            session.add(SourceTelemetryState(
                source_id=source_id, topic_identity=identity,
                positions={str(i): high for i, high in enumerate(highs)},
                counts={"totals": {"complete": rows},
                        "by_rule": {str(normalizer_id): {"complete": rows}}},
            ))

        security = KafkaSecurityProfile(
            os.environ["KAFKA_TEST_SECURITY_PROTOCOL"], "diploma-reader",
            Path(os.environ["KAFKA_TEST_READER_PASSWORD_FILE"]), None,
            (config["bootstrap.servers"],),
        )
        supervisor = KafkaSourceSupervisor(
            database.session_factory, NormalizationEngine(PackagedEcsCatalog.load()),
            ConfluentKafkaMetadataClient(security),
            ConfluentKafkaConsumerFactory(security_profile=security),
            metadata_timeout=5, poll_timeout=0.1, retry_delay=0.1, sync_interval=0.1,
        )
        duration = 15 if rows == 1000 else 150
        boundaries = (3, 7, 11, 15) if rows == 1000 else BOUNDARIES
        payloads = _bgl_payloads(RATE * duration)
        with database.session_factory() as session:
            batch = IngestBatch(
                protocol_version="agent_ingest_v1", batch_id=uuid4(), kind="work",
                agent_id=agent_id, input_id=input_id, source_id=source_id, records=payloads[:64],
            )
            unit = SqlAlchemyManagedIngestUnit(session)
            assert ManagedIngestService(None, None)._target(batch, unit) == topic
            assert unit.lock_input(input_id).applied_settings["selector"] == ORIGIN
            assert unit.agent(agent_id).connection_id == connection_id
        expected = {}
        sent = 0
        delivered = 0
        errors = []
        lock = threading.Lock()
        stop_feed = threading.Event()
        producer = Producer({**config, "enable.idempotence": True})

        def completion(error, message, record):
            nonlocal delivered
            with lock:
                if error is None:
                    delivered += 1
                    expected[message.partition(), message.offset()] = record
                else:
                    errors.append(str(error))

        def feed(started):
            nonlocal sent
            for index, value in enumerate(payloads):
                if stop_feed.is_set():
                    break
                due = started + index / RATE
                remaining = due - time.perf_counter()
                if remaining > 0:
                    time.sleep(remaining)
                while True:
                    try:
                        _publish(producer, topic, agent_id, source_id, value,
                                 lambda err, msg, record=value: completion(err, msg, record))
                        break
                    except BufferError:
                        producer.poll(0.01)
                with lock:
                    sent += 1
                producer.poll(0)
            producer.flush(60)

        process = psutil.Process()
        process.cpu_percent()
        snapshots = []
        samples = []
        profile = {"batches": [], "checks_ms": [], "prepared": Counter(), "probe_seconds": 0.0}
        group = f"diploma-source-{source_id}"
        worker = None
        supervisor.start()
        try:
            started = time.perf_counter()
            worker = threading.Thread(target=feed, args=(started,), daemon=True)
            worker.start()
            for target in sorted(set(boundaries) | set(range(5, duration, 5))):
                time.sleep(max(0, started + target - time.perf_counter()))
                if target not in boundaries:
                    sample = _observe(database, source_id, highs)
                    if sample:
                        samples.append(sample)
                    continue
                saved = _saved(database, source_id)
                positions = _positions(admin, config, group, topic)
                with lock:
                    supplied, confirmed, failures = sent, delivered, list(errors)
                snapshot = {"target": target, "actual_seconds": saved["ecs_at"] - started,
                            "complete": saved["complete"], "ecs_query_seconds": saved["count_seconds"],
                            "ecs_before": saved["ecs_before"] - started,
                            "ecs_after": saved["ecs_after"] - started,
                            "supplied": supplied, "broker_delivered": confirmed,
                            "producer_errors": failures, "positions": positions,
                            "cpu_percent": process.cpu_percent(),
                            "rss_bytes": process.memory_info().rss,
                            "process_io": process.io_counters()._asdict()}
                snapshots.append(snapshot)
                with capsys.disabled():
                    print("TASK67_HISTORY_BOUNDARY", json.dumps(snapshot, default=str), flush=True)
                sample = _observe(database, source_id, highs)
                if sample:
                    samples.append(sample)
            worker.join(timeout=90)
            if worker.is_alive() or errors or delivered != len(payloads) or len(expected) != delivered:
                raise RuntimeError("BGL fragment was not fully delivered to Kafka")
            drain_start = started + duration
            drain_seconds = None
            if variant == "after":
                while time.perf_counter() - drain_start < 1200:
                    saved = _saved(database, source_id)
                    positions = _positions(admin, config, group, topic)
                    if saved["complete"] == len(payloads) and positions["pending"] == 0:
                        drain_seconds = time.perf_counter() - drain_start
                        break
                    time.sleep(0.5)
                else:
                    raise RuntimeError(f"BGL drain incomplete: {saved['complete']}/{len(payloads)}, "
                                       f"pending={positions['pending']}")
                for _ in range(20):
                    time.sleep(2.1)
                    sample = _observe(database, source_id, highs)
                    if sample:
                        samples.append(sample)
                        if sample.get("complete") == len(payloads) and sample.get("pending") == 0:
                            break
                else:
                    raise AssertionError(f"Telemetry did not catch up: {samples[-2:]}")
            else:
                _inspect_queries(database, profile)
                _instrument(monkeypatch, profile)
                time.sleep(20)

        finally:
            stop_feed.set()
            if worker is not None:
                worker.join(timeout=90)
            if not supervisor.stop():
                raise RuntimeError("Isolated Kafka supervisor did not stop")

        # A baseline batch may finish between the 150-second snapshot and the
        # supervisor stop. Verify the stable post-stop count, while interval
        # rates still use the fixed boundary snapshots above.
        saved = _saved(database, source_id)
        positions = _positions(admin, config, group, topic)
        assert len({record.delivery_id for record in expected.values()}) == len(payloads)
        _verify_saved(database, source_id, connection_id, identity, topic, agent_id, highs,
                      positions, expected, variant == "after")
        plans = []
        if variant == "after":
            with ExitStack() as stack:
                pool = [stack.enter_context(database.engine.connect())
                        for _ in range(database.engine.pool.checkedin())]
                plans = [plan for conn in pool if (plan := history_plan(conn, source_id, identity))]
            _pause_resume(database, supervisor, monkeypatch, profile, samples, producer, config,
                          admin, group, topic, source_id, agent_id, input_id, positions, highs,
                          payloads, identity)

        measurements = _intervals(snapshots, boundaries)
        intervals = [m["rate"] for m in measurements]
        report = {"variant": variant, "history_rows": rows, "topic_identity": identity,
                  "intervals": measurements, "input_rate": RATE, "prefix": PREFIX_HASH,
                  "preparation_seconds": prep_seconds, "fragment_rows": len(payloads),
                  "interval_rates": intervals, "boundary_snapshots": snapshots,
                  "drain_seconds": drain_seconds, "profile": _summary(profile),
                  "telemetry": samples, "plans": plans,
                  "drained": saved["complete"] == len(payloads) and positions["pending"] == 0,
                  "peak_observed_pending": max(item["positions"]["pending"] for item in snapshots),
                  "final_complete": saved["complete"], "final_positions": positions,
                  "server_python": process.cpu_times()._asdict()}
        with capsys.disabled():
            print("TASK67_HISTORY_RESULT", json.dumps(report, default=str), flush=True)
        if variant == "after":
            assert report["drained"] and snapshots[-1]["supplied"] <= delivered == len(payloads)
            assert report["profile"]["batches"] and report["profile"]["batch_ms"]
            assert any("complete" in s for s in samples)
            if rows > 1000:
                assert plans or "history" in report["profile"]["queries"]
                history_comparison[rows] = report
                if len(history_comparison) == 2:
                    small, large = (history_comparison[n] for n in (1_000_000, 5_000_000))
                    for key in ("fragment_rows", "input_rate", "prefix"):
                        assert small[key] == large[key]
                    comparison = {"one_million": small["intervals"], "five_million": large["intervals"],
                                  "rate_differences": [b-a for a, b in zip(
                                      small["interval_rates"], large["interval_rates"], strict=True)]}
                    with capsys.disabled():
                        print("TASK67_COMPARISON", json.dumps(comparison), flush=True)
    finally:
        admin.delete_topics([topic])[topic].result(30)


def _run_alembic_downgrade(url: str) -> None:
    environment = {**os.environ, "DATABASE_URL": url}
    environment.pop("DATABASE_URL_FILE", None)
    subprocess.run(
        [sys.executable, "-B", "-m", "alembic", "downgrade", "0054_detector_history_tail"],
        cwd=ROOT / "backend", env=environment, check=True, capture_output=True, text=True,
    )
