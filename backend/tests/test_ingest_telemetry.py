"""Proof boundaries and freshness for managed-source telemetry."""

import hashlib
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from sqlalchemy import insert, select, text
from test_managed_agent_fix52 import _bound_source, _migration, _revision

from app.agent_ingest_app import create_app as create_ingest_app
from app.api.v1.endpoints.agent_control import router as agent_control_router
from app.api.v1.endpoints.ingest_telemetry import _range, _service, router
from app.core.errors import DomainError
from app.dependencies import get_managed_agent_service, get_principal
from app.kafka import KafkaMessage
from app.models import (
    AgentDelivery,
    KafkaCheckpoint,
    KafkaConnection,
    ManagedAgent,
    ManagedCommand,
    ManagedTopic,
    ParsedLog,
    ProcessedKafkaRecord,
    ProcessingError,
    SourceStorageTally,
    SourceTelemetryHour,
    SourceTelemetryMinute,
    SourceTelemetryState,
)
from app.repositories.sqlalchemy.managed_agents import SqlAlchemyManagedAgentRepository
from app.repositories.sqlalchemy.parsed_logs import SqlAlchemyParsedLogRepository
from app.repositories.sqlalchemy.telemetry import SqlAlchemyTelemetryRepository
from app.services.implementations.consumers import _managed_metadata
from app.services.implementations.ingest_telemetry import (
    IngestTelemetryCollector,
    IngestTelemetryReadService,
    _agent_observation,
    _history,
)
from app.services.implementations.managed_agents import ManagedAgentService


def _entry(*, size=6, warning=None):
    offsets = (0, 3) if size else ()
    return SimpleNamespace(
        id="source-1", kind="file", selector="/var/log/a",
        first_started_at=datetime.now(UTC), warning=warning,
        initial_history={"applicability": "applicable", "state": "captured",
                         "files": [{"path": "/var/log/a", "inode": 11,
                                    "device": 2, "size": size,
                                    "last_record_start": 3 if size else 0,
                                    "record_count": len(offsets),
                                    "offsets_digest": _digest(*offsets)}]},
    )


def _digest(*offsets):
    current = bytes(32)
    for offset in offsets:
        current = hashlib.sha256(current + offset.to_bytes(8, "big")).digest()
    return current.hex()


def _report(entry, *, seconds_old=0, read_offset=6, queue_bytes=0):
    now = datetime.now(UTC)
    agent = SimpleNamespace(
        revoked_at=None,
        last_report_at=now - timedelta(seconds=seconds_old),
        last_observations_received_at=now - timedelta(seconds=seconds_old),
        observations={
            "observed_at": now.isoformat(),
            "service": "running",
            "uptime_seconds": 10,
            "sources": [
                {
                    "source_id": str(entry.id),
                    "kind": "file",
                    "status": "active",
                    "selector": "/var/log/a",
                    "process_running": True,
                    "queue_bytes": queue_bytes,
                    "read_boundary": {
                        "status": "known",
                        "files": [{"path": "/var/log/a", "inode": 11, "offset": read_offset}],
                    },
                    "initial_files_status": {"state": "known"},
                    "https_kafka_boundary": {
                        "status": "known",
                        "confirmed_records_since_start": 1,
                        "last_progress_at": now.isoformat(),
                        "files": {"/var/log/a": 6},
                    },
                }
            ],
        },
    )
    return _agent_observation(agent, entry, now)


def test_history_requires_durable_per_file_result_after_read_and_delivery():
    entry = _entry()
    field, item = _report(entry, queue_bytes=4096)
    assert _history(entry, item, field, None, set(), {"/var/log/a"}, set()) == (
        "processing", "saving_initial_file_results")
    assert _history(entry, item, field, None, {"/var/log/a"}, set(), set()) == (
        "processing", "saving_initial_file_results")
    assert _history(entry, item, field, None, {"/var/log/a"},
                    {"/var/log/a"}, set()) == ("complete", None)


def test_history_rejects_stale_rotation_skip_and_unknown_position():
    entry = _entry()
    durable = {"/var/log/a"}
    stale, item = _report(entry, seconds_old=31)
    assert _history(entry, item, stale, None, durable, durable, set())[0] == "processing"
    fresh, item = _report(entry)
    item["initial_files_status"] = {"state": "unknown", "reason": "file_rotated"}
    assert _history(entry, item, fresh, None, durable, durable, set()) == (
        "unconfirmed", "file_rotated")
    entry.warning = "Строка длиннее буфера Tail, часть журнала пропущена"
    assert _history(entry, item, fresh, None, durable, durable, set()) == (
        "unconfirmed", "tail_line_skipped")
    entry.warning = None
    assert _history(entry, item, fresh, None, durable, durable,
                    set())[0] == "unconfirmed"  # rotated file remains unknown


def test_history_keeps_rotated_evidence_after_report_stales():
    entry = _entry()
    fresh, item = _report(entry)
    item["initial_files_status"] = {"state": "unknown", "reason": "file_rotated"}
    result = _history(entry, item, fresh, None, set(), set(), set())
    assert result == ("unconfirmed", "file_rotated")
    stale, _ = _report(entry, seconds_old=31)
    assert _history(entry, None, stale, result[0], set(), set(), set(),
                    previous_reason=result[1]) == result


def test_history_first_complete_scan_after_stale_report_is_final():
    class Results:
        def file_result_offsets(self, _source, _path, size, after, limit):
            return [offset for offset in (0, 6) if after < offset < size][:limit]

    entry = _entry(size=9)
    entry.initial_history["files"][0].update(
        {"last_record_start": 6, "record_count": 3,
         "offsets_digest": _digest(0, 3, 6)})
    state = SimpleNamespace(history_progress={})
    collector = IngestTelemetryCollector(Results())
    stale, item = _report(entry, seconds_old=31, read_offset=9)
    complete, invalid, progress = collector._scan_initial_cohort(
        uuid4(), entry.initial_history["files"], state)
    assert _history(entry, item, stale, None, {"/var/log/a"}, complete,
                    invalid, progress) == ("processing", "agent_report_stale")
    assert next(iter(progress.values()))["scanned_all"]
    result = _history(entry, item, stale, None, {"/var/log/a"}, complete,
                      invalid, progress, drain_complete=True)
    assert result == ("unconfirmed", "initial_result_missing")
    assert _history(entry, None, stale, result[0], set(), set(), set(),
                    previous_reason=result[1]) == result
    completed_progress = {next(iter(progress)): {"complete": True}}
    assert _history(entry, item, stale, None, set(), {"/var/log/a"}, set(),
                    completed_progress, drain_complete=True) == result
    old_cursor, item = _report(entry, seconds_old=31, read_offset=3)
    assert _history(entry, item, old_cursor, None, {"/var/log/a"},
                    {"/var/log/a"}, set(), completed_progress,
                    drain_complete=True) == ("processing", "agent_report_stale")


def test_agent_fields_keep_own_evidence_and_no_false_zero():
    entry = _entry()
    report, _ = _report(entry, seconds_old=31, queue_bytes={
        "status": "unknown", "reason": "queue_measurement_limit"})
    assert report["state"] == "stale"
    assert report["value"]["process_running"]["state"] == "stale"
    assert report["value"]["queue_bytes"]["state"] == "unknown"
    assert report["value"]["queue_bytes"]["value"] is None


def test_ambiguous_last_line_cannot_be_confirmed():
    entry = _entry()
    entry.initial_history["files"][0]["last_record_start"] = None
    field, item = _report(entry)
    assert _history(entry, item, field, None, {"/var/log/a"},
                    {"/var/log/a"}, set()) == (
        "unconfirmed", "last_line_boundary_unavailable")


def test_glob_interleaving_and_new_file_do_not_replace_initial_boundaries():
    entry = _entry()
    entry.initial_history["files"].append({
        "path": "/var/log/b", "inode": 12, "device": 2, "size": 3,
        "last_record_start": 0, "record_count": 1,
        "offsets_digest": _digest(0)})
    field, item = _report(entry)
    item["read_boundary"]["files"].extend([
        {"path": "/var/log/new", "inode": 13, "offset": 7},
        {"path": "/var/log/b", "inode": 12, "offset": 3},
    ])
    assert _history(entry, item, field, None, {"/var/log/a"},
                    {"/var/log/a"}, set()) == ("processing", "saving_initial_file_results")
    both = {"/var/log/a", "/var/log/b"}
    assert _history(entry, item, field, None, both, both, set()) == ("complete", None)


def test_initial_cohort_counts_every_offset_despite_partition_order_and_replays():
    class Results:
        def __init__(self):
            self.offsets = [3, 3]

        def file_result_offsets(self, _source, _path, size, after, limit):
            return sorted({offset for offset in self.offsets
                           if after < offset < size})[:limit]

    results = Results()
    collector = IngestTelemetryCollector(results)
    state = SimpleNamespace(history_progress={})
    file = _entry().initial_history["files"][0]
    complete, invalid, _ = collector._scan_initial_cohort(uuid4(), [file], state)
    assert complete == invalid == set()
    results.offsets.append(0)  # A lower Kafka partition finishes later.
    complete, invalid, _ = collector._scan_initial_cohort(uuid4(), [file], state)
    assert complete == {"/var/log/a"} and not invalid
    field, item = _report(_entry(), queue_bytes=4000)
    assert _history(_entry(), item, field, None, complete, complete, set()) == (
        "complete", None)


def test_initial_cohort_rejects_missing_middle_line_even_if_last_is_saved():
    class Results:
        def file_result_offsets(self, _source, _path, size, after, limit):
            return [offset for offset in (0, 6) if after < offset < size][:limit]

    collector = IngestTelemetryCollector(Results())
    state = SimpleNamespace(history_progress={})
    file = {"path": "/var/log/a", "size": 9, "record_count": 3,
            "offsets_digest": _digest(0, 3, 6)}
    complete, invalid, _ = collector._scan_initial_cohort(uuid4(), [file], state)
    assert not complete and not invalid
    field, item = _report(_entry(size=9))
    item["read_boundary"]["files"][0]["offset"] = 9
    entry = _entry(size=9)
    entry.initial_history["files"][0].update(file)
    progress = state.history_progress
    assert _history(entry, item, field, None, {"/var/log/a"}, complete,
                    invalid, progress) == ("processing", "saving_initial_file_results")
    assert _history(entry, item, field, None, {"/var/log/a"}, complete,
                    invalid, progress, drain_complete=True) == (
                        "unconfirmed", "initial_result_missing")


def test_initial_cohort_page_must_finish_before_missing_result_is_final():
    class Results:
        def file_result_offsets(self, _source, _path, size, after, limit):
            return [offset for offset in range(3000) if after < offset < size][:limit]

    offsets = range(3001)
    file = {"path": "/var/log/a", "size": 3002,
            "record_count": 3001, "offsets_digest": _digest(*offsets)}
    state = SimpleNamespace(history_progress={})
    collector = IngestTelemetryCollector(Results())
    complete, invalid, progress = collector._scan_initial_cohort(uuid4(), [file], state)
    assert not complete and not invalid
    assert not next(iter(progress.values()))["scanned_all"]
    entry = _entry(size=3002)
    entry.initial_history["files"][0].update(file)
    field, item = _report(entry, read_offset=3002)
    assert _history(entry, item, field, None, {"/var/log/a"}, complete,
                    invalid, progress, drain_complete=True)[0] == "processing"
    complete, invalid, progress = collector._scan_initial_cohort(uuid4(), [file], state)
    assert next(iter(progress.values()))["scanned_all"]
    assert _history(entry, item, field, None, {"/var/log/a"}, complete,
                    invalid, progress, drain_complete=True) == (
                        "unconfirmed", "initial_result_missing")


def test_incomplete_scan_after_stale_report_keeps_processing():
    entry = _entry()
    stale, item = _report(entry, seconds_old=31)
    key = hashlib.sha256(b"/var/log/a").hexdigest()
    assert _history(entry, item, stale, None, set(), set(), set(),
                    {key: {"cursor": 0, "scanned_all": False}},
                    drain_complete=True) == ("processing", "agent_report_stale")


def test_initial_cohort_interleaved_files_and_physical_replays():
    class Results:
        def file_result_offsets(self, _source, path, size, after, limit):
            records = {"/var/log/a": [3, 0, 3], "/var/log/b": [0, 0]}[path]
            return sorted({offset for offset in records if after < offset < size})[:limit]

    files = _entry().initial_history["files"] + [{
        "path": "/var/log/b", "size": 3, "record_count": 1,
        "offsets_digest": _digest(0)}]
    complete, invalid, _ = IngestTelemetryCollector(Results())._scan_initial_cohort(
        uuid4(), files, SimpleNamespace(history_progress={}))
    assert complete == {"/var/log/a", "/var/log/b"} and not invalid


def test_missing_initial_middle_result_after_drain_survives_collector_restart(
        isolated_migration_database):
    _url, database = isolated_migration_database
    now = datetime.now(UTC).replace(microsecond=0)
    with database.session_factory() as session:
        _bound_service, agent_id, _secret, entry, source, normalizer = _bound_source(session)
        _, neighbor_agent_id, _, neighbor_entry, neighbor_source, _ = _bound_source(session)
        neighbor_entry.state = "active"
        neighbor_entry.initial_history = _entry(size=0).initial_history
        neighbor_agent = session.get(ManagedAgent, neighbor_agent_id)
        neighbor_agent.last_report_at = now
        neighbor_agent.last_observations_received_at = now
        neighbor_agent.observations = {"observed_at": now.isoformat(),
            "service": "running", "sources": [{
                "source_id": str(neighbor_entry.id), "kind": "file",
                "status": "active", "selector": "/var/log/a",
                "read_boundary": {"status": "known", "files": []},
                "initial_files_status": {"state": "known"}}]}
        source.kafka_topic_identity = "history-generation"
        entry.state = "active"
        entry.initial_history = _entry(size=9).initial_history
        file = entry.initial_history["files"][0]
        file.update({"last_record_start": 6, "record_count": 3,
                     "offsets_digest": _digest(0, 3, 6)})
        agent = session.get(ManagedAgent, agent_id)
        agent.last_report_at = now - timedelta(seconds=31)
        agent.last_observations_received_at = now - timedelta(seconds=31)
        agent.observations = {"observed_at": now.isoformat(), "service": "running",
            "sources": [{"source_id": str(entry.id), "kind": "file",
                         "status": "active", "selector": "/var/log/a",
                         "process_running": True, "queue_bytes": 0,
                         "read_boundary": {"status": "known", "files": [
                             {"path": "/var/log/a", "inode": 11, "offset": 9}]},
                         "initial_files_status": {"state": "known"}}]}
        for partition, offset in enumerate((0, 6)):
            row = ProcessedKafkaRecord(
                connection_identity=source.connection_id, source_id=source.id,
                normalizer_id=normalizer.id, kafka_topic=source.topic_name,
                kafka_topic_identity=source.kafka_topic_identity,
                kafka_partition=0, kafka_offset=partition,
                result_status="complete", backend_received_at=now,
                backend_processed_at=now)
            session.add(row)
            session.flush()
            session.add(AgentDelivery(
                agent_id=agent_id, source_id=source.id, delivery_id=uuid4(),
                processed_record_id=row.id, result_status="complete",
                origin_path="/var/log/a", origin_path_hash=hashlib.sha256(
                    b"/var/log/a").hexdigest(), origin_offset=offset))
        session.add(KafkaCheckpoint(
            source_identity=source.id, topic_identity=source.kafka_topic_identity,
            partitions={"0": {"low": 0, "high": 2, "committed": 2}},
            worker_instance=uuid4(), observed_at=now))
        session.commit()
        repository = SqlAlchemyTelemetryRepository(session)
        collector = IngestTelemetryCollector(repository)
        assert collector.collect_one(now)
        assert collector.collect_one(now)
        assert IngestTelemetryReadService(repository).source(source.id, now)[
            "history"]["code"] == "processing"
        assert IngestTelemetryReadService(repository).source(neighbor_source.id, now)[
            "history"]["code"] == "complete"
        entry.state = "paused"
        entry.drain_boundary = {"topic_identity": "history-generation",
                                "partitions": {"0": 2}, "observed_at": now.isoformat()}
        session.commit()
        collector = IngestTelemetryCollector(SqlAlchemyTelemetryRepository(session))
        assert collector.collect_one(now + timedelta(seconds=11))
        assert collector.collect_one(now + timedelta(seconds=11))
        current = IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session)).source(
            source.id, now + timedelta(seconds=11))
        assert current["pending"]["value"] == 0
        assert current["history"]["code"] == "unconfirmed"
        assert current["history"]["reason"] == "initial_result_missing"
        assert current["history"]["files"][0]["initial_last_record_saved"]
        collector = IngestTelemetryCollector(SqlAlchemyTelemetryRepository(session))
        assert collector.collect_one(now + timedelta(seconds=45))
        assert collector.collect_one(now + timedelta(seconds=45))
        stale = IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session)).source(
            source.id, now + timedelta(seconds=45))
        assert stale["agent"]["state"] == "stale"
        assert stale["history"]["code"] == "unconfirmed"
        assert IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session)).source(
            neighbor_source.id, now + timedelta(seconds=45))["history"]["code"] == "complete"
        app = FastAPI()
        app.include_router(router)
        app.dependency_overrides[get_principal] = lambda: (
            None, None, SimpleNamespace(permissions={"sources.read", "agents.read"}))
        app.dependency_overrides[_service] = lambda: IngestTelemetryReadService(
            SqlAlchemyTelemetryRepository(session))
        with TestClient(app) as client:
            response = client.get(f"/ingest-telemetry/sources/{source.id}")
            assert response.status_code == 200
            assert response.json()["history"]["code"] == "unconfirmed"
            assert "offsets_digest" not in response.text
            assert "content_digest" not in response.text
            assert "topic_identity" not in response.text
            card = client.get(f"/ingest-telemetry/agents/{agent_id}")
            assert card.status_code == 200
            assert card.json()["sources"][0]["history"]["code"] == "unconfirmed"
            assert "offsets_digest" not in card.text


def _paused_file(session, start, records, saved):
    _, agent_id, _, entry, source, normalizer = _bound_source(session)
    source.kafka_topic_identity = "paused-file"
    entry.initial_history = _entry(size=records * 3).initial_history
    file = entry.initial_history["files"][0]
    file.update(last_record_start=(records - 1) * 3, record_count=records,
                offsets_digest=_digest(*range(0, records * 3, 3)))
    entry.state = "paused"
    entry.drain_boundary = {"topic_identity": source.kafka_topic_identity,
                            "partitions": {"0": saved}, "observed_at": start.isoformat()}
    agent = session.get(ManagedAgent, agent_id)
    repository = SqlAlchemyTelemetryRepository(session)
    read = IngestTelemetryReadService(repository)

    def save(index, *offsets):
        ids = [uuid4() for _ in offsets]
        session.execute(insert(ProcessedKafkaRecord), [
            {"id": record_id, "connection_identity": source.connection_id, "source_id": source.id,
             "normalizer_id": normalizer.id, "kafka_topic": source.topic_name,
             "kafka_topic_identity": source.kafka_topic_identity,
             "kafka_partition": 0, "kafka_offset": i, "result_status": "complete",
             "backend_received_at": start, "backend_processed_at": start}
            for i, record_id in enumerate(ids, index)
        ])
        path_hash = hashlib.sha256(file["path"].encode()).hexdigest()
        session.execute(insert(AgentDelivery), [
            {"agent_id": agent_id, "source_id": source.id, "delivery_id": uuid4(),
             "processed_record_id": record_id, "result_status": "complete",
             "origin_path": file["path"], "origin_path_hash": path_hash, "origin_offset": offset}
            for record_id, offset in zip(ids, offsets, strict=True)
        ])

    def observe(seconds, cursor, committed):
        now = start + timedelta(seconds=seconds)
        agent.last_report_at = agent.last_observations_received_at = now
        _, item = _report(entry, read_offset=cursor)
        item.update(status=entry.state, process_running=entry.state == "active")
        item["https_kafka_boundary"].update(
            confirmed_records_since_start=committed, files={file["path"]: cursor - 3})
        agent.observations = {"observed_at": now.isoformat(),
                              "service": "running", "sources": [item]}
        session.add(KafkaCheckpoint(
            source_identity=source.id, topic_identity=source.kafka_topic_identity,
            partitions={"0": {"low": 0, "high": committed, "committed": committed}},
            worker_instance=agent_id, observed_at=now))
        session.commit()
        assert IngestTelemetryCollector(repository).collect_one(now)
        session.expire_all()
        card = read.source(source.id, now)
        assert read.agent(agent_id, 25, 0)["sources"][0]["history"] == card["history"]
        assert card["pending"]["value"] == 0
        assert card["storage"]["value"]["unique_available_events"] == committed
        assert card["processing"]["value"]["totals"] == {"complete": committed}
        return card["history"]

    return entry, source, save, observe


@pytest.mark.parametrize("lost", [False, True])
def test_initial_history_after_pausing_inside_a_file(isolated_migration_database, lost):
    """Recreate a collector from persisted state across a minute and a resume."""
    _, database = isolated_migration_database
    start = datetime.now(UTC).replace(second=55, microsecond=0)
    with database.session_factory() as session:
        entry, source, save, observe = _paused_file(session, start, records=3, saved=1)

        save(0, 0)
        paused = observe(0, 6 if lost else 3, 1)
        assert paused["code"] == "unconfirmed"
        assert paused["reason"] == ("initial_result_missing" if lost else "initial_read_incomplete")
        entry.state = "active"
        entry.drain_boundary = None
        if not lost:
            save(1, 3)
        save(1 if lost else 2, 6)
        results = [observe(step, 9, 2 if lost else 3) for step in (10, 20, 30)]
        for history in results:
            details, = history["files"]
            assert details["read_offset"] == 9 and details["initial_last_record_saved"]
            if lost:
                assert (history["code"], history["reason"]) == ("unconfirmed", "initial_result_missing")
            else:
                assert details["confirmed_initial_records"] == 3
                assert (history["code"], history["reason"]) == ("complete", None)
        minute = session.get(SourceTelemetryMinute, (source.id, start.replace(second=0)))
        assert minute.values["history"]["reason"] == paused["reason"]


@pytest.mark.parametrize("saved", [1584, 3000, 6001])
def test_paused_history_stays_at_the_completed_scan_across_collector_restarts(
    isolated_migration_database, saved,
):
    _, database = isolated_migration_database
    start = datetime.now(UTC).replace(second=55, microsecond=0)
    with database.session_factory() as session:
        entry, _, save, observe = _paused_file(session, start, records=saved + 1, saved=saved)
        cursor = saved * 3
        save(0, *range(0, cursor, 3))
        samples = []
        for step in range(7):
            history = observe(step * 5, cursor, saved)
            details, = history["files"]
            assert details["read_offset"] == cursor
            samples.append((details["confirmed_initial_records"], history["code"], history["reason"]))

        entry.state = "active"
        entry.drain_boundary = None
        save(saved, cursor)
        for step in range(saved // 3000 + 1):
            history = observe(35 + step * 5, cursor + 3, saved + 1)
        details, = history["files"]
        assert details["read_offset"] == cursor + 3 and details["initial_last_record_saved"]
        assert details["confirmed_initial_records"] == saved + 1
        assert (history["code"], history["reason"]) == ("complete", None)

        pages = [(n, "processing", "reading_initial_files") for n in range(3000, saved + 1, 3000)]
        paused = (saved, "unconfirmed", "initial_read_incomplete")
        assert samples == pages + [paused] * (7 - len(pages)), samples


def test_partial_pause_remains_recoverable_when_stale_but_never_skips_proof():
    entry = _entry()
    path = entry.initial_history["files"][0]["path"]
    key = hashlib.sha256(path.encode()).hexdigest()
    prior = "initial_read_incomplete"
    stale, item = _report(entry, seconds_old=31, read_offset=3)
    result = _history(entry, item, stale, "unconfirmed", set(), set(), set(),
                      {key: {"scanned_all": True}}, drain_complete=True, previous_reason=prior)
    assert result == ("unconfirmed", prior)
    fresh, item = _report(entry, read_offset=3)
    assert _history(entry, item, fresh, result[0], set(), set(), set(),
                    previous_reason=prior) == ("processing", "reading_initial_files")
    item["read_boundary"]["files"][0]["offset"] = 6
    assert _history(entry, item, fresh, result[0], {path}, set(), set(),
                    previous_reason=prior) == ("processing", "saving_initial_file_results")
    assert _history(entry, item, stale, result[0], {path}, {path}, set(),
                    previous_reason=prior) == ("processing", "agent_report_stale")
    assert _history(entry, item, fresh, result[0], {path}, {path}, set(),
                    previous_reason=prior) == ("complete", None)
    entry.initial_history = {"applicability": "applicable", "state": "unknown",
                             "reason": "initial_bytes_limit"}
    assert _history(entry, item, fresh, result[0], {path}, {path}, set(),
                    previous_reason=prior) == ("unconfirmed", "initial_bytes_limit")


def test_incomplete_glob_cannot_hide_a_drained_missing_result_in_another_file():
    entry = _entry()
    entry.kind = "glob"
    files = entry.initial_history["files"]
    files.append({**files[0], "path": "/var/log/b", "inode": 12})
    fresh, item = _report(entry, read_offset=3)
    item["read_boundary"]["files"].append({"path": "/var/log/b", "inode": 12, "offset": 6})
    progress = {hashlib.sha256(f["path"].encode()).hexdigest(): {"scanned_all": True}
                for f in files}
    assert _history(entry, item, fresh, None, set(), set(), set(), progress, True) == (
        "unconfirmed", "initial_result_missing")
    paths = {f["path"] for f in files}
    assert _history(entry, item, fresh, None, paths, paths, set(), progress, True) == (
        "unconfirmed", "initial_read_incomplete")
    item["read_boundary"]["files"][0]["offset"] = 6
    for complete, expected in (({"/var/log/b"}, "processing"), (paths, "complete")):
        assert _history(entry, item, fresh, "unconfirmed", paths, complete, set(),
                        previous_reason="initial_read_incomplete")[0] == expected


def test_pause_restarts_partial_scan_after_a_lower_offset_arrived_on_another_partition():
    class Results:
        def __init__(self):
            self.offsets = list(range(1, 3001))

        def file_result_offsets(self, _source, _path, size, after, limit):
            return [offset for offset in self.offsets if after < offset < size][:limit]

    repository = Results()
    collector = IngestTelemetryCollector(repository)
    file = {"path": "/var/log/a", "size": 3001, "record_count": 3001,
            "offsets_digest": _digest(*range(3001))}
    state = SimpleNamespace(history_progress={})
    source = uuid4()
    collector._scan_initial_cohort(source, [file], state)
    repository.offsets.insert(0, 0)
    _, _, progress = collector._scan_initial_cohort(source, [file], state, drain_at="first")
    assert not next(iter(progress.values()))["scanned_all"]
    complete, invalid, _ = collector._scan_initial_cohort(source, [file], state, drain_at="first")
    assert complete == {file["path"]} and not invalid


def test_pause_does_not_use_pre_drain_gap_for_a_glob_path_outside_the_scan_budget():
    class Results:
        def file_result_offsets(self, _source, path, size, after, limit):
            return [i for i in range(after + 1, size)][:limit]

    files = [{"path": "/var/log/a", "size": 3000, "record_count": 3000,
              "offsets_digest": _digest(*range(3000))},
             {"path": "/var/log/b", "size": 1, "record_count": 1, "offsets_digest": _digest(0)}]
    key = hashlib.sha256(b"/var/log/b").hexdigest()
    state = SimpleNamespace(history_progress={key: {"scanned_all": True, "count": 0}})
    collector = IngestTelemetryCollector(Results())
    source = uuid4()
    complete, _, progress = collector._scan_initial_cohort(source, files, state, drain_at="first")
    assert complete == {"/var/log/a"} and not progress.get(key, {}).get("scanned_all")
    complete, invalid, _ = collector._scan_initial_cohort(source, files, state, drain_at="first")
    assert complete == {"/var/log/a", "/var/log/b"} and not invalid


def test_finished_pause_frees_the_page_for_other_paths_and_still_checks_new_evidence():
    entry = _entry(size=9003)
    entry.kind = "glob"
    files = entry.initial_history["files"]
    files[0].update(record_count=3001, last_record_start=9000,
                    offsets_digest=_digest(*range(0, 9003, 3)))
    files.append({**files[0], "path": "/var/log/b", "inode": 12})
    calls = []

    class Results:
        def file_result_offsets(self, _source, path, size, after, limit):
            calls.append((path, after, limit))
            return [n for n in range(0, 9000, 3) if n > after][:limit]

    state = SimpleNamespace(history_progress={})
    source = uuid4()
    for _ in range(3):
        collector = IngestTelemetryCollector(Results())
        complete, invalid, progress = collector._scan_initial_cohort(
            source, files, state, drain_at="first")
    assert calls == [("/var/log/a", -1, 3000), ("/var/log/a", 8997, 3000),
                     ("/var/log/b", -1, 3000), ("/var/log/b", 8997, 3000)]
    assert not complete and not invalid
    assert len(progress) == 2 and all(row["scanned_count"] == 3000 for row in progress.values())
    fresh, item = _report(entry, read_offset=9000)
    item["read_boundary"]["files"].append({"path": "/var/log/b", "inode": 12, "offset": 9000})

    def reason():
        return _history(entry, item, fresh, "unconfirmed", set(), complete, invalid,
                        progress, True, previous_reason="initial_read_incomplete")[1]

    assert reason() == "initial_read_incomplete"
    item["read_boundary"]["files"][1]["offset"] = 9003
    assert reason() == "initial_result_missing"
    item["read_boundary"]["files"][1]["offset"] = 9000
    for changed in ("file_rotated", "initial_content_changed"):
        item["initial_files_status"] = {"state": "unknown", "reason": changed}
        assert reason() == changed


@pytest.mark.parametrize("next_drain,positions", [
    (None, None), ("second", {"0": 1}), ("first", {"0": 1, "1": 1}),
])
def test_completed_pause_rechecks_a_late_lower_offset_on_resume_or_new_drain(next_drain, positions):
    class Results:
        def __init__(self):
            self.offsets = [3]

        def file_result_offsets(self, _source, path, size, after, limit):
            return [n for n in self.offsets if after < n < size][:limit]

    repository = Results()
    source = uuid4()
    files = _entry().initial_history["files"]
    state = SimpleNamespace(history_progress={})
    collector = IngestTelemetryCollector(repository)
    _, _, progress = collector._scan_initial_cohort(
        source, files, state, drain_at="first", drain_scope=("topic", {"0": 1}))
    assert next(iter(progress.values()))["scanned_all"]
    repository.offsets.insert(0, 0)
    complete, invalid, _ = collector._scan_initial_cohort(
        source, files, state, drain_at=next_drain, drain_scope=("topic", positions))
    assert complete == {"/var/log/a"} and not invalid


def test_graph_range_is_bounded_and_timezone_aware():
    now = datetime.now(UTC)
    _range("minute", now - timedelta(hours=12), now, None)
    with pytest.raises(HTTPException):
        _range("minute", now - timedelta(days=2), now, None)
    with pytest.raises(HTTPException):
        _range("hour", now.replace(tzinfo=None), now, None)


def test_linked_api_declares_both_object_permissions():
    def permissions(path):
        route = next(route for route in router.routes if route.path == path)
        return {cell.cell_contents for dependency in route.dependant.dependencies
                for cell in (dependency.call.__closure__ or ())
                if isinstance(cell.cell_contents, str) and cell.cell_contents.endswith(".read")}

    assert permissions("/ingest-telemetry/sources/{source_id}") == {"sources.read"}
    assert permissions("/ingest-telemetry/agents/summary") == {"agents.read"}
    assert permissions("/ingest-telemetry/agents/{agent_id}") == {
        "agents.read", "sources.read"}
    assert permissions("/ingest-telemetry/normalizers/{normalizer_id}") == {
        "normalizers.read", "sources.read"}


def test_linked_api_enforces_both_object_permissions():
    app = FastAPI()
    app.include_router(router)
    rights = set()
    app.dependency_overrides[get_principal] = lambda: (
        None, None, SimpleNamespace(permissions=rights))

    class ReadService:
        def agent_summary(self):
            return {"total": 0, "confirmed_running": 0,
                    "confirmed_stopped_or_faulted": 0, "unknown": 0,
                    "report_stale_after_seconds": 30,
                    "measured_at": datetime.now(UTC).isoformat()}

        def agent(self, agent_id, limit, offset):
            return {"agent_id": str(agent_id), "name": "synthetic",
                    "host_name": "host", "os_kind": "linux",
                    "last_report_received_at": None,
                    "service": {"state": "unknown", "value": None},
                    "sources": [], "total_inputs": 0, "limit": limit,
                    "offset": offset, "desired_revision": 0,
                    "applied_revision": 0, "command": None}

        def normalizer(self, normalizer_id, source_id):
            return {"normalizer_id": str(normalizer_id), "source_id": str(source_id),
                    "processing_state": "unknown", "totals": {},
                    "last_result_at": None, "errors": {},
                    "interval_results": {}, "interval_seconds": 60,
                    "measured_at": None}

    app.dependency_overrides[_service] = ReadService

    @app.exception_handler(DomainError)
    async def domain_error(_request, error):
        return JSONResponse({"code": error.code}, status_code=error.status_code)

    agent_id, source_id, normalizer_id = uuid4(), uuid4(), uuid4()
    with TestClient(app) as client:
        assert client.get("/ingest-telemetry/agents/summary").status_code == 403
        rights.add("agents.read")
        assert client.get("/ingest-telemetry/agents/summary").status_code == 200
        assert client.get(f"/ingest-telemetry/agents/{agent_id}").status_code == 403
        rights.add("sources.read")
        assert client.get(f"/ingest-telemetry/agents/{agent_id}").status_code == 200
        assert client.get(f"/ingest-telemetry/normalizers/{normalizer_id}",
                          params={"source_id": source_id}).status_code == 403
        rights.add("normalizers.read")
        assert client.get(f"/ingest-telemetry/normalizers/{normalizer_id}",
                          params={"source_id": source_id}).status_code == 200


def test_invalid_optional_origin_does_not_block_durable_result():
    agent_id, source_id, delivery_id = uuid4(), uuid4(), uuid4()
    message = KafkaMessage(
        topic="synthetic", partition=0, offset=0, value=b"synthetic",
        received_at=datetime.now(UTC), headers=(
            ("diploma-agent-id", str(agent_id).encode()),
            ("diploma-source-id", str(source_id).encode()),
            ("diploma-delivery-id", str(delivery_id).encode()),
            ("diploma-origin-path", b"bad\npath"),
            ("diploma-origin-offset", b"0"),
        ))
    identity, rejected = _managed_metadata(message, source_id)
    assert identity.delivery_id == delivery_id and rejected is None
    assert identity.origin_path is None and identity.origin_offset is None


def test_durable_offsets_unique_outcomes_and_minute_hour_series(isolated_migration_database):
    _url, database = isolated_migration_database
    now = datetime.now(UTC).replace(microsecond=0)
    with database.session_factory() as session:
        _service, agent_id, _secret, entry, source, normalizer = _bound_source(session)
        source.kafka_topic_identity = "telemetry-generation"
        source.is_enabled = True
        entry.state = "active"
        first = ProcessedKafkaRecord(
            connection_identity=source.connection_id, source_id=source.id,
            normalizer_id=normalizer.id, kafka_topic=source.topic_name,
            kafka_topic_identity=source.kafka_topic_identity, kafka_partition=0,
            kafka_offset=0, result_status="complete",
            backend_received_at=now, backend_processed_at=now)
        session.add(first)
        session.flush()
        session.add(ParsedLog(
            id=uuid4(), source_id=source.id, connection_id=source.connection_id,
            normalizer_id=normalizer.id, normalizer_version=1,
            normalizer_name=normalizer.name, source_name=source.name,
            connection_name="managed", kafka_topic=source.topic_name,
            kafka_partition=0, kafka_offset=0,
            deduplication_key=str(uuid4()), fluent_bit_collected_at=now,
            backend_received_at=now, backend_processed_at=now,
            raw="synthetic", ecs_data={"@timestamp": "2020-01-01T00:00:00Z"},
            normalization_status="complete", normalization_diagnostics=[]))
        session.add(AgentDelivery(
            agent_id=agent_id, source_id=source.id, delivery_id=uuid4(),
            processed_record_id=first.id, result_status="complete",
            origin_path="/var/log/a", origin_path_hash=hashlib.sha256(
                b"/var/log/a").hexdigest(), origin_offset=0))
        failed = ProcessedKafkaRecord(
            connection_identity=source.connection_id, source_id=source.id,
            normalizer_id=normalizer.id, kafka_topic=source.topic_name,
            kafka_topic_identity=source.kafka_topic_identity, kafka_partition=0,
            kafka_offset=3, result_status="failed",
            backend_received_at=now, backend_processed_at=now)
        session.add_all([
            ProcessedKafkaRecord(
                connection_identity=source.connection_id, source_id=source.id,
                normalizer_id=normalizer.id, kafka_topic=source.topic_name,
                kafka_topic_identity=source.kafka_topic_identity, kafka_partition=0,
                kafka_offset=1, result_status="partial",
                backend_received_at=now, backend_processed_at=now),
            ProcessedKafkaRecord(
                connection_identity=source.connection_id, source_id=source.id,
                normalizer_id=normalizer.id, kafka_topic=source.topic_name,
                kafka_topic_identity=source.kafka_topic_identity, kafka_partition=0,
                kafka_offset=2, result_status="complete", duplicate_of_id=first.id,
                backend_received_at=now, backend_processed_at=now),
            failed,
            KafkaCheckpoint(source_identity=source.id, topic_identity="telemetry-generation",
                            partitions={"0": {"low": 0, "high": 5, "committed": 4}},
                            worker_instance=first.id, observed_at=now),
        ])
        session.flush()
        session.add(ProcessingError(
            processed_record_id=failed.id, connection_id=source.connection_id,
            source_id=source.id, normalizer_id=normalizer.id,
            connection_name="managed", source_name=source.name,
            normalizer_name=normalizer.name, normalizer_version=1,
            kafka_topic=source.topic_name, kafka_partition=0, kafka_offset=3,
            raw_payload=b"synthetic", stage="normalization",
            diagnostics=[{"code": "mapping_failed"}],
            backend_received_at=now, backend_processed_at=now))
        session.commit()
        repository = SqlAlchemyTelemetryRepository(session)
        identity = (source.id, source.connection_id, source.kafka_topic_identity, 0)
        assert {tuple(row[:4]) for row in repository.outcomes(*identity, 1, 3)} == {
            ("partial", normalizer.id, False, 1), ("complete", normalizer.id, True, 1),
        }
        assert repository.errors(*identity, 1, 3) == []
        assert repository.errors(*identity, 3, 4) == [(normalizer.id, "mapping_failed", 1)]
        for other in ((uuid4(), *identity[1:]), (source.id, uuid4(), *identity[2:]),
                      (*identity[:2], "other", 0), (*identity[:3], 1)):
            assert repository.outcomes(*other, 0, 4) == []
            assert repository.errors(*other, 0, 4) == []
        assert repository.file_results(source.id, ["/var/log/a"]) == [("/var/log/a", 0, None)]
        assert repository.file_results(uuid4(), ["/var/log/a"]) == []
        assert repository.file_result_offsets(source.id, "/var/log/a", 3, -1, 1) == [0]
        assert repository.file_result_offsets(source.id, "/var/log/a", 3, 0, 1) == []
        assert repository.file_boundary_results(source.id, [{
            "path": "/var/log/a", "size": 3, "last_record_start": 0}]) == {"/var/log/a"}
        assert repository.file_boundary_results(source.id, [{
            "path": "/var/log/a", "size": 6, "last_record_start": 3}]) == set()
        assert IngestTelemetryCollector(repository).collect_one(now)
        current = IngestTelemetryReadService(repository).source(source.id, now)
        assert current["pending"]["value"] == 1
        assert current["processing"]["state"] == "known"
        assert current["processing"]["value"]["totals"] == {
            "complete": 1, "partial": 1, "failed": 1}
        assert current["processing"]["value"]["reasons"] == {"mapping_failed": 1}
        assert current["processing"]["value"]["last_ecs_at"] == now.isoformat()
        assert current["storage"]["value"]["unique_available_events"] == 2
        assert current["storage"]["value"]["hot_copies"] == 2
        assert session.scalar(select(SourceTelemetryMinute).where(
            SourceTelemetryMinute.source_id == source.id)) is not None
        assert session.scalar(select(SourceTelemetryHour).where(
            SourceTelemetryHour.source_id == source.id)) is not None
        stale = IngestTelemetryReadService(repository).source(source.id, now + timedelta(seconds=31))
        assert stale["pending"]["state"] == "stale"


def test_catchup_uses_result_minutes_across_hour_and_does_not_repeat(
        isolated_migration_database):
    _url, database = isolated_migration_database
    now = datetime.now(UTC).replace(minute=2, second=20, microsecond=0) - timedelta(hours=1)
    with database.session_factory() as session:
        _bound_service, agent_id, _secret, entry, source, normalizer = _bound_source(session)
        source.kafka_topic_identity = "catchup-generation"
        entry.state = "active"
        stamps = [now - timedelta(minutes=4), now - timedelta(minutes=3),
                  now - timedelta(minutes=2)]
        for offset, stamp in enumerate(stamps):
            session.add(ProcessedKafkaRecord(
                connection_identity=source.connection_id, source_id=source.id,
                normalizer_id=normalizer.id, kafka_topic=source.topic_name,
                kafka_topic_identity=source.kafka_topic_identity, kafka_partition=0,
                kafka_offset=offset, result_status="complete",
                backend_received_at=stamp, backend_processed_at=stamp))
        session.add(KafkaCheckpoint(
            source_identity=source.id, topic_identity=source.kafka_topic_identity,
            partitions={"0": {"low": 0, "high": 3, "committed": 3}},
            worker_instance=uuid4(), observed_at=now))
        session.commit()
        assert IngestTelemetryCollector(SqlAlchemyTelemetryRepository(session)).collect_one(now)
        first_current = IngestTelemetryReadService(
            SqlAlchemyTelemetryRepository(session)).source(source.id, now)
        assert first_current["processing"]["value"]["delta"]["complete"] == 0
        points = {row.bucket: row.values for row in session.scalars(
            select(SourceTelemetryMinute).where(
                SourceTelemetryMinute.source_id == source.id))}
        for stamp in stamps:
            assert points[stamp.replace(second=0)]["delta"]["complete"] == 1
        assert points[now.replace(second=0)]["delta"].get("complete", 0) == 0
        hours = {row.bucket: row.values for row in session.scalars(
            select(SourceTelemetryHour).where(SourceTelemetryHour.source_id == source.id))}
        assert hours[(now - timedelta(hours=1)).replace(minute=0, second=0)][
            "processed"]["complete"] == 2
        assert hours[now.replace(minute=0, second=0)]["processed"]["complete"] == 1
        assert IngestTelemetryCollector(SqlAlchemyTelemetryRepository(session)).collect_one(
            now + timedelta(seconds=11))
        current = IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session)).source(
            source.id, now + timedelta(seconds=11))
        assert current["processing"]["value"]["totals"]["complete"] == 3
        assert current["processing"]["value"]["delta"]["complete"] == 0
        app = FastAPI()
        app.include_router(router)
        app.dependency_overrides[get_principal] = lambda: (
            None, None, SimpleNamespace(permissions={
                "sources.read", "agents.read", "normalizers.read"}))
        app.dependency_overrides[_service] = lambda: IngestTelemetryReadService(
            SqlAlchemyTelemetryRepository(session))
        with TestClient(app) as client:
            payload = client.get(f"/ingest-telemetry/sources/{source.id}").json()
            assert payload["processing"]["value"]["totals"]["complete"] == 3
            minute_series = client.get(
                f"/ingest-telemetry/sources/{source.id}/series", params={
                    "start": (now - timedelta(minutes=5)).isoformat(),
                    "end": (now + timedelta(minutes=1)).isoformat(),
                    "granularity": "minute"})
            assert minute_series.status_code == 200
            assert sum(point.get("delta", {}).get("complete", 0) for point in
                       minute_series.json()["points"]) == 3
            hour_series = client.get(
                f"/ingest-telemetry/sources/{source.id}/series", params={
                    "start": (now - timedelta(hours=1)).replace(
                        minute=0, second=0).isoformat(),
                    "end": (now + timedelta(minutes=1)).isoformat(),
                    "granularity": "hour"})
            assert hour_series.status_code == 200
            assert sum(point.get("processed", {}).get("complete", 0) for point in
                       hour_series.json()["points"]) == 3
            summary = client.get("/ingest-telemetry/agents/summary")
            card = client.get(f"/ingest-telemetry/agents/{agent_id}", params={
                "limit": 1, "offset": 0})
            rule = client.get(f"/ingest-telemetry/normalizers/{normalizer.id}",
                              params={"source_id": source.id})
            assert (summary.status_code, card.status_code, rule.status_code) == (
                200, 200, 200)
            assert card.json()["sources"][0]["source_id"] == str(source.id)
            assert card.json()["limit"] == 1 and card.json()["total_inputs"] == 1
            assert rule.json()["totals"]["complete"] == 3
            for response in (summary, card, rule):
                payload = response.text
                assert "kafka_topic_identity" not in payload
                assert "control_secret" not in payload
                assert "synthetic log body" not in payload


def test_hour_rollup_keeps_expired_minute_results_at_retention_edge(
        isolated_migration_database):
    _url, database = isolated_migration_database
    hour = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(days=7)
    old, retained = hour + timedelta(minutes=10), hour + timedelta(minutes=20)
    with database.session_factory() as session:
        _bound_service, _agent_id, _secret, _entry, source, _normalizer = _bound_source(session)
        repository = SqlAlchemyTelemetryRepository(session)
        for bucket in (old, retained):
            repository.save_minute(source.id, bucket, {
                "measured_at": bucket.isoformat(),
                "pending": {"state": "known", "value": 83 if bucket == old else 2},
                "storage": {"state": "known", "value": {
                    "unique_available_events": 1 if bucket == old else 2}},
                "delta": {"complete": 1}})
        session.flush()
        repository.rollup_hour(source.id, hour)
        session.commit()
        repository.prune(source.id, hour + timedelta(days=7, minutes=15))
        repository.add_minute_results(source.id, retained, {"complete": 1}, {})
        session.flush()
        repository.rollup_hour(source.id, hour)
        session.commit()
        summary = session.get(SourceTelemetryHour, (source.id, hour)).values
        assert summary["processed"]["complete"] == 3
        assert summary["late_processed"]["complete"] == 1
        assert summary["observed_minutes"] == 2
        assert summary["pending_max"] == 83
        assert summary["pending_end"]["value"] == 2
        assert summary["storage_end"]["value"]["unique_available_events"] == 2
        # A newer result-only point must not replace the last measured sample.
        late_bucket = hour + timedelta(minutes=30)
        repository.add_minute_results(source.id, late_bucket, {"complete": 1}, {})
        session.flush()
        repository.rollup_hour(source.id, hour)
        session.commit()
        app = FastAPI()
        app.include_router(router)
        app.dependency_overrides[get_principal] = lambda: (
            None, None, SimpleNamespace(permissions={"sources.read"}))
        app.dependency_overrides[_service] = lambda: IngestTelemetryReadService(repository)
        with TestClient(app) as client:
            response = client.get(f"/ingest-telemetry/sources/{source.id}/series",
                params={"start": hour.isoformat(),
                        "end": (hour + timedelta(hours=1)).isoformat(),
                        "granularity": "hour"})
            assert response.status_code == 200
            point = response.json()["points"][0]
        assert point["pending_max"] == 83
        assert point["pending_end"]["value"] == 2
        assert point["storage_end"]["value"]["unique_available_events"] == 2


def test_paused_source_uses_durable_drain_boundary_from_first_slice(
        isolated_migration_database):
    _url, database = isolated_migration_database
    now = datetime.now(UTC).replace(microsecond=0)
    with database.session_factory() as session:
        _service, _agent_id, _secret, entry, source, normalizer = _bound_source(session)
        source.kafka_topic_identity = "paused-generation"
        entry.state = "paused"
        entry.drain_boundary = {"topic_identity": "paused-generation",
                                "partitions": {"0": 1}, "observed_at": now.isoformat()}
        session.add(ProcessedKafkaRecord(
            connection_identity=source.connection_id, source_id=source.id,
            normalizer_id=normalizer.id, kafka_topic=source.topic_name,
            kafka_topic_identity=source.kafka_topic_identity, kafka_partition=0,
            kafka_offset=0, result_status="complete",
            backend_received_at=now, backend_processed_at=now))
        session.add(ParsedLog(
            id=uuid4(), source_id=source.id, connection_id=source.connection_id,
            normalizer_id=normalizer.id, normalizer_version=1,
            normalizer_name=normalizer.name, source_name=source.name,
            connection_name="managed", kafka_topic=source.topic_name,
            kafka_partition=0, kafka_offset=0, deduplication_key=str(uuid4()),
            fluent_bit_collected_at=now, backend_received_at=now,
            backend_processed_at=now, raw="paused event",
            ecs_data={"@timestamp": now.isoformat()},
            normalization_status="complete", normalization_diagnostics=[]))
        session.commit()
        assert IngestTelemetryCollector(SqlAlchemyTelemetryRepository(session)).collect_one(now)
        current = IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session)).source(
            source.id, now)
        assert current["pending"]["value"] == 0
        assert current["processing"]["state"] == "known"
        assert current["processing"]["value"]["totals"]["complete"] == 1
        assert current["storage"]["state"] == "known"
        assert current["storage"]["value"]["hot_copies"] == 1
        assert SqlAlchemyParsedLogRepository(session).delete_many(source.id, None, None) == 1
        session.commit()
        assert IngestTelemetryCollector(SqlAlchemyTelemetryRepository(session)).collect_one(
            now + timedelta(seconds=11))
        current = IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session)).source(
            source.id, now + timedelta(seconds=11))
        assert current["storage"]["value"]["unique_available_events"] == 0
        assert current["storage"]["value"]["hot_copies"] == 0
        assert current["storage"]["value"]["unarchived_events"] == 0
        entry.drain_boundary = None
        session.commit()
        assert IngestTelemetryCollector(SqlAlchemyTelemetryRepository(session)).collect_one(
            now + timedelta(seconds=22))
        current = IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session)).source(
            source.id, now + timedelta(seconds=22))
        assert current["pending"]["state"] == "unknown"
        assert current["pending"]["reason"] == "drain_boundary_missing"
        entry.state = "paused_with_gap"
        session.commit()
        assert IngestTelemetryCollector(SqlAlchemyTelemetryRepository(session)).collect_one(
            now + timedelta(seconds=33))
        current = IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session)).source(
            source.id, now + timedelta(seconds=33))
        assert current["pending"]["state"] == "error"
        entry.state = "active"
        session.add(KafkaCheckpoint(
            source_identity=source.id, topic_identity=source.kafka_topic_identity,
            partitions={"0": {"low": 0, "high": 1, "committed": 1}},
            worker_instance=uuid4(), observed_at=now + timedelta(seconds=44)))
        session.commit()
        assert IngestTelemetryCollector(SqlAlchemyTelemetryRepository(session)).collect_one(
            now + timedelta(seconds=44))
        current = IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session)).source(
            source.id, now + timedelta(seconds=44))
        assert current["pending"]["state"] == "known"
        assert current["processing"]["value"]["totals"]["complete"] == 1
        session.get(SourceStorageTally, source.id).baseline_complete = False
        session.commit()
        assert IngestTelemetryCollector(SqlAlchemyTelemetryRepository(session)).collect_one(
            now + timedelta(seconds=55))
        current = IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session)).source(
            source.id, now + timedelta(seconds=55))
        assert current["storage"]["state"] == "unknown"
        assert current["storage"]["reason"] == "legacy_deletion_baseline_unknown"


def test_revoked_agent_requires_fresh_stopped_observation(isolated_migration_database):
    _url, database = isolated_migration_database
    now = datetime.now(UTC)
    with database.session_factory() as session:
        _service, agent_id, _secret, _entry, _source, _normalizer = _bound_source(session)
        agent = session.get(ManagedAgent, agent_id)
        agent.revoked_at = now
        agent.last_report_at = now
        agent.last_observations_received_at = now
        agent.observations = {"service": "running"}
        session.commit()
        assert SqlAlchemyTelemetryRepository(session).agent_summary(now) == (1, 0, 0)
        agent.last_report_at = now - timedelta(minutes=1)
        agent.last_observations_received_at = now - timedelta(minutes=1)
        agent.observations = {"service": "stopped"}
        session.commit()
        assert SqlAlchemyTelemetryRepository(session).agent_summary(now) == (1, 0, 0)
        agent.last_report_at = now
        agent.last_observations_received_at = now
        session.commit()
        assert SqlAlchemyTelemetryRepository(session).agent_summary(now) == (1, 0, 1)


def test_agent_service_requires_usable_signal_in_typed_http_response(
        isolated_migration_database):
    _url, database = isolated_migration_database
    now = datetime.now(UTC)
    with database.session_factory() as session:
        _service_instance, agent_id, _secret, _entry, _source, _normalizer = (
            _bound_source(session))
        agent = session.get(ManagedAgent, agent_id)
        agent.last_report_at = now
        agent.last_observations_received_at = now
        agent.observations = {}
        session.commit()
        read = IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session))
        assert read.agent(agent_id, 25, 0)["service"] == {
            "state": "unknown", "value": None, "observed_at": None,
            "received_at": now.isoformat(), "reason": "service_signal_unavailable",
            "action": "check_agent"}
        assert read.agent_summary(now)["unknown"] == 1
        app = FastAPI()
        app.include_router(router)
        app.dependency_overrides[get_principal] = lambda: (
            None, None, SimpleNamespace(permissions={"sources.read", "agents.read"}))
        app.dependency_overrides[_service] = lambda: read
        with TestClient(app) as client:
            response = client.get(f"/ingest-telemetry/agents/{agent_id}")
            assert response.status_code == 200
            assert response.json()["service"]["state"] == "unknown"
            assert response.json()["service"]["value"] is None
            agent.observations = {"service": "starting"}
            session.commit()
            response = client.get(f"/ingest-telemetry/agents/{agent_id}")
            assert response.status_code == 200
            assert response.json()["service"]["state"] == "unknown"
            assert response.json()["service"]["reason"] == "service_signal_unavailable"
            assert read.agent_summary(now)["unknown"] == 1
            agent.observations = {"service": "running"}
            session.commit()
            response = client.get(f"/ingest-telemetry/agents/{agent_id}")
            assert response.status_code == 200
            assert response.json()["service"]["state"] == "known"
            assert response.json()["service"]["value"] == "running"
            assert read.agent_summary(now)["confirmed_running"] == 1
            agent.last_report_at = now - timedelta(minutes=1)
            agent.last_observations_received_at = now - timedelta(minutes=1)
            session.commit()
            response = client.get(f"/ingest-telemetry/agents/{agent_id}")
            assert response.status_code == 200
            assert response.json()["service"]["state"] == "stale"
            assert read.agent_summary(now)["unknown"] == 1


def test_service_signal_agrees_in_source_and_agent_http(isolated_migration_database):
    _url, database = isolated_migration_database
    now = datetime.now(UTC)
    with database.session_factory() as session:
        _service_instance, agent_id, _secret, entry, source, _normalizer = (
            _bound_source(session))
        agent = session.get(ManagedAgent, agent_id)
        agent.last_report_at = now
        agent.last_observations_received_at = now
        app = FastAPI()
        app.include_router(router)
        app.dependency_overrides[get_principal] = lambda: (
            None, None, SimpleNamespace(permissions={"sources.read", "agents.read"}))
        read = IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session))
        app.dependency_overrides[_service] = lambda: read

        def states(client):
            source_response = client.get(f"/ingest-telemetry/sources/{source.id}")
            agent_response = client.get(f"/ingest-telemetry/agents/{agent_id}")
            assert source_response.status_code == agent_response.status_code == 200
            source_service = source_response.json()["agent"]["value"]["service"]
            card = agent_response.json()
            assert card["sources"][0]["agent"]["value"]["service"] == source_service
            assert card["service"]["state"] == source_service["state"]
            assert card["service"]["reason"] == source_service["reason"]
            return source_service

        with TestClient(app) as client:
            for value in (None, "starting"):
                agent.observations = {"sources": [{"source_id": str(entry.id)}]}
                if value is not None:
                    agent.observations = {**agent.observations, "service": value}
                session.commit()
                assert states(client)["reason"] == "service_signal_unavailable"
                assert read.agent_summary(now)["unknown"] == 1
            agent.observations = {"service": "running",
                "sources": [{"source_id": str(entry.id)}]}
            session.commit()
            assert states(client)["state"] == "known"
            assert read.agent_summary(now)["confirmed_running"] == 1
            agent.last_report_at = now - timedelta(minutes=1)
            agent.last_observations_received_at = now - timedelta(minutes=1)
            session.commit()
            assert states(client)["state"] == "stale"
            assert read.agent_summary(now)["unknown"] == 1
            agent.last_report_at = now
            agent.last_observations_received_at = now
            agent.revoked_at = now
            session.commit()
            assert states(client)["reason"] == "agent_revoked"
            assert read.agent_summary(now)["unknown"] == 1


def test_source_agent_http_projects_only_bounded_report_fields(
        isolated_migration_database):
    _url, database = isolated_migration_database
    now = datetime.now(UTC)
    path = "/tmp/synthetic.log"
    with database.session_factory() as session:
        _service_instance, agent_id, _secret, entry, source, _normalizer = (
            _bound_source(session))
        entry.initial_history = _entry().initial_history
        entry.initial_history["observed_at"] = "SECRET_SAMPLE"
        entry.initial_history["files"][0]["log"] = "SECRET_SAMPLE"
        entry.initial_history["files"][0]["path"] = path
        agent = session.get(ManagedAgent, agent_id)
        agent.last_report_at = now
        agent.last_observations_received_at = now
        agent.observations = {"service": "running", "observed_at": now.isoformat(),
            "uptime_seconds": 10, "log": "SECRET_SAMPLE",
            "sources": [{"source_id": str(entry.id), "kind": "file",
                "selector": "SECRET_SAMPLE" * 500, "status": "active",
                "process_running": True, "process_uptime_seconds": 5,
                "queue_bytes": 12, "log": "SECRET_SAMPLE",
                "read_state": {"status": "reading", "reason": "SECRET_SAMPLE",
                               "log": "SECRET_SAMPLE"},
                "read_boundary": {"status": "known", "log": "SECRET_SAMPLE",
                    "files": [{"path": path, "inode": 11, "offset": 7,
                               "log": "SECRET_SAMPLE"}]},
                "https_kafka_boundary": {"status": "known",
                    "confirmed_records_since_start": 1,
                    "last_progress_at": now.isoformat(), "files": {path: 7},
                    "log": "SECRET_SAMPLE"},
                "tail_warning": {"reason": "SECRET_SAMPLE"}}]}
        session.commit()
        assert IngestTelemetryCollector(SqlAlchemyTelemetryRepository(session)).collect_one(now)
        session.commit()
        app = FastAPI()
        app.include_router(router)
        app.dependency_overrides[get_principal] = lambda: (
            None, None, SimpleNamespace(permissions={"sources.read", "agents.read"}))
        app.dependency_overrides[_service] = lambda: IngestTelemetryReadService(
            SqlAlchemyTelemetryRepository(session))
        with TestClient(app) as client:
            source_response = client.get(f"/ingest-telemetry/sources/{source.id}")
            card_response = client.get(f"/ingest-telemetry/agents/{agent_id}")
            for response in (source_response, card_response):
                assert response.status_code == 200
                assert b"SECRET_SAMPLE" not in response.content
                assert len(response.content) < 20_000
            value = source_response.json()["agent"]["value"]
            assert value["selector"]["value"] == path
            assert value["read_boundary"]["value"] == {"status": "known", "files": [
                {"path": path, "inode": 11, "offset": 7}]}
            assert value["read_state"]["value"] == {"status": "reading"}
            assert value["delivery"]["value"]["files"] == {path: 7}
            boundary = source_response.json()["history"]["initial_boundary"]
            assert boundary["state"] == "captured"
            assert boundary["observed_at"] is None
            assert boundary["files"][0]["path"] == path
            assert source_response.json()["history"]["files"][0]["read_offset"] == 7
            assert source_response.json()["history"]["files"][0][
                "confirmed_delivery_offset"] == 7
            assert card_response.json()["sources"][0]["agent"]["value"] == value

            row = agent.observations["sources"][0]
            row["read_boundary"] = {"status": "known", "files": [
                {"path": "/" + "SECRET_SAMPLE" * 500, "inode": 11, "offset": 7}]}
            row["https_kafka_boundary"]["files"] = {
                "/" + "SECRET_SAMPLE" * 500: 7}
            row["read_state"] = {"status": ["reading"], "log": "SECRET_SAMPLE"}
            row["status"] = ["active"]
            row["queue_bytes"] = -1
            row["initial_files_status"] = {"state": "unknown",
                                           "reason": "secret_sample"}
            agent.observations = {**agent.observations, "sources": [row]}
            session.commit()
            assert IngestTelemetryCollector(SqlAlchemyTelemetryRepository(session)).collect_one(
                now + timedelta(seconds=11))
            session.commit()
            response = client.get(f"/ingest-telemetry/sources/{source.id}")
            assert response.status_code == 200
            assert b"SECRET_SAMPLE" not in response.content
            assert b"secret_sample" not in response.content
            assert len(response.content) < 20_000
            value = response.json()["agent"]["value"]
            for key in ("read_boundary", "delivery", "read_state", "input_state",
                        "queue_bytes"):
                assert value[key]["state"] == "unknown"
                assert value[key]["value"] is None
            assert response.json()["history"]["files"][0]["read_offset"] is None
            assert response.json()["history"]["files"][0][
                "confirmed_delivery_offset"] is None
            assert response.json()["history"]["reason"] == (
                "initial_files_status_unavailable")


def _control_telemetry_app(session):
    app = FastAPI()
    app.include_router(agent_control_router)
    app.include_router(router)
    app.dependency_overrides[get_managed_agent_service] = lambda: ManagedAgentService(
        SqlAlchemyManagedAgentRepository(session))
    app.dependency_overrides[get_principal] = lambda: (
        None, None, SimpleNamespace(permissions={"sources.read", "agents.read"}))
    app.dependency_overrides[_service] = lambda: IngestTelemetryReadService(
        SqlAlchemyTelemetryRepository(session))
    return app


def test_control_report_without_observations_does_not_refresh_typed_evidence(
        isolated_migration_database):
    _url, database = isolated_migration_database
    now = datetime.now(UTC)
    path = "/tmp/synthetic.log"
    with database.session_factory() as session:
        _service_instance, agent_id, secrets, entry, source, _normalizer = (
            _bound_source(session))
        agent = session.get(ManagedAgent, agent_id)
        _service_instance.update_endpoint(agent_id, "https://synthetic.example", None)
        command = session.scalar(select(ManagedCommand).where(
            ManagedCommand.agent_id == agent_id,
            ManagedCommand.kind == "update_endpoint"))
        assert command is not None and command.state == "pending"
        headers = {"Authorization": f"Bearer {secrets['control_secret']}",
                   "X-Agent-ID": str(agent_id)}
        report = {"protocol_version": "agent_control_v1", "agent_id": str(agent_id),
                  "status": "observation", "revision": 0,
                  "observed_at": now.isoformat()}
        observations = {"observed_at": now.isoformat(), "service": "running",
            "sources": [{"source_id": str(entry.id), "status": "prepared",
                "queue_bytes": 0, "read_boundary": {"status": "known", "files": [
                    {"path": path, "inode": 11, "offset": 5}]},
                "https_kafka_boundary": {"status": "known",
                    "confirmed_records_since_start": 1,
                    "last_progress_at": now.isoformat(), "files": {path: 5}}}]}

        def cards(client):
            source_response = client.get(f"/ingest-telemetry/sources/{source.id}")
            agent_response = client.get(f"/ingest-telemetry/agents/{agent_id}")
            summary_response = client.get("/ingest-telemetry/agents/summary")
            assert source_response.status_code == agent_response.status_code == (
                summary_response.status_code) == 200
            source_card = source_response.json()
            agent_card = agent_response.json()
            assert agent_card["sources"][0]["agent"] == source_card["agent"]
            return source_card, agent_card, summary_response.json()

        with TestClient(_control_telemetry_app(session)) as client:
            first = client.post("/agent-control/report", headers=headers,
                                json={**report, "report_seq": 1,
                                      "observations": observations})
            assert first.status_code == 200
            session.refresh(agent)
            assert agent.last_report_at == agent.last_observations_received_at
            source_card, agent_card, summary = cards(client)
            assert source_card["agent"]["state"] == "known"
            assert source_card["agent"]["value"]["queue_bytes"]["state"] == "known"
            assert agent_card["service"]["state"] == "known"
            assert summary["confirmed_running"] == 1

            old = datetime.now(UTC) - timedelta(seconds=31)
            agent.last_report_at = old
            agent.last_observations_received_at = old
            session.commit()
            source_card, agent_card, summary = cards(client)
            assert source_card["agent"]["state"] == "stale"
            assert agent_card["service"]["state"] == "stale"
            assert summary["unknown"] == 1

            command_report = {**report, "report_seq": 2, "status": "applied",
                              "command_id": str(command.id), "revision": command.revision}
            accepted = client.post("/agent-control/report", headers=headers,
                                   json=command_report)
            assert accepted.status_code == 200, accepted.text
            session.refresh(agent)
            session.refresh(command)
            assert agent.report_seq == 2 and command.state == "applied"
            assert agent.last_report_at > old
            assert agent.last_observations_received_at == old
            report_received = agent.last_report_at
            source_card, agent_card, summary = cards(client)
            assert agent_card["last_report_received_at"] == report_received.isoformat()
            assert agent_card["service"]["received_at"] == old.isoformat()
            assert agent_card["service"]["state"] == "stale"
            assert source_card["agent"]["state"] == "stale"
            for name in ("queue_bytes", "read_boundary", "delivery"):
                assert source_card["agent"]["value"][name]["state"] == "stale"
            assert source_card["agent"]["value"]["queue_bytes"]["value"] == 0
            assert summary["confirmed_running"] == 0 and summary["unknown"] == 1

            duplicate = client.post("/agent-control/report", headers=headers,
                                    json=command_report)
            assert duplicate.status_code == 200 and duplicate.json()["report_seq"] == 2
            session.refresh(agent)
            assert agent.last_report_at == report_received
            assert agent.last_observations_received_at == old

    # A new app and DB session still see the old observations as stale.
    with database.session_factory() as session:
        agent = session.get(ManagedAgent, agent_id)
        with TestClient(_control_telemetry_app(session)) as client:
            source_card, agent_card, summary = cards(client)
            assert agent_card["service"]["state"] == "stale"
            assert source_card["agent"]["value"]["queue_bytes"]["state"] == "stale"
            assert summary["unknown"] == 1
            refreshed = client.post("/agent-control/report", headers=headers,
                json={**report, "report_seq": 3,
                      "observed_at": old.isoformat(),
                      "observations": {**observations, "observed_at": old.isoformat()}})
            assert refreshed.status_code == 200, refreshed.text
            session.refresh(agent)
            assert agent.report_seq == 3
            assert agent.last_report_at == agent.last_observations_received_at
            source_card, agent_card, summary = cards(client)
            assert agent_card["service"]["state"] == "known"
            assert source_card["agent"]["value"]["queue_bytes"]["state"] == "known"
            assert agent_card["service"]["observed_at"] == old.isoformat()
            assert summary["confirmed_running"] == 1


def test_report_without_any_observations_keeps_agent_unknown(isolated_migration_database):
    _url, database = isolated_migration_database
    with database.session_factory() as session:
        _service_instance, agent_id, secrets, _entry, source, _normalizer = (
            _bound_source(session))
        agent = session.get(ManagedAgent, agent_id)
        with TestClient(_control_telemetry_app(session)) as client:
            response = client.post("/agent-control/report", headers={
                "Authorization": f"Bearer {secrets['control_secret']}",
                "X-Agent-ID": str(agent_id)}, json={
                "protocol_version": "agent_control_v1", "agent_id": str(agent_id),
                "report_seq": 1, "status": "observation", "revision": 0,
                "observed_at": datetime.now(UTC).isoformat()})
            assert response.status_code == 200
            session.refresh(agent)
            assert agent.report_seq == 1 and agent.last_report_at is not None
            assert agent.last_observations_received_at is None
            source_card = client.get(f"/ingest-telemetry/sources/{source.id}")
            agent_card = client.get(f"/ingest-telemetry/agents/{agent_id}")
            summary = client.get("/ingest-telemetry/agents/summary")
            assert source_card.status_code == agent_card.status_code == summary.status_code == 200
            assert source_card.json()["agent"]["state"] == "unknown"
            assert agent_card.json()["service"]["state"] == "unknown"
            assert agent_card.json()["service"]["received_at"] is None
            assert agent_card.json()["last_report_received_at"] is not None
            assert summary.json()["unknown"] == 1


def test_report_rejects_malformed_nested_observations_without_consuming_sequence(
        isolated_migration_database):
    _url, database = isolated_migration_database
    with database.session_factory() as session:
        service, agent_id, secrets, entry, source, _normalizer = _bound_source(session)
        agent = session.get(ManagedAgent, agent_id)
        before = deepcopy(agent.observations)
        app = FastAPI()
        app.include_router(agent_control_router)
        app.dependency_overrides[get_managed_agent_service] = lambda: service

        @app.exception_handler(DomainError)
        async def domain_error(_request, exc):
            return JSONResponse({"code": exc.code}, status_code=exc.status_code)

        headers = {"Authorization": f"Bearer {secrets['control_secret']}",
                   "X-Agent-ID": str(agent_id)}
        report = {"protocol_version": "agent_control_v1", "agent_id": str(agent_id),
                  "report_seq": 1, "status": "observation", "revision": 0,
                  "observed_at": datetime.now(UTC).isoformat()}
        malformed = [
            {"sources": None},
            {"sources": [{"source_id": str(entry.id), "initial_history": {
                "applicability": "applicable", "state": "unknown", "reason": ["bad"]}}]},
            {"sources": [{"source_id": str(entry.id), "status": ["active"]}]},
        ]
        with TestClient(app) as client:
            for observations in malformed:
                response = client.post("/agent-control/report", headers=headers,
                                       json={**report, "observations": observations})
                assert response.status_code == 422
                assert response.json() == {"code": "report_observations_invalid"}
                session.refresh(agent)
                session.refresh(entry)
                assert agent.report_seq == 0
                assert agent.observations == before
                assert agent.last_report_at is None
                assert entry.initial_history is None

            # The separate ingest endpoint continues to accept work after control refusal.
            entry.state = "active"
            entry.first_started_at = datetime.now(UTC)
            source.is_enabled = True
            source.kafka_topic_identity = "synthetic-topic-identity"
            topic = session.scalar(select(ManagedTopic).where(ManagedTopic.source_id == source.id))
            topic.state = "ready"
            connection = session.get(KafkaConnection, source.connection_id)
            connection.cluster_identity = "synthetic-cluster"
            session.commit()

            class ConfirmingProducer:
                def publish(self, *_args):
                    return True

            with TestClient(create_ingest_app(database, ConfirmingProducer())) as ingest:
                delivered = ingest.post("/api/v1/agent-ingest/batches", headers={
                    "Authorization": f"Bearer {secrets['ingest_secret']}",
                    "X-Agent-ID": str(agent_id)}, json={
                    "protocol_version": "agent_ingest_v1", "batch_id": str(uuid4()),
                    "agent_id": str(agent_id), "input_id": str(entry.id),
                    "source_id": str(source.id), "kind": "work", "records": [{
                        "delivery_id": str(uuid4()),
                        "timestamp": "2026-12-04T00:00:00Z", "log": "synthetic event"}]})
                assert delivered.status_code == 200
                assert delivered.json()["confirmed_records"] == 1

            accepted = client.post("/agent-control/report", headers=headers,
                json={**report, "observations": {"service": "running", "sources": [
                    {"source_id": str(entry.id), "status": "active"}]}})
            assert accepted.status_code == 200
            assert accepted.json()["report_seq"] == 1
            session.refresh(agent)
            assert agent.report_seq == 1


def test_initial_history_paths_are_safe_in_report_legacy_state_and_new_collection(
        isolated_migration_database):
    _url, database = isolated_migration_database
    now = datetime.now(UTC)
    safe_path = "/tmp/synthetic.log"
    bad_paths = ["/tmp/SECRET_SAMPLE\nhidden.log", "/" + "SECRET_SAMPLE" * 500]
    with database.session_factory() as session:
        service, agent_id, secrets, entry, source, _normalizer = _bound_source(session)
        app = FastAPI()
        app.include_router(agent_control_router)
        app.include_router(router)
        app.dependency_overrides[get_managed_agent_service] = lambda: service
        app.dependency_overrides[get_principal] = lambda: (
            None, None, SimpleNamespace(permissions={"sources.read", "agents.read"}))
        app.dependency_overrides[_service] = lambda: IngestTelemetryReadService(
            SqlAlchemyTelemetryRepository(session))
        headers = {"Authorization": f"Bearer {secrets['control_secret']}",
                   "X-Agent-ID": str(agent_id)}
        file = {"path": safe_path, "inode": 11, "device": 2, "size": 6,
                "last_record_start": 3, "record_count": 2,
                "offsets_digest": _digest(0, 3), "content_digest": "a" * 64,
                "log": "SECRET_SAMPLE"}

        def send(client, seq, path):
            candidate = {"applicability": "applicable", "state": "captured",
                         "observed_at": now.isoformat(),
                         "files": [{**file, "path": path}], "log": "SECRET_SAMPLE"}
            response = client.post("/agent-control/report", headers=headers, json={
                "protocol_version": "agent_control_v1", "agent_id": str(agent_id),
                "report_seq": seq, "status": "observation", "revision": 0,
                "observed_at": now.isoformat(), "observations": {"service": "running",
                    "sources": [{"source_id": str(entry.id), "status": "prepared",
                        "initial_history": candidate,
                        "read_boundary": {"status": "known", "files": [
                            {"path": safe_path, "inode": 11, "offset": 6,
                             "log": "SECRET_SAMPLE"}]}}]}})
            assert response.status_code == 200, response.text

        def cards(client):
            source_response = client.get(f"/ingest-telemetry/sources/{source.id}")
            card_response = client.get(f"/ingest-telemetry/agents/{agent_id}")
            assert source_response.status_code == card_response.status_code == 200
            for response in (source_response, card_response):
                assert b"SECRET_SAMPLE" not in response.content
                assert len(response.content) < 20_000
            assert card_response.json()["sources"][0]["history"] == (
                source_response.json()["history"])
            return source_response.json()

        with TestClient(app) as client:
            send(client, 1, safe_path)
            assert entry.initial_history["state"] == "captured"
            assert set(entry.initial_history["files"][0]) == {
                "path", "inode", "device", "size", "last_record_start",
                "record_count", "offsets_digest", "content_digest"}
            assert IngestTelemetryCollector(SqlAlchemyTelemetryRepository(session)).collect_one(now)
            session.commit()
            current = cards(client)
            assert current["history"]["initial_boundary"]["files"][0]["path"] == safe_path
            assert current["history"]["files"][0]["path"] == safe_path
            assert current["history"]["files"][0]["read_offset"] == 6
            assert current["agent"]["value"]["read_boundary"]["value"]["files"][0][
                "offset"] == 6

            state = session.get(SourceTelemetryState, source.id)
            legacy = deepcopy(state.current)
            legacy["history"]["files"][0]["log"] = "SECRET_SAMPLE"
            state.current = legacy
            session.commit()
            current = cards(client)
            assert current["history"]["files"][0]["path"] == safe_path
            assert current["history"]["files"][0]["read_offset"] == 6

            for seq, bad_path in enumerate(bad_paths, start=2):
                entry.initial_history = None
                session.commit()
                send(client, seq, bad_path)
                assert entry.initial_history == {"applicability": "applicable",
                    "state": "unknown", "reason": "initial_snapshot_unconfirmed"}
                assert IngestTelemetryCollector(SqlAlchemyTelemetryRepository(session)).collect_one(
                    now + timedelta(seconds=22 * (seq - 1)))
                session.commit()
                current = cards(client)
                assert current["history"]["code"] == "unconfirmed"
                assert current["history"]["initial_boundary"]["state"] == "unknown"
                assert current["history"]["files"] == []

                # A pre-fix persisted row must also be safe before collection runs again.
                entry.initial_history = {"applicability": "applicable", "state": "captured",
                    "files": [{**file, "path": bad_path}]}
                state = session.get(SourceTelemetryState, source.id)
                legacy = deepcopy(state.current)
                legacy["history"] = {"applicability": "applicable", "code": "complete",
                    "reason": None, "initial_boundary": entry.initial_history,
                    "files": [{"path": bad_path, "inode": 11, "initial_size": 6,
                               "last_record_start": 3, "initial_record_count": 2,
                               "confirmed_initial_records": 2, "read_offset": 6,
                               "confirmed_delivery_offset": 6, "processed_offset": 6,
                               "processed_records": 2, "initial_last_record_saved": True}]}
                state.current = legacy
                state.initial_history_state = "complete"
                session.commit()
                current = cards(client)
                assert current["history"]["code"] == "unconfirmed"
                assert current["history"]["initial_boundary"]["state"] == "unknown"
                assert current["history"]["files"] == []
                assert IngestTelemetryCollector(SqlAlchemyTelemetryRepository(session)).collect_one(
                    now + timedelta(seconds=22 * (seq - 1) + 11))
                session.commit()
                current = cards(client)
                assert current["history"]["code"] == "unconfirmed"
                assert current["history"]["files"] == []


def test_first_positive_read_and_new_glob_file_record_progress_once(
        isolated_migration_database):
    _url, database = isolated_migration_database
    with database.session_factory() as session:
        service, agent_id, _secret, entry, _source, _normalizer = _bound_source(session)
        glob_entry = service.create_input(agent_id, {
            "kind": "glob", "selector": "/tmp/synthetic-*.log"})
        agent = session.get(ManagedAgent, agent_id)

        def send(seq, source_id, files):
            service.report(agent, {"report_seq": seq, "status": "observation",
                "observations": {"sources": [{"source_id": str(source_id),
                    "read_boundary": {"status": "known", "files": deepcopy(files)}}]}})

        path = "/tmp/synthetic.log"
        initial = [{"path": path, "inode": 11, "offset": 6}]
        send(1, entry.id, [{"path": path, "inode": 11, "offset": 0}])
        assert entry.last_read_progress_at is None
        send(2, entry.id, initial)
        first = entry.last_read_progress_at
        assert first is not None
        send(3, entry.id, initial)
        assert entry.last_read_progress_at == first
        send(4, glob_entry.id, [])
        assert glob_entry.last_read_progress_at is None
        glob_first_file = {"path": "/tmp/synthetic-1.log", "inode": 12, "offset": 0}
        send(5, glob_entry.id, [glob_first_file])
        assert glob_entry.last_read_progress_at is None
        glob_first_file["offset"] = 5
        send(6, glob_entry.id, [glob_first_file])
        glob_first = glob_entry.last_read_progress_at
        assert glob_first is not None
        new_file = {"path": "/tmp/synthetic-2.log", "inode": 13, "offset": 0}
        send(7, glob_entry.id, [glob_first_file, new_file])
        assert glob_entry.last_read_progress_at == glob_first
        new_file["offset"] = 5
        send(8, glob_entry.id, [glob_first_file, new_file])
        glob_second = glob_entry.last_read_progress_at
        assert glob_second > glob_first
        send(9, glob_entry.id, [{"path": path, "inode": 11, "offset": -1}])
        assert glob_entry.last_read_progress_at == glob_second
        assert glob_entry.last_read_boundary["files"][-1]["offset"] == 5
        session.commit()
    with database.session_factory() as session:
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        agent = session.get(ManagedAgent, agent_id)
        glob_entry = service.repository.input(glob_entry.id)
        service.report(agent, {"report_seq": 10, "status": "observation",
            "observations": {"sources": [{"source_id": str(glob_entry.id),
                "read_boundary": {"status": "known", "files": [
                    glob_first_file, new_file]}}]}})
        assert glob_entry.last_read_progress_at == glob_second


def test_source_command_follows_relevant_global_and_input_revisions(
        isolated_migration_database):
    _url, database = isolated_migration_database
    with database.session_factory() as session:
        service, agent_id, _secret, entry, source, _normalizer = _bound_source(session)
        for command in session.scalars(select(ManagedCommand).where(
                ManagedCommand.agent_id == agent_id)):
            command.state = "applied"
        session.commit()
        other = service.create_input(agent_id, {
            "kind": "file", "selector": "/tmp/neighbor.log"})
        agent = session.get(ManagedAgent, agent_id)
        stamp = datetime.now(UTC) + timedelta(seconds=1)

        def append(kind, input_id, state, reason=None, affected=()):
            agent.desired_revision += 1
            command = ManagedCommand(
                id=uuid4(), agent_id=agent_id, input_id=input_id,
                revision=agent.desired_revision, kind=kind,
                payload={"affected_input_ids": list(affected)} if affected else {},
                state=state, outcome={"reason": reason} if reason else None,
                created_at=stamp, updated_at=stamp)
            session.add(command)
            session.commit()
            return command

        read = IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session))
        global_stop = append("stop_all_sources", None, "pending",
                             affected=(str(entry.id), str(other.id)))
        assert read.source(source.id)["command"]["kind"] == "stop_all_sources"
        global_stop.state = "failed"
        global_stop.outcome = {"reason": "synthetic failure with secret"}
        session.commit()
        assert read.source(source.id)["command"]["reason"] == "other"
        global_stop.state = "applied"
        session.commit()
        assert read.source(source.id)["command"]["state"] == "applied"
        append("stop_all_sources", None, "pending", affected=(str(other.id),))
        assert read.source(source.id)["command"]["state"] == "applied"
        append("prepare_input", other.id, "pending")
        assert read.source(source.id)["command"]["kind"] == "stop_all_sources"
        append("stop_source", entry.id, "pending")
        assert read.source(source.id)["command"]["kind"] == "stop_source"


def test_agent_stop_records_only_affected_inputs_for_source_telemetry(
        isolated_migration_database):
    _url, database = isolated_migration_database
    with database.session_factory() as session:
        service, agent_id, _secret, entry, source, _normalizer = _bound_source(session)
        for command in session.scalars(select(ManagedCommand).where(
                ManagedCommand.agent_id == agent_id)):
            command.state = "applied"
        entry.state = "active"
        session.commit()
        other = service.create_input(agent_id, {
            "kind": "file", "selector": "/tmp/draft.log"})
        service.stop_agent(agent_id)
        global_stop = session.scalar(select(ManagedCommand).where(
            ManagedCommand.agent_id == agent_id,
            ManagedCommand.kind == "stop_all_sources"))
        assert global_stop.payload["affected_input_ids"] == [str(entry.id)]
        assert str(other.id) not in global_stop.payload["affected_input_ids"]
        assert IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session)).source(
            source.id)["command"]["kind"] == "stop_all_sources"


def test_telemetry_downgrade_refuses_evidence_without_partial_loss(
        isolated_migration_database):
    url, database = isolated_migration_database
    with database.session_factory() as session:
        _service, agent_id, _secret, entry, source, normalizer = _bound_source(session)
        entry.initial_history = _entry().initial_history
        entry.last_read_boundary = {"status": "known", "files": []}
        row = ProcessedKafkaRecord(
            connection_identity=source.connection_id, source_id=source.id,
            normalizer_id=normalizer.id, kafka_topic=source.topic_name,
            kafka_topic_identity="migration-generation", kafka_partition=0,
            kafka_offset=0, result_status="complete",
            backend_received_at=datetime.now(UTC), backend_processed_at=datetime.now(UTC))
        session.add(row)
        session.flush()
        delivery = AgentDelivery(
            agent_id=agent_id, source_id=source.id, delivery_id=uuid4(),
            processed_record_id=row.id, result_status="complete",
            origin_path="/var/log/a", origin_path_hash=hashlib.sha256(
                b"/var/log/a").hexdigest(), origin_offset=0)
        session.add(delivery)
        session.add(SourceTelemetryState(source_id=source.id, positions={"0": 1},
                                         history_progress={"sentinel": {"count": 1}}))
        session.commit()
        before_revision = _revision(session)
        refused = _migration(url, "downgrade", "0038_managed_ingest_uncertain",
                             succeeds=False)
        assert "ingest telemetry evidence must be preserved" in refused
        session.expire_all()
        assert _revision(session) == before_revision
        assert entry.initial_history["files"][0]["offsets_digest"] == _digest(0, 3)
        assert session.get(AgentDelivery, (agent_id, source.id, delivery.delivery_id)).origin_offset == 0
        assert session.get(SourceTelemetryState, source.id).positions == {"0": 1}


def test_empty_telemetry_downgrade_upgrade(isolated_migration_database):
    url, _database = isolated_migration_database
    _migration(url, "downgrade", "0038_managed_ingest_uncertain")
    _migration(url, "upgrade", "head")


def test_upgrade_marks_existing_managed_source_storage_baseline_unknown(
        isolated_migration_database):
    url, database = isolated_migration_database
    with database.session_factory() as session:
        _service, _agent_id, _secret, _entry, source, _normalizer = _bound_source(session)
        # Model a source that predated 0039 without its new report timestamps.
        session.execute(text("UPDATE app.managed_commands SET updated_at = NULL"))
        session.execute(text("UPDATE app.managed_agents SET last_report_at = NULL"))
        session.execute(text("UPDATE app.managed_agents SET last_observations_received_at = NULL"))
        session.commit()
        source_id = source.id
    _migration(url, "downgrade", "0038_managed_ingest_uncertain")
    _migration(url, "upgrade", "head")
    with database.session_factory() as session:
        tally = session.get(SourceStorageTally, source_id)
        assert tally is not None and not tally.baseline_complete


def test_observation_time_upgrade_does_not_backfill_and_downgrade_preserves_evidence(
    isolated_migration_database,
):
    url, database = isolated_migration_database
    old = datetime.now(UTC) - timedelta(minutes=1)
    with database.session_factory() as session:
        _service_instance, agent_id, _secrets, _entry, source, _normalizer = _bound_source(session)
        assert session.get(ManagedAgent, agent_id).last_observations_received_at is None
        initial_revision = _revision(session)
    _migration(url, "downgrade", "0039_ingest_telemetry_origin")
    with database.session_factory() as session:
        session.execute(
            text("""
            UPDATE app.managed_agents
            SET last_report_at = :old,
                observations = jsonb_build_object('service', 'running')
            WHERE id = :agent_id
        """),
            {"old": old, "agent_id": agent_id},
        )
        session.commit()
    _migration(url, "upgrade", "head")
    with database.session_factory() as session:
        agent = session.get(ManagedAgent, agent_id)
        assert agent.last_report_at == old
        assert agent.last_observations_received_at is None
        read = IngestTelemetryReadService(SqlAlchemyTelemetryRepository(session))
        assert read.agent(agent_id, 25, 0)["service"]["state"] == "unknown"
        assert read.source(source.id)["agent"]["state"] == "unknown"
        assert read.agent_summary()["unknown"] == 1
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        service.report(
            agent,
            {"report_seq": 1, "status": "observation", "observations": {"service": "running"}},
        )
        assert agent.last_observations_received_at is not None
        received = agent.last_observations_received_at
    refused = _migration(url, "downgrade", "0039_ingest_telemetry_origin", succeeds=False)
    assert "agent observation receive times must be preserved" in refused
    with database.session_factory() as session:
        assert _revision(session) == initial_revision
        assert session.get(ManagedAgent, agent_id).last_observations_received_at == received
