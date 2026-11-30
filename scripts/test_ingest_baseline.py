"""Addressed contracts of the permanent TASK-46 measurement helper."""

from __future__ import annotations

import base64
import json
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import pytest
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka import version as kafka_version

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))
sys.path.insert(0, str(ROOT / "scripts"))

import ingest_baseline
from app.ecs import PackagedEcsCatalog
from app.normalization.engine import NormalizationEngine
from ingest_baseline import (
    _LINUX_TOPIC_ID_SCRIPT,
    FIXTURE,
    _ApiSample,
    _case_plan,
    _docker_stats,
    _drain_state,
    _fluent_bit_config,
    _iis_rule,
    _Input,
    _interval_rates,
    _is_drained,
    _linux_topic_identity,
    _percentiles,
    _poll_samples,
    _precreate_topic,
    _prepare_inputs,
    _retry_coordinator,
    _topic_id_bytes,
    _verify_event_identities,
    _volume_sizes,
    _wait_for_agent_ready,
)

TEST_TOPIC_UUID = UUID("12345678-1234-5678-1234-567812345678")
TEST_TOPIC_BASE64 = base64.urlsafe_b64encode(TEST_TOPIC_UUID.bytes).decode().rstrip("=")


def test_iis_rule_processes_all_fixture_events_and_preserves_rid_and_event_time():
    engine = NormalizationEngine(PackagedEcsCatalog.load())
    rule = _iis_rule()
    lines = FIXTURE.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 3004
    assert all(line.startswith("#") for line in lines[:4])
    headers = [
        engine.normalize(rule, {"timestamp": "2026-11-27T00:00:00Z", "log": line})
        for line in lines[:4]
    ]
    assert {result.status for result in headers} == {"failed"}
    assert {result.diagnostics[0].code for result in headers} == {"no_variant_matched"}
    results = [
        engine.normalize(rule, {"timestamp": "2026-11-27T00:00:00Z", "log": line})
        for line in lines[4:]
    ]
    assert {result.status for result in results} == {"complete"}
    assert results[0].ecs_data["@timestamp"] == "2026-10-18T00:00:00Z"
    assert results[0].ecs_data["url"]["query"] == "rid=00000000"
    assert results[-1].ecs_data["url"]["query"] == "rid=00002999"
    assert all(
        result.ecs_data["message"] == line
        for result, line in zip(results, lines[4:], strict=True)
    )


def test_case_matrix_and_fluent_bit_settings_match_product_tail_template(tmp_path):
    assert [rate for _, rate, _ in _case_plan("triple10")] == [10, 10, 10]
    assert _case_plan("mixed") == [("current1", 10, False), ("existing_file", 0, True)]
    with pytest.raises(ValueError):
        _case_plan("unknown")
    item = _Input(
        "current1",
        10,
        False,
        "task46-test-1",
        "source",
        "agent",
        "user",
        "pass",
        tmp_path / "input.log",
        tmp_path / "state",
        tmp_path / "fluent-bit.conf",
    )
    config = _fluent_bit_config(
        item, {"KAFKA_PUBLIC_HOST": "127.0.0.1", "KAFKA_HOST_PORT": "19092"}
    )
    assert "Tag diploma.agent.1" in config
    assert "Match diploma.agent.1" in config
    assert "DB /var/lib/fluent-bit/task46-test-1-t.db" in config
    assert "Read_from_Head On" in config
    assert "Refresh_Interval" not in config
    assert "Flush 1" in config
    assert "Topics task46-test-1" in config


def test_three_partition_reconciliation_requires_each_durable_prefix_and_commit(
    tmp_path,
):
    item = _Input(
        "current1",
        10,
        False,
        "topic",
        "source",
        "agent",
        "user",
        "pass",
        tmp_path / "input.log",
        tmp_path / "state",
        tmp_path / "config",
    )
    item.submitted = 1500
    parts = [
        {"partition": 0, "low": 0, "high": 500, "committed_next": 500},
        {"partition": 1, "low": 0, "high": 500, "committed_next": 500},
        {"partition": 2, "low": 0, "high": 500, "committed_next": 500},
    ]
    db_parts = {
        part: {
            "count": 500,
            "min_offset": 0,
            "max_offset": 499,
            "contiguous_observed": True,
            "durable_next_if_contiguous": 500,
        }
        for part in range(3)
    }
    snapshot = {
        "kafka": {"current1": {"partitions": parts}},
        "database": {
            "sources": {
                "current1": {
                    "processed_records": 1500,
                    "result_status": {"complete": 1500},
                    "events": {"complete": 1500},
                    "errors": {},
                    "partitions": db_parts,
                }
            }
        },
    }
    assert _is_drained(_drain_state(snapshot, [item], "single10"))
    parts[1]["committed_next"] = 499
    assert not _is_drained(_drain_state(snapshot, [item], "single10"))
    parts[1]["committed_next"] = 500
    db_parts[1]["min_offset"] = 1
    assert not _is_drained(_drain_state(snapshot, [item], "single10"))


def test_percentiles_keep_actual_count_and_ceil_rank():
    assert _percentiles([]) == {"n": 0, "p50": None, "p95": None, "max": None}
    assert _percentiles(list(range(1, 21))) == {
        "n": 20,
        "p50": 10.5,
        "p95": 19,
        "max": 20,
    }


def test_api_identity_check_keeps_complete_rids_through_release_and_rejects_duplicates(tmp_path):
    item = _Input("current1", 10, False, "topic", "source", "agent", "user", "pass",
                  tmp_path / "input", tmp_path / "state", tmp_path / "config")
    item.submitted = 3

    class Engine:
        @contextmanager
        def connect(self):
            yield object()

    def event(identifier, rid, status="complete"):
        return {"id": identifier, "normalization_status": status,
                "fields": {"url": {"query": f"rid={rid:08d}"}}}

    class Api:
        def __init__(self, pages):
            self.pages = iter(pages)

        def request(self, method, path, request, timeout):
            assert method == "POST" and path.endswith("/source/search")
            assert timeout == 30 and request["limit"] == 100
            return next(self.pages)

    before = Api([{"items": [event("a", 0), event("b", 1), event("c", 2),
                              event("partial", 3, "partial")],
                   "has_more": False}])
    after = Api([{"items": [event("c", 2), event("partial", 3, "partial")],
                  "has_more": True, "next_cursor": "next"},
                 {"items": [event("a", 0), event("b", 1)], "has_more": False}])
    first = _verify_event_identities(Engine(), [item], before)[item.name]
    second = _verify_event_identities(Engine(), [item], after)[item.name]
    assert first["complete_ecs_count"] == second["complete_ecs_count"] == 3
    assert first["rid_sha256"] == second["rid_sha256"]
    assert second["unique_event_ids"] == 4 and second["noncomplete_events"] == 1
    duplicate = Api([{"items": [event("a", 0), event("a", 1)], "has_more": False}])
    with pytest.raises(RuntimeError, match="repeated an event"):
        _verify_event_identities(Engine(), [item], duplicate)


def test_interval_complete_rate_stays_constant_when_archive_releases_hot_row(tmp_path):
    item = _Input("current1", 10, False, "topic", "source", "agent", "user", "pass",
                  tmp_path / "input", tmp_path / "state", tmp_path / "config")
    positions = {"current1": {"partitions": [
        {"low": 0, "high": 1, "committed_next": 1}]}}
    first = {"elapsed_seconds": 0, "kafka": positions, "database": {"sources": {
        item.name: {"processed_records": 1, "events": {"complete": 1},
                    "archive": {"complete": 1, "complete_pending": 0}}}}}
    last = {"elapsed_seconds": 5, "kafka": positions, "database": {"sources": {
        item.name: {"processed_records": 1, "events": {"complete": 1},
                    "archive": {"complete": 1, "complete_pending": 0}}}}}
    rates = _interval_rates(first, last, [item])["sources"][item.name]
    assert rates["complete_ecs_delta"] == 0
    assert rates["archive"]["complete_delta"] == 0


def test_storage_volume_measurement_uses_allocated_blocks_without_changing_speed_basis():
    commands = []

    def command(args, *, env, capture, timeout):
        commands.append(args)
        assert capture and timeout == 20
        return "4096 /synthetic"

    allocated = _volume_sizes(["docker", "compose"], {}, command, allocated=True)
    assert all(item["basis"] == "allocated_blocks" for item in allocated.values())
    assert all(args[-3:-1] == ["-s", "-B1"] for args in commands)
    commands.clear()
    apparent = _volume_sizes(["docker", "compose"], {}, command)
    assert all(item["basis"] == "apparent_size" for item in apparent.values())
    assert all(args[-2] == "-sb" for args in commands)


def test_api_observer_fairly_polls_sources_and_records_negative_bounds():
    class AbsentApi:
        def request(self, method, path, data, timeout):
            assert method == "POST" and path.endswith("/search") and timeout == 15
            assert data["filters"][0]["field"] == "message"
            return {"items": []}

    appeared = time.monotonic() - 1
    samples = [
        _ApiSample("source-a", "source-a", str(index), f"line {index}", "at", appeared)
        for index in range(10)
    ] + [
        _ApiSample("source-b", "source-b", str(index), f"line {index}", "at", appeared)
        for index in range(10)
    ]
    durations = []
    assert _poll_samples(AbsentApi(), samples, durations, max_checks=4) == []
    assert sum(sample.attempts for sample in samples[:10]) == 2
    assert sum(sample.attempts for sample in samples[10:]) == 2
    assert len(durations) == 4
    assert all(
        sample.last_absent_mono is not None for sample in samples if sample.attempts
    )


def test_coordinator_query_retries_only_transient_handoff_with_deadline():
    attempts = []

    def transient(remaining):
        attempts.append(remaining)
        if len(attempts) < 4:
            code = (
                KafkaError.NOT_COORDINATOR
                if len(attempts) == 1
                else KafkaError.COORDINATOR_LOAD_IN_PROGRESS
                if len(attempts) == 2
                else KafkaError.COORDINATOR_NOT_AVAILABLE
            )
            raise KafkaException(KafkaError(code, "synthetic coordinator handoff"))
        return (0, 1, 2)

    result, retries = _retry_coordinator(
        transient, deadline_seconds=1, initial_backoff=0, sleep=lambda _: None
    )
    assert result == (0, 1, 2)
    assert retries == 3
    assert len(attempts) == 4

    def denied(_remaining):
        raise KafkaException(
            KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED, "synthetic ACL denial")
        )

    with pytest.raises(KafkaException):
        _retry_coordinator(
            denied, deadline_seconds=1, initial_backoff=0, sleep=lambda _: None
        )

    elapsed = [0.0]

    def never_ready(_remaining):
        raise KafkaException(
            KafkaError(KafkaError.NOT_COORDINATOR, "synthetic coordinator handoff")
        )

    with pytest.raises(RuntimeError, match=r"deadline; last_code=16"):
        _retry_coordinator(
            never_ready,
            deadline_seconds=0.3,
            initial_backoff=0.2,
            clock=lambda: elapsed[0],
            sleep=lambda seconds: elapsed.__setitem__(0, elapsed[0] + seconds),
        )
    assert elapsed[0] == pytest.approx(0.3)


@pytest.mark.parametrize("worker_present", [False, True])
def test_docker_stats_maps_compose_ids_and_fluent_container_name(worker_present):
    ids = {"api": "a" * 64, "postgres": "b" * 64, "kafka": "c" * 64}
    if worker_present:
        ids["archive-worker"] = "d" * 64
    agent_name = "task46-fluent-current1"
    rows = [
        {"ID": ident[:12], "Container": f"task46-{service}-1", "CPUPerc": f"{index}%"}
        for index, (service, ident) in enumerate(ids.items(), start=1)
    ]
    rows.append({"ID": "e" * 12, "Container": agent_name,
                 "CPUPerc": f"{len(ids) + 1}%"})
    stats_calls = []
    ps_calls = []

    def command(args, **_kwargs):
        if args[-3] == "ps":
            ps_calls.append(args[-1])
            return ids.get(args[-1], "")
        stats_calls.append(args)
        return "\n".join(json.dumps(row) for row in rows)

    actual = _docker_stats(
        ["docker", "compose"],
        [SimpleNamespace(name="current1", container=agent_name)],
        {},
        command,
    )
    expected = {
        "api": "1%",
        "postgres": "2%",
        "kafka": "3%",
        "fluent_bit_current1": f"{len(ids) + 1}%",
    }
    if worker_present:
        expected["archive-worker"] = "4%"
    assert {name: row["CPUPerc"] for name, row in actual.items()} == expected
    assert ps_calls == ["api", "postgres", "kafka", "archive-worker"]
    assert len(stats_calls) == 1
    assert all(ident in stats_calls[0] for ident in ids.values())
    assert ("d" * 64 in stats_calls[0]) is worker_present
    assert agent_name in stats_calls[0]


def test_agent_registration_waits_through_retry_until_operation_and_topic_ready():
    operation_states = iter(("retry", "running", "succeeded"))
    agent_states = iter(("error", "error", "ready"))
    elapsed = [0.0]
    sleeps = [31.0, 1.0]
    calls = []

    class Api:
        def request(self, method, path, *, timeout):
            calls.append((method, path, timeout))
            if "/operations/" in path:
                state = next(operation_states)
                return {"state": state, "attempts": 2, "safe_error": None}
            state = next(agent_states)
            return {
                "id": "agent-id",
                "state": state,
                "topics": [{"state": "ready" if state == "ready" else "error"}],
                "safe_error": "check Kafka" if state == "error" else None,
            }

    ready = _wait_for_agent_ready(
        Api(),
        {"id": "agent-id", "operation_id": "registration-id"},
        "existing_file",
        timeout_seconds=180,
        clock=lambda: elapsed[0],
        sleep=lambda _seconds: elapsed.__setitem__(0, elapsed[0] + sleeps.pop(0)),
    )
    assert ready["state"] == "ready" and ready["topics"][0]["state"] == "ready"
    assert len(calls) == 6 and all(0 < timeout <= 20 for _, _, timeout in calls)
    assert elapsed[0] == 32


def test_agent_registration_retry_times_out_with_last_states():
    elapsed = [0.0]
    calls = []

    class Api:
        def request(self, method, path, *, timeout):
            calls.append((method, path, timeout))
            if "/operations/" in path:
                return {"state": "retry", "attempts": 3, "safe_error": "retry"}
            return {
                "id": "agent-id",
                "state": "error",
                "topics": [{"state": "error"}],
                "safe_error": "check Kafka",
            }

    with pytest.raises(
        RuntimeError, match="timed out after 2.5s.*operation=retry, attempts=3"
    ):
        _wait_for_agent_ready(
            Api(),
            {"id": "agent-id", "operation_id": "registration-id"},
            "existing_file",
            timeout_seconds=2.5,
            clock=lambda: elapsed[0],
            sleep=lambda seconds: elapsed.__setitem__(0, elapsed[0] + seconds),
        )
    assert elapsed[0] == pytest.approx(2.5)
    assert len(calls) == 6


@pytest.mark.parametrize(
    ("operation_state", "agent_state", "message"),
    (
        ("failed", "error", "failed"),
        ("failed", "ready", "failed"),
        ("retry", "revoked", "was revoked"),
    ),
)
def test_agent_registration_terminal_states_fail_immediately(
    operation_state, agent_state, message
):
    class Api:
        def request(self, method, path, *, timeout):
            if "/operations/" in path:
                return {
                    "state": operation_state,
                    "attempts": 5,
                    "safe_error": "terminal",
                }
            return {
                "id": "agent-id",
                "state": agent_state,
                "topics": [{"state": "ready" if agent_state == "ready" else "error"}],
                "safe_error": "terminal",
            }

    with pytest.raises(RuntimeError, match=f"provisioning {message}"):
        _wait_for_agent_ready(
            Api(),
            {"id": "agent-id", "operation_id": "registration-id"},
            "existing_file",
            clock=lambda: 0.0,
            sleep=lambda _: pytest.fail("Terminal state must not be retried"),
        )


def test_agent_registration_does_not_accept_ready_after_deadline():
    elapsed = [0.0]

    class Api:
        def request(self, method, path, *, timeout):
            if "/operations/" in path:
                elapsed[0] = 0.5
                return {"state": "succeeded", "attempts": 2, "safe_error": None}
            elapsed[0] = 1.01
            return {
                "id": "agent-id",
                "state": "ready",
                "topics": [{"state": "ready"}],
                "safe_error": None,
            }

    with pytest.raises(RuntimeError, match="timed out after 1s"):
        _wait_for_agent_ready(
            Api(),
            {"id": "agent-id", "operation_id": "registration-id"},
            "existing_file",
            timeout_seconds=1,
            clock=lambda: elapsed[0],
            sleep=lambda _: pytest.fail("Deadline must prevent success"),
        )


def test_precreated_topic_has_three_partitions_and_verified_identity():
    topic = "task46-isolated-1"
    created = []
    described = []

    class Future:
        def __init__(self, value=None):
            self.value = value

        def result(self, timeout):
            assert 0 < timeout <= 15
            return self.value

    class Admin:
        def __init__(self):
            self.list_calls = 0

        def list_topics(self, *, timeout):
            assert 0 < timeout <= 15
            self.list_calls += 1
            topics = (
                {}
                if self.list_calls == 1
                else {
                    topic: SimpleNamespace(
                        error=None, partitions={0: None, 1: None, 2: None}
                    )
                }
            )
            return SimpleNamespace(cluster_id="isolated-cluster", topics=topics)

        def create_topics(self, new_topics, *, request_timeout):
            assert request_timeout == 15
            created.extend(new_topics)
            return {topic: Future()}

        def describe_topics(self, names, *, request_timeout):
            assert 0 < request_timeout <= 5
            described.append(names)
            return {
                topic: Future(
                    SimpleNamespace(topic_id=TEST_TOPIC_BASE64, partitions=[0, 1, 2])
                )
            }

    actual = _precreate_topic(topic, {}, admin_client=Admin())
    assert actual == {
        "host_topic_identity_diagnostic": TEST_TOPIC_BASE64,
        "partition_count": 3,
        "cluster_identity": "isolated-cluster",
    }
    assert len(created) == len(described) == 1
    assert (
        created[0].topic,
        created[0].num_partitions,
        created[0].replication_factor,
    ) == (topic, 3, 1)


@pytest.mark.parametrize("mode", ("collision", "unconfirmed"))
def test_precreate_rejects_existing_or_ambiguous_topic(mode):
    topic = "task46-isolated-1"
    creates = []

    class Admin:
        def list_topics(self, *, timeout):
            topics = {topic: SimpleNamespace()} if mode == "collision" else {}
            return SimpleNamespace(cluster_id="isolated-cluster", topics=topics)

        def create_topics(self, new_topics, *, request_timeout):
            creates.extend(new_topics)

            class Future:
                def result(self, timeout):
                    raise KafkaException(
                        KafkaError(
                            KafkaError._TIMED_OUT, "synthetic uncertain response"
                        )
                    )

            return {topic: Future()}

        def describe_topics(self, names, *, request_timeout):
            pytest.fail("Ambiguous create must not be accepted as attachment")

    with pytest.raises(
        RuntimeError,
        match=(
            "already exists" if mode == "collision" else "creation was not confirmed"
        ),
    ):
        _precreate_topic(topic, {}, admin_client=Admin())
    assert len(creates) == (0 if mode == "collision" else 1)


def test_topic_id_comparison_uses_exact_128_bits_across_string_formats():
    assert _topic_id_bytes(TEST_TOPIC_BASE64) == TEST_TOPIC_UUID.bytes
    assert _topic_id_bytes(str(TEST_TOPIC_UUID)) == TEST_TOPIC_UUID.bytes
    assert _topic_id_bytes(TEST_TOPIC_UUID.hex) == TEST_TOPIC_UUID.bytes
    assert _topic_id_bytes("/////////////////////w") == bytes([255] * 16)
    assert _topic_id_bytes("_____________________w") == bytes([255] * 16)
    assert _topic_id_bytes("AAAAAAAAAAAAAAAAAAAAAA") == bytes(16)
    assert _topic_id_bytes(
        str(UUID("12345678-1234-5678-1234-567812345679"))
    ) != _topic_id_bytes(TEST_TOPIC_BASE64)
    with pytest.raises(ValueError):
        _topic_id_bytes("topic-id-1")


@pytest.mark.parametrize("eventually_ready", (True, False))
def test_linux_topic_id_waits_for_nonzero_or_times_out(eventually_ready):
    topic = "task46-isolated-1"
    compile(_LINUX_TOPIC_ID_SCRIPT, "<linux-topic-id>", "exec")
    assert "KAFKA_RUNTIME_PASSWORD_FILE" in _LINUX_TOPIC_ID_SCRIPT
    assert "create_topics" not in _LINUX_TOPIC_ID_SCRIPT
    elapsed = [0.0]
    calls = []

    def command(args, **kwargs):
        calls.append((args, kwargs))
        assert args[:2] == ["docker", "compose"]
        assert args[2:8] == ["exec", "-T", "api", "python", "-B", "-c"]
        assert args[-1] == topic and args[-2] == _LINUX_TOPIC_ID_SCRIPT
        assert kwargs["capture"] and 0 < kwargs["timeout"] <= 20
        identity = (
            TEST_TOPIC_BASE64
            if eventually_ready and len(calls) > 1
            else "AAAAAAAAAAAAAAAAAAAAAA"
        )
        return json.dumps(
            {
                "topic": topic,
                "cluster_id": "isolated-cluster",
                "metadata_partition_count": 3,
                "partition_count": 3,
                "topic_id": identity,
                "error_code": None,
                "confluent_version": "2.16.2",
            }
        )

    kwargs = {
        "clock": lambda: elapsed[0],
        "sleep": lambda seconds: elapsed.__setitem__(0, elapsed[0] + seconds),
    }
    if eventually_ready:
        assert (
            _linux_topic_identity(
                topic, "isolated-cluster", ["docker", "compose"], {}, command, **kwargs
            )["topic_id"]
            == TEST_TOPIC_BASE64
        )
        assert len(calls) == 2 and elapsed[0] == 1
    else:
        with pytest.raises(
            RuntimeError,
            match="did not become ready.*last_topic_id='AAAAAAAAAAAAAAAAAAAAAA'",
        ):
            _linux_topic_identity(
                topic, "isolated-cluster", ["docker", "compose"], {}, command, **kwargs
            )
        assert elapsed[0] == 30 and len(calls) == 30


@pytest.mark.parametrize(
    ("field", "value"),
    (
        ("cluster_id", "other-cluster"),
        ("metadata_partition_count", 2),
        ("partition_count", 2),
    ),
)
def test_linux_topic_id_rejects_other_cluster_or_partitions(field, value):
    topic = "task46-isolated-1"
    observed = {
        "topic": topic,
        "cluster_id": "isolated-cluster",
        "metadata_partition_count": 3,
        "partition_count": 3,
        "topic_id": TEST_TOPIC_BASE64,
        "error_code": None,
    }
    observed[field] = value
    with pytest.raises(
        RuntimeError,
        match=("cluster identity" if field == "cluster_id" else "partition count"),
    ):
        _linux_topic_identity(
            topic,
            "isolated-cluster",
            ["docker", "compose"],
            {},
            lambda *_args, **_kwargs: json.dumps(observed),
        )


@pytest.mark.parametrize("matching_identity", (True, False))
def test_precreated_topic_attaches_agent_and_keeps_api_setup(
    tmp_path, monkeypatch, matching_identity
):
    project = "diploma_t21_isolated"
    topic = "task46-isolated-1"
    damaged_host_id = "/////7xOSer/////uy42Wg"
    precreated = []
    monkeypatch.setattr(
        ingest_baseline,
        "_precreate_topic",
        lambda name, _env: (
            precreated.append(name)
            or {
                "host_topic_identity_diagnostic": damaged_host_id,
                "partition_count": 3,
                "cluster_identity": "isolated-cluster",
            }
        ),
    )
    calls = []

    class Api:
        def request(self, method, path, data=None, **kwargs):
            calls.append((method, path, data))
            if path == "/kafka-connections":
                return {"id": "connection-id"}
            if path == "/normalizers":
                return {"id": "normalizer-id"}
            if path == "/agents" and method == "POST":
                return {"id": "agent-id", "operation_id": "operation-id"}
            if path.endswith("/operations/operation-id"):
                return {"state": "succeeded", "attempts": 1, "safe_error": None}
            if path == "/agents/agent-id" and method == "GET":
                return {
                    "id": "agent-id",
                    "state": "ready",
                    "safe_error": None,
                    "topics": [
                        {
                            "topic_name": topic,
                            "topic_identity": (
                                str(TEST_TOPIC_UUID)
                                if matching_identity
                                else "12345678-1234-5678-1234-567812345679"
                            ),
                            "source_id": "source-id",
                            "state": "ready",
                        }
                    ],
                }
            if path.endswith("/credentials/claim"):
                return {"username": "agent-user", "password": "synthetic-password"}
            return {}

    def command(args, **kwargs):
        assert args[-1] == topic and args[-2] == _LINUX_TOPIC_ID_SCRIPT
        return json.dumps(
            {
                "topic": topic,
                "cluster_id": "isolated-cluster",
                "metadata_partition_count": 3,
                "partition_count": 3,
                "topic_id": TEST_TOPIC_BASE64,
                "error_code": None,
                "confluent_version": "2.16.2",
            }
        )

    if matching_identity:
        sources = _prepare_inputs(
            Api(),
            tmp_path,
            project,
            [("current1", 10, False)],
            {},
            ["docker", "compose"],
            command,
        )
        assert len(sources) == 1 and sources[0].topic_identity == TEST_TOPIC_BASE64
        assert sources[0].host_topic_identity_diagnostic == damaged_host_id
        assert sources[0].path.is_file()
        assert ("POST", "/agents/agent-id/credentials/claim", None) in calls
        assert (
            "PUT",
            "/sources/source-id/normalizer",
            {"normalizer_id": "normalizer-id"},
        ) in calls
        assert ("POST", "/sources/source-id/enable", None) in calls
    else:
        with pytest.raises(RuntimeError, match="identity differs") as error:
            _prepare_inputs(
                Api(),
                tmp_path,
                project,
                [("current1", 10, False)],
                {},
                ["docker", "compose"],
                command,
            )
        assert f"host_id_untrusted={damaged_host_id!r}" in str(error.value)
        assert f"linux_id={TEST_TOPIC_BASE64!r}" in str(error.value)
        assert "assigned_id='12345678-1234-5678-1234-567812345679'" in str(error.value)
        assert "cluster_id='isolated-cluster'" in str(error.value)
        assert f"host_confluent_version={kafka_version()!r}" in str(error.value)
        assert "linux_confluent_version='2.16.2'" in str(error.value)
        assert not any(path.endswith("/credentials/claim") for _, path, _ in calls)
    assert precreated == [topic]
    agent_post = next(
        data for method, path, data in calls if method == "POST" and path == "/agents"
    )
    assert agent_post["topics"] == [
        {"connection_id": "connection-id", "topic_name": topic, "action": "attach"}
    ]
