"""Addressed contracts for the eight-case TASK-46 Compose matrix."""

from __future__ import annotations

import json
import sys
import time
from collections import Counter
from itertools import pairwise
from pathlib import Path
from threading import Event
from types import SimpleNamespace

import pytest

from scripts import agent_test_profiles as profiles
from scripts import ingest_baseline
from scripts import managed_ingest_performance as managed_performance

PROJECT = "diploma_t21_matrix_test"
VOLUMES = {f"{PROJECT}_{name}" for name in ("postgres_data", "kafka_data", "frontend_node_modules")}
DETACHED_NAME = "task46-detached-" + "0" * 32


def test_backend_db_excludes_tests_that_need_a_real_broker():
    nodes = {Path(node).name for node in profiles.backend_db_test_nodes()}
    assert nodes.isdisjoint(profiles.BROKER_ONLY_BACKEND_TESTS)
    assert "test_managed_topic_fix52_4.py" in profiles.BROKER_ONLY_BACKEND_TESTS
    assert "test_auth_foundation.py" in nodes


def test_managed_archive_control_uses_four_scheduled_boundaries():
    assert managed_performance._control_targets(123.25) == (
        153.25, 193.25, 233.25, 273.25)


def test_managed_archive_control_rates_use_actual_counter_clocks(monkeypatch):
    monkeypatch.setattr(managed_performance, "_tail_rows", lambda _path, offset: offset)
    item = SimpleNamespace(name="source-0", path="synthetic.log")
    def boundary(at, submitted, tail, complete, high, committed):
        return {"input_seconds": at, "ecs_seconds": at + 0.1,
                "tail_seconds": at + 0.2, "kafka_seconds": at + 0.3,
                "input_submitted": {"source-0": submitted},
                "tail_cursor_bytes": {"source-0": tail},
                "complete": {"source-0": complete},
                "kafka": {"source-0": {"partitions": [
                    {"low": 0, "high": high, "committed_next": committed}]}}}
    first = boundary(30, 12000, 12000, 1000, 13000, 1000)
    last = boundary(70, 28000, 26200, 4988, 29000, 4988)
    result = managed_performance._control_segment(first, last, item)
    assert result["seconds"] == {"input": 40, "ecs": 40, "tail": 40, "kafka": 40}
    assert result["input_rate"] == 400
    assert result["tail_rate"] == 355
    assert result["complete_delta"] == 3988
    assert result["complete_rate"] == 99.7
    assert result["complete_rate"] < 100
    assert result["kafka_backlog_end"] == 24012
    with pytest.raises(RuntimeError, match="not 40 seconds"):
        managed_performance._control_segment(first, boundary(73, 28000, 26200,
                                                              4988, 29000, 4988), item)


def test_managed_archive_control_report_keeps_subthreshold_value(monkeypatch):
    monkeypatch.setattr(managed_performance, "_tail_rows", lambda _path, offset: offset)
    boundaries = []
    for index in range(4):
        at = 30 + 40 * index
        count = 1000 + 3988 * index
        high = 13000 + 16000 * index
        boundaries.append({
            "scheduled_seconds": at, "entered_seconds": at,
            "completed_seconds": at + 0.4, "input_seconds": at,
            "ecs_seconds": at + 0.1, "tail_seconds": at + 0.2,
            "kafka_seconds": at + 0.3, "ecs_query_seconds": 0.02,
            "input_submitted": {"source-0": 12000 + 16000 * index},
            "tail_cursor_bytes": {"source-0": 12000 + 14200 * index},
            "complete": {"source-0": count},
            "kafka": {"source-0": {"partitions": [
                {"low": 0, "high": high, "committed_next": count}]}}})
    item = SimpleNamespace(name="source-0", path="synthetic.log")
    parts = [managed_performance._control_segment(a, b, item)
             for a, b in pairwise(boundaries)]
    result = {
        "control_boundaries": boundaries, "control_segments": parts,
        "control_input_path": "synthetic.log",
        "input_written": {"source-0": 60000},
        "after_drain": {"database": {"sources": {"source-0": {
            "events": {"complete": 60000},
            "archive": {"released_complete": 60000}}}}},
        "api_latency": {"source-0": {"observed": 20, "sample_size": 20}},
        "integrity": {"source-0": {"physical_kafka_duplicates": 0}},
        "feed_finished_seconds": 151.1, "drain_seconds": 300.0,
    }
    images = {name: "sha256:test" for name in
              ("api", "agent-ingest", "kafka", "postgres", "archive-worker",
               "ingest-telemetry-worker", "proxy")}
    report = managed_performance._control_report([result, result], "debhash",
                                                  "sha256:agent", images, "codehash")
    assert "ingest-telemetry-worker `sha256:test`" in report
    assert report.count("3988 / 99.700000") == 6
    assert "**Итог порога:** минимум 100 ECS/с не подтверждён" in report


def test_throughput_cases_offer_sufficient_input_and_independent_sources():
    single = ingest_baseline._case_plan("single350")
    triple = ingest_baseline._case_plan("triple350")
    mixed = ingest_baseline._case_plan("mixed350")
    assert sum(rate for _, rate, file_input in single if not file_input) >= 350
    assert sum(rate for _, rate, file_input in triple if not file_input) >= 350
    assert len({name for name, _, _ in triple}) == 3
    assert mixed[0][1] >= 350 and mixed[1][2] is True
    assert profiles.INGEST_THROUGHPUT_CASES.count("single350") == 2
    assert profiles.INGEST_ARCHIVE_COMPARE_CASES.count(("single350", False)) == 2
    assert profiles.INGEST_ARCHIVE_COMPARE_CASES.count(("single350", True)) == 2


def test_archive_control_query_limits_ecs_time_without_changing_message_filter():
    from scripts.generate_iis_test_log import DEFAULT_START, line_for

    line = line_for(1, DEFAULT_START, 7200).rstrip("\n")
    sample = ingest_baseline._ApiSample("source", "current1", "00000001", line)
    narrow = ingest_baseline._sample_search_payload(sample, narrow_time=True)
    broad = ingest_baseline._sample_search_payload(sample, narrow_time=False)
    assert narrow["filters"] == broad["filters"]
    assert "timestamp_from" not in broad and "timestamp_to" not in broad
    assert narrow["timestamp_from"] == "2026-10-18T00:00:07+00:00"
    assert narrow["timestamp_to"] == "2026-10-18T00:00:08+00:00"


def test_api_observer_keeps_explicit_archive_busy_reason():
    class BusyApi:
        def request(self, *_args, **_kwargs):
            raise RuntimeError("API POST /search failed with HTTP 503, code=archive_busy")

    sample = ingest_baseline._ApiSample("source", "current1", "00000001", "line")
    errors = ingest_baseline._poll_samples(BusyApi(), [sample], [], narrow_time=False)
    assert errors == ["api_sample_error:current1:archive_busy"]


def test_api_client_reads_top_level_error_code():
    import io
    import urllib.error

    class BusyOpener:
        def open(self, request, *, timeout):
            raise urllib.error.HTTPError(request.full_url, 503, "busy", {},
                                         io.BytesIO(b'{"code":"archive_busy"}'))

    api = ingest_baseline._Api({"PROXY_BIND": "127.0.0.1:8080:8080"})
    api.opener = BusyOpener()
    with pytest.raises(RuntimeError, match="code=archive_busy"):
        api.request("POST", "/events/sources/source/search", {})


def test_api_observer_retries_busy_without_hiding_attempts(monkeypatch):
    class BusyThenReadyApi:
        attempts = 0

        def request(self, *_args, **_kwargs):
            self.attempts += 1
            if self.attempts < 3:
                raise RuntimeError("API POST /search failed with HTTP 503, code=archive_busy")
            return {"items": [{"fields": {"url": {"query": "rid=00000001"}}}]}

    monkeypatch.setattr(ingest_baseline.time, "sleep", lambda _seconds: None)
    api = BusyThenReadyApi()
    sample = ingest_baseline._ApiSample("source", "current1", "00000001", "line")
    retries = Counter()
    errors = ingest_baseline._poll_samples(api, [sample], [], busy_retries=retries)
    assert not errors and sample.first_seen_at is not None
    assert api.attempts == 3 and retries == {"archive_busy": 2}


def test_archive_pair_enables_worker_on_fresh_data(tmp_path, monkeypatch, capsys):
    import ingest_baseline as runner_baseline

    calls = []
    monkeypatch.setattr(profiles, "ingest_matrix_volume_names", lambda *_: VOLUMES)
    monkeypatch.setattr(profiles, "verify_ingest_matrix_volumes", lambda *_: None)
    monkeypatch.setattr(profiles, "reset_ingest_matrix_stand", lambda *_: calls.append("reset"))
    monkeypatch.setattr(profiles, "check_config", lambda *_: None)
    monkeypatch.setattr(profiles, "command", lambda args, **_kwargs: calls.append(args))
    for name in ("verify_kafka_metadata", "verify_api_metadata", "verify_agent_metadata", "smoke_http"):
        monkeypatch.setattr(profiles, name, lambda *_: None)
    monkeypatch.setattr(runner_baseline, "_version_metadata", lambda *_: metadata())
    modes = []

    def run_case(_compose, _project, env, _run, _command, case, _detailed):
        modes.append((case, env["INGEST_ARCHIVE_ENABLED"]))
        info = metadata()
        if env["INGEST_ARCHIVE_ENABLED"] == "1":
            info["container_limits"]["archive-worker"] = {
                "memory_bytes": 512 * 1024 * 1024, "nano_cpus": 1_000_000_000}
        return {"status": "measured", "input_profile_valid": True,
                "api_observation_errors": {}, "reconciliation": {}, "versions_and_limits": info}

    monkeypatch.setattr(runner_baseline, "run_ingest_baseline", run_case)
    profiles.run_ingest_matrix([], PROJECT, {}, tmp_path, {"volumes": []}, ["api"],
                               profiles.INGEST_ARCHIVE_COMPARE_CASES[:2])
    assert modes == [("single350", "0"), ("single350", "1")]
    assert calls.count("reset") == 1
    starts = [call for call in calls if isinstance(call, list) and "up" in call]
    assert len(starts) == 1 and starts[0][-2:] == ["api", "archive-worker"]
    matrix = next(line.split(" ", 1)[1] for line in capsys.readouterr().out.splitlines()
                  if line.startswith("INGEST_BASELINE_MATRIX "))
    assert json.loads(matrix)["cases"][1]["archive_enabled"]


def test_archive_diagnostic_starts_worker_in_first_case(tmp_path, monkeypatch):
    import ingest_baseline as runner_baseline

    calls = []
    monkeypatch.setattr(profiles, "ingest_matrix_volume_names", lambda *_: VOLUMES)
    monkeypatch.setattr(profiles, "verify_ingest_matrix_volumes", lambda *_: None)
    monkeypatch.setattr(profiles, "command", lambda args, **_kwargs: calls.append(args))
    monkeypatch.setattr(runner_baseline, "run_ingest_baseline", lambda *_args: {
        "status": "measured", "input_profile_valid": True,
        "api_observation_errors": {}, "reconciliation": {},
        "versions_and_limits": {**metadata(), "container_limits": {
            **metadata()["container_limits"], "archive-worker": {
                "memory_bytes": 512 * 1024 * 1024, "nano_cpus": 1_000_000_000}}}})
    profiles.run_ingest_matrix([], PROJECT, {}, tmp_path, {"volumes": []}, ["api"],
                               (("single350", True),))
    assert [call for call in calls if isinstance(call, list) and "up" in call] == [
        ["up", "-d", "--no-build", "--wait", "archive-worker"]]


def test_rate_report_counts_only_complete_ecs_toward_throughput():
    def snapshot(seconds, records, complete):
        return {"elapsed_seconds": seconds,
                "kafka": {"current1": {"partitions": [
                    {"low": 0, "high": records, "committed_next": records}]}},
                "database": {"sources": {"current1": {
                    "processed_records": records, "events": {"complete": complete}}}}}

    source = SimpleNamespace(name="current1")
    rates = ingest_baseline._interval_rates(snapshot(30, 100, 90),
                                             snapshot(70, 500, 450), [source])
    assert rates["sources"]["current1"]["durable_rate_per_second"] == 10
    assert rates["sources"]["current1"]["complete_ecs_rate_per_second"] == 9


def test_feed_finishes_all_scheduled_rows_at_time_boundary(tmp_path, monkeypatch):
    monkeypatch.setattr(ingest_baseline, "WARMUP_SECONDS", 0)
    monkeypatch.setattr(ingest_baseline, "MEASURE_SECONDS", 1)
    monkeypatch.setattr(ingest_baseline, "_planned_sample", lambda *_: False)
    source = SimpleNamespace(name="current1", rate=3, existing_file=False,
                             path=tmp_path / "current1.log",
                             submitted=0, schedule_lag_ms=[], appearance_mono=[])
    errors, done_at = [], []
    ingest_baseline._feed([source], time.monotonic() - 1.001, Event(), [], errors, done_at)
    assert source.submitted == 3 and not errors and len(done_at) == 1
    assert len(source.path.read_text(encoding="utf-8").splitlines()) == 3


def metadata(api_id: str = "sha256:api") -> dict:
    services = ("api", "postgres", "kafka", "kafka-acls", "migrate", "wal-decoder",
                "wal-bootstrap", "provisioner", "proxy", "frontend", "fluent_bit")
    return {"revision": "revision", "code_fingerprint_sha256": "fingerprint",
            "images": {service: {"id": api_id if service == "api" else f"sha256:{service}"}
                       for service in services},
            "container_limits": {service: {"memory_bytes": 1024, "nano_cpus": 1_000_000_000}
                                 for service in services}}


def test_buildkit_pull_retries_transient_error_with_bounded_attempts(monkeypatch, capsys):
    calls = []
    sleeps = []

    def pull(args, **kwargs):
        if args[:3] == ["docker", "image", "inspect"]:
            return SimpleNamespace(returncode=1, stderr="No such image: moby/buildkit", stdout="")
        calls.append((args, kwargs))
        if len(calls) == 1:
            return SimpleNamespace(returncode=1, stderr="short read: unexpected EOF", stdout="")
        return SimpleNamespace(returncode=0, stderr="", stdout="Status: Downloaded newer image")

    monkeypatch.setattr(profiles.subprocess, "run", pull)
    monkeypatch.setattr(profiles.time, "sleep", sleeps.append)
    profiles.pull_buildkit_for_ingest_matrix({})
    assert len(calls) == 2 and sleeps == [2]
    assert all(args == ["docker", "pull", profiles.BUILDKIT_IMAGE]
               and kwargs["timeout"] == profiles.BUILDKIT_PULL_TIMEOUT_SECONDS
               for args, kwargs in calls)
    assert "attempt 1/3" in capsys.readouterr().out


def test_buildkit_pull_does_not_retry_deterministic_failure(monkeypatch):
    calls = []

    def pull(args, **_kwargs):
        if args[:3] == ["docker", "image", "inspect"]:
            return SimpleNamespace(returncode=1, stderr="No such image: moby/buildkit", stdout="")
        calls.append(1)
        return SimpleNamespace(returncode=1, stderr="permission denied", stdout="")

    monkeypatch.setattr(profiles.subprocess, "run", pull)
    monkeypatch.setattr(profiles.time, "sleep", lambda *_args: pytest.fail("Must not retry"))
    with pytest.raises(RuntimeError, match="permission denied"):
        profiles.pull_buildkit_for_ingest_matrix({})
    assert calls == [1]


def test_buildkit_pull_timeout_has_finite_attempts(monkeypatch):
    calls = []
    sleeps = []

    def timeout(args, **_kwargs):
        if args[:3] == ["docker", "image", "inspect"]:
            return SimpleNamespace(returncode=1, stderr="No such image: moby/buildkit", stdout="")
        calls.append(1)
        raise profiles.subprocess.TimeoutExpired("docker pull", profiles.BUILDKIT_PULL_TIMEOUT_SECONDS)

    monkeypatch.setattr(profiles.subprocess, "run", timeout)
    monkeypatch.setattr(profiles.time, "sleep", sleeps.append)
    with pytest.raises(RuntimeError, match="attempt 3: timed out"):
        profiles.pull_buildkit_for_ingest_matrix({})
    assert len(calls) == 3 and sleeps == [2, 4]


def test_buildkit_pull_preserves_existing_shared_tag(monkeypatch, capsys):
    calls = []

    def inspect(args, **_kwargs):
        calls.append(args)
        return SimpleNamespace(returncode=0, stdout="sha256:cached\n", stderr="")

    monkeypatch.setattr(profiles.subprocess, "run", inspect)
    profiles.pull_buildkit_for_ingest_matrix({})
    assert calls == [["docker", "image", "inspect", "--format", "{{.Id}}",
                      profiles.BUILDKIT_IMAGE]]
    assert "pull skipped" in capsys.readouterr().out


def test_buildkit_pull_classifies_only_final_error_line(monkeypatch):
    pulls = []

    def pull(args, **_kwargs):
        if args[:3] == ["docker", "image", "inspect"]:
            return SimpleNamespace(returncode=1, stderr="No such image: moby/buildkit", stdout="")
        pulls.append(1)
        return SimpleNamespace(returncode=1,
            stderr="short read: unexpected EOF\npermission denied", stdout="")

    monkeypatch.setattr(profiles.subprocess, "run", pull)
    monkeypatch.setattr(profiles.time, "sleep", lambda *_: pytest.fail("Must not retry"))
    with pytest.raises(RuntimeError, match="permission denied"):
        profiles.pull_buildkit_for_ingest_matrix({})
    assert pulls == [1]


def test_failed_matrix_prepull_still_runs_owned_cleanup(tmp_path, monkeypatch):
    before = {kind: [] for kind in ("containers", "networks", "volumes", "images",
                                    "builders", "default_cache")}
    actions = []

    def prepare(_run, _profile, *, include_oidc):
        assert include_oidc is False
        return ({"COMPOSE_PROJECT_NAME": PROJECT, "POSTGRES_PASSWORD": "synthetic",
                 "POSTGRES_BIND": "127.0.0.1:1:5432",
                 "KAFKA_TEST_BOOTSTRAP_SERVERS": "127.0.0.1:2",
                 "PROXY_BIND": "127.0.0.1:3:8080"},
                ["docker", "compose", "-p", PROJECT], PROJECT)

    monkeypatch.setattr(profiles, "ROOT", tmp_path)
    monkeypatch.setattr(profiles, "prepare", prepare)
    monkeypatch.setattr(profiles, "inventory", lambda *_: before)
    monkeypatch.setattr(profiles, "check_config", lambda *_: None)
    monkeypatch.setattr(profiles, "ingest_matrix_volume_names", lambda *_: VOLUMES)
    monkeypatch.setattr(profiles, "assert_ingest_matrix_project_absent", lambda *_: None)
    monkeypatch.setattr(profiles, "pull_buildkit_for_ingest_matrix",
                        lambda *_: (_ for _ in ()).throw(RuntimeError("registry outage")))
    monkeypatch.setattr(profiles, "command", lambda args, **_kwargs: actions.append(args) or "")
    monkeypatch.setattr(profiles.subprocess, "run",
                        lambda *_args, **_kwargs: SimpleNamespace(stdout="", returncode=0))
    monkeypatch.setattr(profiles, "remove_owned_ingest_agents", lambda *_: actions.append("agents-cleaned"))
    monkeypatch.setattr(profiles, "record_compose_volumes", lambda *_: actions.append("volumes-recorded"))
    monkeypatch.setattr(profiles, "remove_recorded_volumes", lambda *_: actions.append("volumes-cleaned"))
    monkeypatch.setattr(profiles, "remove_new_images", lambda *_: actions.append("images-cleaned"))
    monkeypatch.setattr(profiles, "compare_inventory", lambda *_: actions.append("inventory-checked"))
    monkeypatch.setattr(sys, "argv", ["agent_test_profiles.py", "end-to-end",
                                  "--ingest-baseline", "all"])
    with pytest.raises(RuntimeError, match="registry outage"):
        profiles.main()
    assert ["docker", "compose", "-p", PROJECT, "down", "--volumes", "--remove-orphans"] in actions
    assert not any(isinstance(item, list) and item[:3] == ["docker", "buildx", "create"]
                   for item in actions)
    assert "images-cleaned" in actions and "inventory-checked" in actions
    assert list((tmp_path / ".test_runs" / "runs").iterdir()) == []


def test_matrix_runs_two_passes_in_separate_directories_with_no_rebuild(tmp_path, monkeypatch, capsys):
    import ingest_baseline

    cases = []
    calls = []
    monkeypatch.setattr(profiles, "ingest_matrix_volume_names", lambda *_: VOLUMES)
    monkeypatch.setattr(profiles, "verify_ingest_matrix_volumes", lambda *_: None)
    monkeypatch.setattr(profiles, "reset_ingest_matrix_stand", lambda *_: calls.append("reset"))
    monkeypatch.setattr(profiles, "check_config", lambda *_: calls.append("config"))
    monkeypatch.setattr(profiles, "command", lambda args, **_kwargs: calls.append(args))
    monkeypatch.setattr(profiles, "verify_kafka_metadata", lambda *_: calls.append("kafka"))
    monkeypatch.setattr(profiles, "verify_api_metadata", lambda *_: calls.append("api"))
    monkeypatch.setattr(profiles, "verify_agent_metadata", lambda *_: calls.append("agent"))
    monkeypatch.setattr(profiles, "smoke_http", lambda *_: calls.append("smoke"))
    monkeypatch.setattr(ingest_baseline, "_version_metadata", lambda *_: metadata())

    def run_case(_compose, project, env, run, _command, case, detailed):
        assert project == PROJECT and not detailed
        assert env["TEMP"] == env["TMP"] == env["TMPDIR"] == str(run)
        assert run.is_dir()
        cases.append((case, run))
        index = len(cases)
        errors = {"timeout": 1} if index == 2 else {}
        pending = 1 if index == 3 else 0
        reconciliation = {"current1": {"actual_submitted_lines": 1,
            "expected_input_lines": 1, "agent_or_delivery_pending": pending,
            "kafka_not_durable": 0, "durable_not_acknowledged": 0,
            "unexplained_residual": 0, "partition_checks": [{"consistent": True}]}}
        return {"status": "measured_with_api_observer_errors" if errors else "measured",
                "input_profile_valid": True, "api_observation_errors": errors,
                "reconciliation": reconciliation, "versions_and_limits": metadata()}

    monkeypatch.setattr(ingest_baseline, "run_ingest_baseline", run_case)
    profiles.run_ingest_matrix(["docker", "compose", "-p", PROJECT], PROJECT,
                               {"COMPOSE_PROJECT_NAME": PROJECT}, tmp_path,
                               {"volumes": []}, ["postgres", "kafka", "api"])
    assert [case for case, _ in cases] == list(profiles.INGEST_MATRIX_CASES)
    assert len({run for _, run in cases}) == 8
    assert calls.count("reset") == 7
    assert calls.count("kafka") == calls.count("api") == calls.count("agent") == calls.count("smoke") == 7
    starts = [call for call in calls if isinstance(call, list) and "up" in call]
    assert len(starts) == 7
    assert all("--no-build" in call and "--build" not in call for call in starts)
    summary = [line for line in capsys.readouterr().out.splitlines()
               if line.startswith("INGEST_BASELINE_MATRIX ")]
    assert len(summary) == 1
    matrix = json.loads(summary[0].split(" ", 1)[1])
    assert len(matrix["cases"]) == 8
    assert matrix["comparable_cases"] == 6
    assert matrix["cases"][1]["api_observation_error_count"] == 1
    assert matrix["cases"][2]["residual"]["current1"]["agent_or_delivery_pending"] == 1
    assert matrix["cases"][2]["fully_drained"] is False


def test_identity_metadata_includes_completed_setup_services(monkeypatch):
    import ingest_baseline

    calls = []

    def command(args, **_kwargs):
        calls.append(args)
        if args[:3] == ["git", "rev-parse", "HEAD"]:
            return "revision"
        if args[:3] == ["docker", "compose", "ps"]:
            return "container-id"
        if args[:3] == ["docker", "inspect", "--format"]:
            return "project-image|sha256:image|1024|1000000000"
        if args[:3] == ["docker", "image", "inspect"]:
            return "sha256:fluent"
        raise AssertionError(args)

    monkeypatch.setattr(ingest_baseline.subprocess, "run",
                        lambda *_args, **_kwargs: SimpleNamespace(stdout="", returncode=0))
    report = ingest_baseline._version_metadata(["docker", "compose"], [], {}, command)
    for service in ("kafka-acls", "migrate", "wal-bootstrap"):
        assert ["docker", "compose", "ps", "-a", "-q", service] in calls
        assert report["images"][service]["id"] == "sha256:image"
    assert report["images"]["fluent_bit"]["id"] == "sha256:fluent"


def test_matrix_stops_before_next_measurement_when_image_changes(tmp_path, monkeypatch):
    import ingest_baseline

    measured = []
    monkeypatch.setattr(profiles, "ingest_matrix_volume_names", lambda *_: VOLUMES)
    monkeypatch.setattr(profiles, "verify_ingest_matrix_volumes", lambda *_: None)
    monkeypatch.setattr(profiles, "reset_ingest_matrix_stand", lambda *_: None)
    monkeypatch.setattr(profiles, "check_config", lambda *_: None)
    monkeypatch.setattr(profiles, "command", lambda *_args, **_kwargs: "")
    monkeypatch.setattr(profiles, "verify_kafka_metadata", lambda *_: None)
    monkeypatch.setattr(profiles, "verify_api_metadata", lambda *_: None)
    monkeypatch.setattr(profiles, "verify_agent_metadata", lambda *_: None)
    monkeypatch.setattr(profiles, "smoke_http", lambda *_: None)
    monkeypatch.setattr(ingest_baseline, "_version_metadata", lambda *_: metadata("sha256:changed"))

    def run_case(_compose, _project, _env, _run, _command, case, _detailed):
        measured.append(case)
        return {"status": "measured", "versions_and_limits": metadata()}

    monkeypatch.setattr(ingest_baseline, "run_ingest_baseline", run_case)
    with pytest.raises(RuntimeError, match="changed before case 2"):
        profiles.run_ingest_matrix([], PROJECT, {}, tmp_path, {"volumes": []}, [])
    assert measured == ["single10"]
    assert len(list(tmp_path.iterdir())) == 1


@pytest.mark.parametrize("unsafe", [False, True])
def test_matrix_requires_exact_project_volume_names(monkeypatch, unsafe):
    names = {"postgres_data": {"name": f"{PROJECT}_postgres_data"},
             "kafka_data": {"name": f"{PROJECT}_kafka_data"},
             "frontend_node_modules": {"name": f"{PROJECT}_frontend_node_modules"}}
    if unsafe:
        names["kafka_data"]["name"] = "foreign_kafka_data"
    config = {"name": PROJECT, "volumes": names}
    monkeypatch.setattr(profiles, "command", lambda *_args, **_kwargs: json.dumps(config))
    if unsafe:
        with pytest.raises(RuntimeError, match="Unexpected ingest matrix volume"):
            profiles.ingest_matrix_volume_names([], PROJECT, {"COMPOSE_PROJECT_NAME": PROJECT})
    else:
        assert profiles.ingest_matrix_volume_names([], PROJECT,
                    {"COMPOSE_PROJECT_NAME": PROJECT}) == VOLUMES


@pytest.mark.parametrize("fault", [None, "preexisting", "foreign_labels", "foreign_attachment"])
def test_matrix_reset_checks_volume_ownership_before_down(tmp_path, monkeypatch, fault):
    compose = ["docker", "compose", "-p", PROJECT]
    container = "container-full-id"
    present = set(VOLUMES)
    commands = []

    def record(_project, _env, run):
        records = [{"project": PROJECT, "container": container, "service": service,
                    "volume": f"{PROJECT}_{volume}", "destination": "/data"}
                   for service, volume in (("postgres", "postgres_data"), ("kafka", "kafka_data"),
                                           ("frontend", "frontend_node_modules"))]
        (run / "compose-volume-mounts.json").write_text(json.dumps(records), encoding="utf-8")

    def command(args, **_kwargs):
        commands.append(args)
        if args == [*compose, "down", "--volumes", "--remove-orphans"]:
            present.clear()
            return ""
        if args[:3] == ["docker", "volume", "ls"]:
            return "\n".join(sorted(present))
        if args[:3] == ["docker", "volume", "inspect"]:
            labels = {"com.docker.compose.project": "foreign" if fault == "foreign_labels" else PROJECT}
            return json.dumps([{"Name": args[3], "Labels": labels}])
        if args[:3] == ["docker", "network", "ls"]:
            return ""
        if args[:3] == ["docker", "ps", "-aq"]:
            selector = args[-1]
            if selector == f"label=task46.project={PROJECT}":
                return ""
            if selector.startswith("volume="):
                return "foreign-container" if fault == "foreign_attachment" else container
            return container if present else ""
        raise AssertionError(args)

    monkeypatch.setattr(profiles, "command", command)
    monkeypatch.setattr(profiles, "record_compose_volumes", record)
    monkeypatch.setattr(profiles, "ingest_matrix_volume_names", lambda *_: VOLUMES)
    before = {"volumes": [f"{PROJECT}_postgres_data"] if fault == "preexisting" else []}
    if fault is None:
        profiles.reset_ingest_matrix_stand(compose, PROJECT, {}, tmp_path, before, VOLUMES)
        assert not present
        assert [*compose, "down", "--volumes", "--remove-orphans"] in commands
    else:
        with pytest.raises(RuntimeError):
            profiles.reset_ingest_matrix_stand(compose, PROJECT, {}, tmp_path, before, VOLUMES)
        assert present == VOLUMES
        assert [*compose, "down", "--volumes", "--remove-orphans"] not in commands


def test_detailed_all_is_rejected_before_docker_or_files(tmp_path, monkeypatch):
    monkeypatch.setattr(profiles, "ROOT", tmp_path)
    monkeypatch.setattr(profiles, "inventory", lambda *_: pytest.fail("Docker must not run"))
    monkeypatch.setattr(sys, "argv", ["agent_test_profiles.py", "end-to-end",
                                  "--ingest-baseline", "all", "--ingest-detailed"])
    with pytest.raises(SystemExit) as error:
        profiles.main()
    assert error.value.code == 2
    assert not (tmp_path / ".test_runs").exists()


@pytest.mark.parametrize("owner", [PROJECT, "foreign-project"])
def test_agent_fallback_removes_only_verified_matrix_container(monkeypatch, owner):
    container = "full-agent-container-id"
    removed = []

    def command(args, **_kwargs):
        if args[:3] == ["docker", "ps", "-aq"]:
            return container
        if args[:3] == ["docker", "inspect", "--type"]:
            return json.dumps([{"Id": container, "Config": {"Labels": {"task46.project": owner}}}])
        if args[:3] == ["docker", "rm", "-f"]:
            removed.append(args[3])
            return ""
        raise AssertionError(args)

    monkeypatch.setattr(profiles, "command", command)
    if owner == PROJECT:
        profiles.remove_owned_ingest_agents(PROJECT, {})
        assert removed == [container]
    else:
        with pytest.raises(RuntimeError, match="Unproven ingest agent ownership"):
            profiles.remove_owned_ingest_agents(PROJECT, {})
        assert not removed


def test_matrix_preflight_preserves_preexisting_project_resources(tmp_path, monkeypatch):
    before = {kind: [] for kind in ("containers", "networks", "volumes", "images",
                                    "builders", "default_cache")}
    before["volumes"] = [f"{PROJECT}_postgres_data"]
    commands = []

    def prepare(_run, _profile, *, include_oidc):
        assert include_oidc is False
        return ({"COMPOSE_PROJECT_NAME": PROJECT, "POSTGRES_PASSWORD": "synthetic",
                 "POSTGRES_BIND": "127.0.0.1:1:5432",
                 "KAFKA_TEST_BOOTSTRAP_SERVERS": "127.0.0.1:2",
                 "PROXY_BIND": "127.0.0.1:3:8080"},
                ["docker", "compose", "-p", PROJECT], PROJECT)

    monkeypatch.setattr(profiles, "ROOT", tmp_path)
    monkeypatch.setattr(profiles, "prepare", prepare)
    monkeypatch.setattr(profiles, "inventory", lambda *_: before)
    monkeypatch.setattr(profiles, "check_config", lambda *_: None)
    monkeypatch.setattr(profiles, "ingest_matrix_volume_names", lambda *_: VOLUMES)
    monkeypatch.setattr(profiles, "assert_ingest_matrix_project_absent",
                        lambda *_: (_ for _ in ()).throw(RuntimeError("pre-existing project volume")))
    monkeypatch.setattr(profiles, "command", lambda args, **_kwargs: commands.append(args))
    monkeypatch.setattr(sys, "argv", ["agent_test_profiles.py", "end-to-end",
                                  "--ingest-baseline", "all"])
    with pytest.raises(RuntimeError, match="pre-existing project volume"):
        profiles.main()
    assert commands == []
    assert before["volumes"] == [f"{PROJECT}_postgres_data"]
    assert list((tmp_path / ".test_runs" / "runs").iterdir()) == []


def test_detached_run_dir_must_be_fresh_direct_child(tmp_path, monkeypatch):
    root = tmp_path / ".test_runs" / "runs"
    root.mkdir(parents=True)
    run = root / DETACHED_NAME
    run.mkdir()
    (run / "stdout.log").touch()
    (run / "stderr.log").touch()
    (run / "launch.ps1").write_text("# launcher", encoding="utf-8")
    monkeypatch.setattr(profiles, "ROOT", tmp_path)
    assert profiles.validate_ingest_run_dir(str(run)) == run
    with pytest.raises(ValueError):
        profiles.validate_ingest_run_dir(DETACHED_NAME)
    with pytest.raises(ValueError):
        profiles.validate_ingest_run_dir(str(tmp_path / DETACHED_NAME))
    (run / "docker-before.json").write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="not fresh"):
        profiles.validate_ingest_run_dir(str(run))
    (run / "docker-before.json").unlink()
    (run / "stdout.log").write_text("old output", encoding="utf-8")
    with pytest.raises(ValueError, match="not fresh"):
        profiles.validate_ingest_run_dir(str(run))
    (run / "stdout.log").write_text("", encoding="utf-8")
    (run / "pid.txt").write_text("1", encoding="utf-8")
    with pytest.raises(ValueError, match="another launcher"):
        profiles.validate_ingest_run_dir(str(run))


def test_detached_run_dir_refuses_symlink(tmp_path, monkeypatch):
    root = tmp_path / ".test_runs" / "runs"
    root.mkdir(parents=True)
    target = root / DETACHED_NAME
    target.mkdir()
    link = root / ("task46-detached-" + "1" * 32)
    try:
        link.symlink_to(target, target_is_directory=True)
    except OSError:
        pytest.skip("Directory symlinks are unavailable on this host")
    monkeypatch.setattr(profiles, "ROOT", tmp_path)
    with pytest.raises(ValueError, match="must not be a link"):
        profiles.validate_ingest_run_dir(str(link))


@pytest.mark.parametrize("selection", [
    ["end-to-end", "--ingest-baseline", "single10", "--ingest-keep-run"],
    ["end-to-end", "--ingest-baseline", "all", "--ingest-keep-run"],
    ["end-to-end", "--ingest-baseline", "all", "--ingest-run-dir", "missing"],
])
def test_detached_flags_rejected_before_docker_or_files(tmp_path, monkeypatch, selection):
    monkeypatch.setattr(profiles, "ROOT", tmp_path)
    monkeypatch.setattr(profiles, "inventory", lambda *_: pytest.fail("Docker must not run"))
    monkeypatch.setattr(sys, "argv", ["agent_test_profiles.py", *selection])
    with pytest.raises(SystemExit) as error:
        profiles.main()
    assert error.value.code == 2
    assert not (tmp_path / ".test_runs").exists()


@pytest.mark.parametrize("fail_matrix", [False, True])
def test_detached_matrix_keeps_logs_after_docker_cleanup(tmp_path, monkeypatch, fail_matrix):
    import ingest_baseline

    root = tmp_path / ".test_runs" / "runs"
    run = root / DETACHED_NAME
    run.mkdir(parents=True)
    (run / "stdout.log").touch()
    (run / "stderr.log").touch()
    before = {kind: [] for kind in ("containers", "networks", "volumes", "images",
                                    "builders", "default_cache")}
    actions = []

    def prepare(_run, _profile, *, include_oidc):
        assert include_oidc is False
        return ({"COMPOSE_PROJECT_NAME": PROJECT, "POSTGRES_PASSWORD": "synthetic",
                 "POSTGRES_BIND": "127.0.0.1:1:5432",
                 "KAFKA_TEST_BOOTSTRAP_SERVERS": "127.0.0.1:2",
                 "PROXY_BIND": "127.0.0.1:3:8080"},
                ["docker", "compose", "-p", PROJECT], PROJECT)

    def command(args, **_kwargs):
        actions.append(args)
        return ""

    def matrix(*_args):
        actions.append("matrix")
        if fail_matrix:
            raise RuntimeError("synthetic case failure")

    monkeypatch.setattr(profiles, "ROOT", tmp_path)
    monkeypatch.setattr(profiles, "prepare", prepare)
    monkeypatch.setattr(profiles, "inventory", lambda *_: before)
    monkeypatch.setattr(profiles, "check_config", lambda *_: None)
    monkeypatch.setattr(profiles, "ingest_matrix_volume_names", lambda *_: VOLUMES)
    monkeypatch.setattr(profiles, "assert_ingest_matrix_project_absent", lambda *_: None)
    monkeypatch.setattr(profiles, "command", command)
    monkeypatch.setattr(profiles, "verify_kafka_metadata", lambda *_: None)
    monkeypatch.setattr(profiles, "verify_api_metadata", lambda *_: None)
    monkeypatch.setattr(profiles, "verify_agent_metadata", lambda *_: None)
    monkeypatch.setattr(profiles, "smoke_http", lambda *_: None)
    monkeypatch.setattr(profiles, "run_ingest_matrix", matrix)
    monkeypatch.setattr(profiles, "pull_buildkit_for_ingest_matrix", lambda *_: None)
    monkeypatch.setattr(profiles.subprocess, "run",
                        lambda *_args, **_kwargs: SimpleNamespace(stdout="", returncode=0))
    monkeypatch.setattr(profiles, "remove_owned_ingest_agents", lambda *_: actions.append("agents-cleaned"))
    monkeypatch.setattr(profiles, "record_compose_volumes", lambda *_: actions.append("volumes-recorded"))
    monkeypatch.setattr(profiles, "remove_recorded_volumes", lambda *_: actions.append("volumes-cleaned"))
    monkeypatch.setattr(profiles, "builder_image_ids", lambda *_: set())
    monkeypatch.setattr(profiles, "remove_new_images", lambda *_: actions.append("images-cleaned"))
    monkeypatch.setattr(profiles, "compare_inventory", lambda *_: actions.append("inventory-checked"))
    monkeypatch.setattr(ingest_baseline, "run_ingest_baseline", lambda *_: pytest.fail("Matrix stub must run"))
    monkeypatch.setattr(sys, "argv", ["agent_test_profiles.py", "end-to-end",
                                  "--ingest-baseline", "all", "--ingest-run-dir", str(run),
                                  "--ingest-keep-run"])
    if fail_matrix:
        with pytest.raises(RuntimeError, match="synthetic case failure"):
            profiles.main()
    else:
        profiles.main()
    assert ["docker", "compose", "-p", PROJECT, "down", "--volumes", "--remove-orphans"] in actions
    assert "agents-cleaned" in actions and "volumes-cleaned" in actions
    assert "images-cleaned" in actions and "inventory-checked" in actions
    assert run.is_dir() and (run / "stdout.log").exists() and (run / "stderr.log").exists()
