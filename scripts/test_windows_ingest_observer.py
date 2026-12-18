"""Host-side guards for the passive Windows measurement and its elapsed times."""

import os
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from sqlalchemy.engine import make_url

from scripts import windows_ingest_observer as observer
from scripts.windows_tail_watch import _candidate


def _point(target, total):
    return {"target": target, "before": 1000 + target, "after": 1000 + target + 0.1,
            "history": 2, "complete": total, "identities": total, "deliveries": total,
            "offsets": total, "outcomes": total}


def _series(gain=8100):
    return [_point(t, 3002 + n * gain) for n, t in enumerate(observer.BOUNDARIES)]


def test_timing_uncertainty_can_withhold_a_nominal_pass():
    nominal = observer._intervals(_series(8000), 1000, 1000.02, 2)
    assert nominal["rates"] == [200, 200, 200]
    assert nominal["lower_rates"] == pytest.approx([8000 / 40.1] * 3)
    assert not nominal["passed"]
    actual = observer._intervals(_series(8021), 1000, 1000.02, 2)
    assert actual["passed"]
    assert actual["lower_rates"] == pytest.approx([8021 / 40.1] * 3)


@pytest.mark.parametrize("damage", ["missing", "reordered", "late", "early", "stale",
                                    "start", "history", "identities", "deliveries", "offsets", "outcomes"])
def test_invalid_boundary_or_coverage_is_never_an_estimate(damage):
    series = _series()
    bound = 1000.02
    if damage == "missing":
        series.pop(2)
    elif damage == "reordered":
        series.reverse()
    elif damage == "late":
        series[2]["after"] += 0.41
    elif damage == "early":
        series[1]["before"] -= 0.01
    elif damage == "stale":
        series[2] = _point(110, 3002)
    elif damage == "start":
        bound = 1001
    else:
        series[1][damage] -= 1
    result = observer._intervals(series, 1000, bound, 2)
    assert not result["passed"] and "rates" not in result


def test_snapshots_use_independent_read_only_transactions_and_one_select_each():
    metrics = MagicMock()
    db = metrics.database.engine
    contexts = [MagicMock() for _ in range(4)]
    db.connect.side_effect = contexts
    for ctx, target in zip(contexts, observer.BOUNDARIES, strict=True):
        connection = ctx.__enter__.return_value
        connection.execute.return_value.mappings.return_value.one.return_value = {"complete": target}
        point = observer._snapshot(metrics, 8)
        assert point["complete"] == target
        assert point["after"] >= point["before"]
        connection.exec_driver_sql.assert_called_once_with("SET TRANSACTION READ ONLY")
        connection.execute.assert_called_once_with(
            observer._COUNT, {"source_id": metrics.source_id, "cursor": 8})
        ctx.__exit__.assert_called_once()


@pytest.mark.parametrize("cursor,ids", [(0, {}), (2, {}), (1, {0: "known"}), (4, {0: "known"})])
def test_pause_requires_complete_nonempty_history(tmp_path, cursor, ids):
    path = tmp_path / "input.jsonl"
    path.write_bytes(b"a\n")
    metrics = MagicMock()
    metrics.database.engine.url = make_url("postgresql://127.0.0.1/diploma_test")
    metrics.env = {"COMPOSE_PROJECT_NAME": "diploma_t21_observer"}
    metrics.compose = ["docker", "compose", "-p", metrics.env["COMPOSE_PROJECT_NAME"]]
    with pytest.raises(RuntimeError, match="nonempty"):
        observer.PassiveObserver(metrics, path, ids, cursor)
    metrics.verify.assert_not_called()


@pytest.fixture
def resumed(tmp_path, monkeypatch):
    path = tmp_path / "input.jsonl"
    path.write_bytes(b"a\na\nb\n")
    history = {0: "one", 2: "two"}
    input_id = uuid4()
    metrics = MagicMock()
    metrics.database.engine.url = make_url("postgresql://127.0.0.1/diploma_test")
    metrics.env = {"COMPOSE_PROJECT_NAME": "diploma_t21_observer"}
    metrics.compose = ["docker", "compose", "-p", metrics.env["COMPOSE_PROJECT_NAME"]]
    connection = metrics.database.engine.connect.return_value.__enter__.return_value
    connection.execute.return_value.scalar_one.return_value = input_id
    monkeypatch.setattr(observer, "_snapshot", MagicMock(side_effect=[_point(-1, 2), *_series()]))
    probe = observer.PassiveObserver(metrics, path, history, 4)
    metrics.verify.assert_called_once_with(path, history, prefix_bytes=4)
    child = MagicMock(pid=77)
    child.create_time.return_value = 2000.01
    child.ppid.return_value = os.getpid()
    witness = {"observer_pid": os.getpid() + 100, "parent_pid": os.getpid(),
               "input": input_id, "pid": 77, "start_before": 1000., "start_after": 1000.02,
               "created_utc_seconds": 2000.01, "created_monotonic": 1000.01}
    return probe, child, witness


@pytest.mark.parametrize("damage", ["parent_pid", "old_creation", "pid", "input",
                                    "observer_pid", "truncated", "old_clock"])
def test_only_the_new_tail_of_the_expected_input_can_start_the_clock(resumed, damage):
    probe, child, witness = resumed
    if damage == "old_creation":
        child.create_time.return_value = 1999.0
    elif damage == "truncated":
        probe.path.write_bytes(b"a\\n")
    elif damage == "old_clock":
        witness["created_monotonic"] = 999.0
    else:
        witness[damage] = os.getpid() if damage == "observer_pid" else -1
    with pytest.raises(RuntimeError, match="creation"):
        probe.bind(child, witness)


def test_external_process_uses_arguments_only_and_rejects_ambiguous_children(tmp_path):
    parent = MagicMock(pid=23)
    binary = tmp_path / "fluent-bit.exe"
    conf = tmp_path / uuid4().hex / "fluent-bit.conf"

    def child(config):
        proc = MagicMock()
        proc.exe.return_value = str(binary)
        proc.ppid.return_value = parent.pid
        proc.cmdline.return_value = [str(binary), "-c", str(config)]
        return proc

    others = [child(conf.with_name("drain.conf")), child(tmp_path / uuid4().hex / conf.name)]
    parent.children.return_value = others
    assert _candidate(parent, binary, conf) is None
    proc = child(conf)
    parent.children.return_value = [*others, proc]
    assert _candidate(parent, binary, conf) is proc
    parent.children.return_value.append(child(conf))
    with pytest.raises(RuntimeError, match="Ambiguous"):
        _candidate(parent, binary, conf)


def test_restart_or_mutation_invalidates_even_a_valid_start(resumed):
    probe, child, witness = resumed
    probe.bind(child, witness)
    child.is_running.return_value = False
    with pytest.raises(RuntimeError):
        probe.snapshot(30)
    child.is_running.return_value = True
    probe.path.write_bytes(b"a\\na\\n")
    with pytest.raises(RuntimeError):
        probe.snapshot(30)


def test_continuation_verdict_excludes_history_and_can_use_proved_fallback(resumed):
    probe, child, witness = resumed
    log = probe.bind(child, witness)
    assert log["created_monotonic"] == pytest.approx(1000.01)
    assert log["baseline"]["complete"] == 2
    for i, t in enumerate(observer.BOUNDARIES):
        point = probe.snapshot(t)
        assert point["added"] == 3000 + 8100 * i
        assert point["earliest"] <= t <= point["latest"]
    deliveries = {**probe.history, **{i: str(i) for i in range(4, 20000, 2)}}
    missing = {"missing_or_inconsistent": 70}
    controls = {"passed": True}
    assert not probe.result(controls, missing, deliveries, 0)["passed"]  # exhausted
    deliveries.update({i: str(i) for i in range(20000, 60000, 2)})
    result = probe.result(controls, missing, deliveries, 0)
    assert result["passed"] and not result["api_confirmed"]
    confirmed = {"points": [1, 2, 3, 4], "rates": [220] * 3, "audit_passed": True}
    assert probe.result(controls, confirmed, deliveries, 0)["api_confirmed"]
    confirmed["audit_passed"] = False
    result = probe.result(controls, confirmed, deliveries, 0)
    assert result["passed"] and not result["api_confirmed"]
    assert result["method_confirmed"] and not result["telemetry_consistent"]
    probe.points[-1]["complete"] -= 500
    for key in ("identities", "deliveries", "offsets", "outcomes"):
        probe.points[-1][key] -= 500
    slow = probe.result(controls, confirmed, deliveries, 0)
    assert slow["method_confirmed"] and not slow["passed"]
    for key in ("complete", "identities", "deliveries", "offsets", "outcomes"):
        probe.points[-1][key] += 500
    assert not probe.result({}, missing, deliveries, 0)["passed"]
    assert not probe.result(controls, missing, deliveries, 1)["passed"]
    deliveries[2] = "changed"
    assert not probe.result(controls, missing, deliveries, 0)["passed"]


def test_observation_and_controls_cannot_access_an_unrelated_database(tmp_path):
    metrics = MagicMock()
    metrics.database.engine.url = make_url("postgresql://127.0.0.1/unrelated")
    with pytest.raises(RuntimeError, match="isolated"):
        observer.check_controls(metrics, tmp_path)
    with pytest.raises(RuntimeError, match="isolated"):
        observer.PassiveObserver(metrics, tmp_path, {}, 0)
    metrics.database.engine.connect.assert_not_called()
