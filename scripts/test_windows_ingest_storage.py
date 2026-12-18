"""Audit only snapshots with proven temporal coverage in the Windows fixture."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import windows_ingest_storage as storage
import windows_ingest_telemetry as telemetry
from windows_ingest_storage import check_storage

_END = datetime(2026, 12, 17, 12, tzinfo=UTC)
_FINAL = {"available": 3, "hot_copies": 0, "archived_copies": 3,
          "released_hot_copies": 3, "unarchived_events": 0}


def _row(stamp, **changes):
    return {"storage": "known", "storage_observed_at": stamp.isoformat(),
            "measured_at": stamp.isoformat(), "input_state": "active", "pending": "known",
            "observed_at": stamp.isoformat(), "pending_count": 0, "processing": "known",
            "complete": 3, "expected_complete": 3, "partial": 0, "failed": 0, **_FINAL, **changes}


def _snapshot(stamp, **changes):
    return [(kind, stamp, _row(stamp, **changes)) for kind in ("current", "minute", "hour")]


def test_saved_mapping_decodes_sparse_totals_and_preserves_a_known_hour(monkeypatch):
    value = {**_FINAL, "unique_available_events": 3}
    evidence = {"state": "known", "observed_at": _END.isoformat(), "value": value}
    rows = [{"kind": kind, "stamp": _END.isoformat(), "storage": evidence,
             "totals": None if kind == "hour" else {"complete": 3}}
            for kind in ("current", "minute", "hour")]
    monkeypatch.setattr(storage, "_read", lambda *_: rows)
    assert _audit([storage.materialized(None)])["passed"]
    rows[1]["totals"]["partial"] = 1
    assert _audit([storage.materialized(None)])["mismatches"] > 0


def _audit(saved, *, agent=None, earlier=None, before=None):
    final = _row(_END)
    cards = {"agent": agent or final, "source": final}
    samples = [*([earlier] if earlier else []), *cards.values()]
    return check_storage(saved, samples, cards,
                         {"checked_at": _END - timedelta(seconds=2), **(before or _FINAL)},
                         {"checked_at": _END + timedelta(seconds=2), **_FINAL}, 3)


def test_same_instant_only_even_if_archive_changed_by_the_next_poll():
    prior = _END - timedelta(seconds=10)
    early = _row(prior, hot_copies=1, released_hot_copies=2)
    recent = _snapshot(_END - timedelta(seconds=5))
    result = _audit([recent, _snapshot(_END)], earlier=early)
    assert result["passed"] and result["mismatches"] == 0
    assert result["aligned_api"] == {"current": 2, "minute": 2, "hour": 2}
    assert result["known"] == {"current": 2, "minute": 2, "hour": 2}


@pytest.mark.parametrize("kind", ["current", "minute", "hour"])
def test_disagreement_in_a_saved_bucket_invalidates_both_correct_cards(kind):
    snapshot = _snapshot(_END - timedelta(seconds=5))
    for name, _, row in snapshot:
        if name == kind:
            row.update(hot_copies=1, released_hot_copies=2)
    result = _audit([snapshot, _snapshot(_END)])
    assert result["mismatches"] and not result["passed"]


def test_independent_physical_counts_catch_a_plausible_but_false_final_release():
    prior = _END - timedelta(seconds=10)
    result = _audit([_snapshot(prior)], earlier=_row(prior),
                    agent=_row(_END, hot_copies=1, released_hot_copies=2))
    assert result["confirmed"] == {"agent": False, "source": True}
    assert result["mismatches"] == 1 and not result["passed"]


def test_changing_physical_counts_are_not_a_reference_for_an_earlier_card():
    result = _audit([_snapshot(_END)], before={**_FINAL, "hot_copies": 1, "released_hot_copies": 2})
    assert not result["stable"] and result["mismatches"] == 0 and not result["passed"]


_ONE_HOT = {"hot_copies": 1, "released_hot_copies": 2}


@pytest.mark.parametrize("origin", ["api", "saved", "both", "minute", "hour"])
@pytest.mark.parametrize("seconds", [1, 4])
def test_physical_interval_checks_each_report_and_bucket_by_storage_time(origin, seconds):
    stamp = _END - timedelta(seconds=seconds)
    earlier = _row(stamp, **_ONE_HOT) if origin in {"api", "both"} else None
    snapshot = _snapshot(stamp, **_ONE_HOT) if origin in {"saved", "both"} else []
    if origin in {"minute", "hour"}:
        snapshot = [(origin, stamp, _row(stamp, **_ONE_HOT))]
    result = _audit([snapshot, _snapshot(_END)], earlier=earlier)
    assert bool(result["mismatches"]) == (seconds == 1)
    assert result["passed"] == (seconds == 4)


@pytest.mark.parametrize("outer,storage_time", [(10, 1), (1, 10)])
def test_physical_interval_uses_storage_instant_not_bucket_or_receive_time(outer, storage_time):
    stamp = _END - timedelta(seconds=outer)
    fields = {**_ONE_HOT, "storage_observed_at": (_END - timedelta(seconds=storage_time)).isoformat()}
    result = _audit([_snapshot(stamp, **fields), _snapshot(_END)],
                    earlier=_row(stamp, api_after=0.1, **fields))
    assert bool(result["mismatches"]) == (storage_time == 1)
    assert result["passed"] == (storage_time == 10)


def test_query_duration_is_not_part_of_the_proven_interval():
    stamp = _END + timedelta(seconds=1)
    sample = _row(stamp, **_ONE_HOT)
    cards = {"agent": _row(_END), "source": _row(_END)}
    before = {**_FINAL, "checked_at": _END - timedelta(seconds=2)}
    after = {**_FINAL, "started_at": _END, "checked_at": stamp + timedelta(seconds=1)}
    result = check_storage([_snapshot(_END), _snapshot(stamp, **_ONE_HOT)],
                           [sample, *cards.values()], cards, before, after, 3)
    assert result["passed"] and not result["mismatches"]
    assert result["physical_checks"] == {"api": 2, "current": 1, "minute": 1, "hour": 1}


def test_late_arrival_is_still_checked_inside_the_first_stable_interval():
    stamp = _END - timedelta(seconds=3)
    earlier = _row(stamp, hot_copies=2, released_hot_copies=1)
    cards = {"agent": _row(_END), "source": _row(_END)}
    start = {**_FINAL, **_ONE_HOT, "checked_at": _END - timedelta(seconds=4)}
    same = {**start, "checked_at": _END - timedelta(seconds=2)}
    moved = {**_FINAL, "checked_at": _END - timedelta(seconds=1)}
    final = {**_FINAL, "checked_at": _END + timedelta(seconds=1)}
    result = check_storage([_snapshot(_END)], [earlier, *cards.values()], cards, moved, final, 3,
                           intervals=[(start, same), (same, moved)])
    assert result["mismatches"] == 1 and not result["passed"]


@pytest.mark.parametrize("hot,archived,released,bad", [
    (2, 3, 1, False), (1, 3, 2, False), (3, 3, 0, True), (2, 1, 1, True),
])
def test_moving_interval_checks_only_proven_archive_and_release_bounds(hot, archived, released, bad):
    before = {**_FINAL, "hot_copies": 2, "archived_copies": 2,
              "released_hot_copies": 1, "unarchived_events": 1}
    stamp = _END - timedelta(seconds=1)
    fields = {"hot_copies": hot, "archived_copies": archived,
              "released_hot_copies": released, "unarchived_events": 3 - archived}
    result = _audit([_snapshot(stamp, **fields), _snapshot(_END)],
                    earlier=_row(stamp, **fields), before=before)
    assert bool(result["mismatches"]) == bad
    assert not result["stable"] and not result["passed"]


@pytest.mark.parametrize("damage", [False, True])
def test_release_during_confirmation_uses_new_pair_unless_already_contradicted(monkeypatch, damage):
    readings = iter([_END - timedelta(seconds=1), _END + timedelta(seconds=3)])
    monkeypatch.setattr(storage, "physical", lambda _, **kw: {"checked_at": next(readings), **_FINAL})
    monkeypatch.setattr(storage, "materialized", lambda _, **kw: _snapshot(_END))
    monkeypatch.setattr(storage.time, "sleep", lambda _: None)
    audit = {"expected": 3, "passed": True, "deadline_s": 20, "wait_s": 1}
    before = {**_FINAL, "checked_at": _END - timedelta(seconds=4),
              "hot_copies": 1, "released_hot_copies": 2}
    samples = []

    def cards(*, deadline_at=None):
        stamp = _END if samples else _END - timedelta(seconds=2)
        samples.extend([_row(stamp), _row(stamp)])
        if damage:
            samples[-1].update(hot_copies=2, released_hot_copies=1)

    result = storage.finish_storage(None, [], samples, audit, before, cards)
    assert result["attempts"] == (1 if damage else 2)
    assert result["passed"] == audit["passed"] == (not damage)
    assert result["mismatches"] == int(damage)


@pytest.fixture
def observation(monkeypatch):
    """Drive all three synchronous reads and backoff with one monotonic clock."""
    clock = SimpleNamespace(now=100.0)
    calls = []

    def sleep(seconds):
        assert 0 < seconds <= 2
        clock.now += seconds

    monkeypatch.setattr(storage, "time", SimpleNamespace(perf_counter=lambda: clock.now, sleep=sleep))
    monkeypatch.setattr(telemetry, "time", storage.time)

    def run(stamps, right, *, audit=None, changes=None, slow=None, moving=False,
            require_history=None, earlier=None, saved=None, snapshots=None):
        samples = [] if earlier is None else [earlier]
        if audit is None:
            audit = {"expected": 3, "passed": True, "deadline_s": 20, "wait_s": 1}
        before = {**_FINAL, "checked_at": _END - timedelta(seconds=4)}
        if moving:
            before.update(_ONE_HOT)
        current = -1

        def step(name, deadline_at):
            calls.append((name, deadline_at))
            if name == slow:
                clock.now += 3

        def cards(*, deadline_at=None):
            nonlocal current
            current += 1
            step("cards", deadline_at)
            for name in ("agent", "source"):
                row = _row(_END + timedelta(seconds=stamps[current]), history="complete",
                           history_reason=None, history_verified=True)
                row.update((changes or {}).get((current, name), {}))
                samples.append(row)

        def materialized(_, *, deadline_at=None):
            step("saved", deadline_at)
            if snapshots is not None:
                return snapshots[current]
            return _snapshot(_END + timedelta(seconds=stamps[current]))

        def physical(_, *, deadline_at=None):
            step("physical", deadline_at)
            return {"checked_at": _END + timedelta(seconds=right[current]), **_FINAL}

        monkeypatch.setattr(storage, "materialized", materialized)
        monkeypatch.setattr(storage, "physical", physical)
        options = {} if require_history is None else {"require_history": require_history}
        result = storage.finish_storage(None, saved or [], samples, audit, before, cards, **options)
        assert result["passed"] == audit["passed"]
        return result

    return SimpleNamespace(run=run, calls=calls, clock=clock)


@pytest.mark.parametrize("agent,source,valid", [
    ((-3, 2), (-2, 3), True),
    ((-2, 3), (-3, 2), True),  # An older measurement arrived second.
    ((-3, 3), (-2, 2), False),
    ((-2, 2), (-3, 3), False),
])
def test_release_order_by_storage_time_cannot_be_repaired_by_retry(observation, agent, source, valid):
    # Each first response is within the physical bounds [2, 3]. The saved
    # snapshot agrees with the source card on every attempt.
    changes = {}
    for name, (second, released) in (("agent", agent), ("source", source)):
        changes[0, name] = _row(_END + timedelta(seconds=second),
                                hot_copies=3 - released, released_hot_copies=released)
    stamp = _END + timedelta(seconds=source[0])
    snapshots = [_snapshot(stamp, hot_copies=3 - source[1], released_hot_copies=source[1]),
                 _snapshot(_END)]
    result = observation.run([source[0], 0], [-1, 1], moving=True, changes=changes, snapshots=snapshots)
    assert result["passed"] == valid
    assert result["attempts"] == (2 if valid else 1)
    assert bool(result["mismatches"]) != valid
    assert result["reason"] == (None if valid else "mismatch")


def _after_archive_move(api, saved):
    """The first interval moved, the second is stable. SQL ran between -1 and +1."""
    first = {**_FINAL, **_ONE_HOT, "archived_copies": 2, "unarchived_events": 1,
             "checked_at": _END - timedelta(seconds=4)}
    moved = {**_FINAL, "started_at": _END - timedelta(seconds=1),
             "checked_at": _END + timedelta(seconds=1)}
    last = {**_FINAL, "checked_at": _END + timedelta(seconds=4)}
    stamp = _END + timedelta(seconds=2)
    cards = {"agent": _row(stamp), "source": _row(stamp)}
    return check_storage([*saved, _snapshot(stamp)], [*api, *cards.values()], cards,
                         moved, last, 3, intervals=[(first, moved)])


@pytest.mark.parametrize("kind", ["current", "minute", "hour"])
@pytest.mark.parametrize("api_first", [False, True])
def test_confirmation_and_saved_measurement_must_progress_together(kind, api_first):
    earlier = _END - timedelta(seconds=3)
    later = _END - timedelta(seconds=2)
    api_stamp, saved_stamp = (earlier, later) if api_first else (later, earlier)
    api = _row(api_stamp, **({} if api_first else _ONE_HOT))
    snapshot = _snapshot(saved_stamp, **(_ONE_HOT if api_first else {}))
    if kind != "current":
        snapshot = [entry for entry in snapshot if entry[0] == kind]
    result = _after_archive_move([api], [snapshot])
    assert result["mismatches"] > 0 and not result["passed"]


@pytest.mark.parametrize("origin", ["api", "saved"])
@pytest.mark.parametrize("different", [False, True])
def test_same_storage_time_requires_identical_counts_even_when_order_would_be_legal(origin, different):
    stamp = _END - timedelta(seconds=2)
    first = _row(stamp, **_ONE_HOT)
    second = _row(stamp, **({} if different else _ONE_HOT))
    if origin == "api":
        result = _after_archive_move([first, second], [])
    else:
        result = _after_archive_move([], [[("minute", stamp, first), ("hour", stamp, second)]])
    assert bool(result["mismatches"]) == different
    assert result["passed"] != different


@pytest.mark.parametrize("regression", [False, True])
def test_archive_copy_order_uses_own_clock_and_skips_gaps_and_unknowns(regression):
    earlier = _END - timedelta(seconds=3)
    later = _END - timedelta(seconds=2)
    # Release stays at two. Only the archived and unarchived counts change.
    copied = _row(earlier, **_ONE_HOT, storage_observed_at=(earlier if regression else later).isoformat())
    waiting = _row(later, **_ONE_HOT, archived_copies=2, unarchived_events=1,
                   storage_observed_at=(later if regression else earlier).isoformat())
    unknown = _row(earlier + timedelta(milliseconds=500), storage="unknown", available=None)
    outside = _row(_END - timedelta(seconds=5))
    during_sql = _row(_END, **_ONE_HOT, archived_copies=2, unarchived_events=1)
    result = _after_archive_move([outside, copied, unknown, waiting, during_sql], [])
    assert result["physical_checks"]["api"] == 4  # two moving and two final
    assert bool(result["mismatches"]) == regression
    assert result["passed"] != regression


@pytest.mark.parametrize("fresh", [3, 0])
def test_stable_but_stale_pair_retries_without_sliding_its_left_boundary(observation, fresh):
    result = observation.run([-2, -2, fresh], [-1, 1, 5], moving=True)
    assert result["passed"] and result["attempts"] == 3 and result["mismatches"] == 0
    assert result["confirmed"] == {"agent": True, "source": True}
    assert result["first_confirmation_s"] == 1
    assert result["total_wait_s"] == 1 + observation.clock.now - 100
    assert {deadline for _, deadline in observation.calls} == {119}


@pytest.mark.parametrize("slow", ["cards", "saved", "physical"])
def test_no_late_success_or_further_reads_after_deadline(observation, slow):
    audit = {"expected": 3, "passed": True, "deadline_s": 25, "wait_s": 23}
    result = observation.run([0], [1], audit=audit, slow=slow)
    assert not result["passed"] and result["mismatches"] == 0
    assert not any(result["confirmed"].values())
    assert result["reason"] == "insufficient_coverage" and result["total_wait_s"] == 26
    assert observation.calls[-1] == (slow, 102)


def test_exhausted_shared_deadline_permits_no_card_or_sql_read(observation):
    audit = {"expected": 3, "passed": True, "deadline_s": 25, "wait_s": 1, "deadline_at": 100}
    result = observation.run([0], [1], audit=audit)
    assert observation.calls == []
    assert result["attempts"] == 0 and not result["passed"]
    assert result["reason"] == "insufficient_coverage" and not result["mismatches"]


def test_expired_physical_read_does_not_open_a_connection(observation):
    metrics = Mock()
    with pytest.raises(TimeoutError):
        storage.physical(metrics, deadline_at=observation.clock.now)
    metrics.database.engine.connect.assert_not_called()


@pytest.mark.parametrize("card", ["agent", "source"])
def test_single_stale_card_is_not_a_contradiction_but_cannot_win_at_timeout(observation, card):
    audit = {"expected": 3, "passed": True, "deadline_s": 25, "wait_s": 1, "deadline_at": 101}
    changes = {(0, card): {"storage_observed_at": (_END - timedelta(seconds=5)).isoformat()}}
    result = observation.run([0], [1], changes=changes, audit=audit)
    assert not result["passed"] and result["mismatches"] == 0
    assert result["reason"] == "insufficient_coverage" and result["attempts"] == 1
    assert result["stable"] and result["confirmed"] == {name: name != card for name in ("agent", "source")}
    assert observation.clock.now <= 101


def test_physical_counts_cannot_reverse_a_release_and_then_pass_on_retry():
    # A fully released left boundary cannot be followed by an earlier release count.
    before = {**_FINAL, "checked_at": _END - timedelta(seconds=1)}
    after = {**_FINAL, **_ONE_HOT, "checked_at": _END + timedelta(seconds=1)}
    old = _END - timedelta(seconds=10)
    result = check_storage([_snapshot(old)], [_row(old)], {}, before, after, 3)
    assert result["mismatches"] and not result["passed"]


def test_confirm_contradiction_cannot_be_overwritten_by_valid_later_cards(observation):
    stamp = _END - timedelta(seconds=1)
    result = observation.run([0, 3], [1, 4], earlier=_row(stamp, **_ONE_HOT),
                             saved=[_snapshot(stamp, **_ONE_HOT)])
    assert result["mismatches"] and not result["passed"]
    assert result["attempts"] == 1 and result["reason"] == "mismatch"


@pytest.mark.parametrize("card", ["agent", "source"])
@pytest.mark.parametrize("problem", [
    {"history": "unconfirmed", "history_reason": "initial_read_incomplete"},
    {"history_reason": "initial_read_incomplete"}, {"history_verified": False},
])
def test_resumed_file_requires_both_complete_histories_without_a_reason(observation, card, problem):
    changes = {(0, card): problem}
    result = observation.run([0, 2], [1, 3], require_history=True, changes=changes)
    assert result["passed"] and result["attempts"] == 2
    assert result["history"] == {"agent": "complete", "source": "complete"}
    assert result["history_reason"] == {"agent": None, "source": None}


def test_history_gate_is_optional_and_reports_reason_if_unconfirmed(observation):
    changes = {(0, "source"): {"history": "unconfirmed", "history_reason": "initial_read_incomplete"}}
    assert observation.run([0], [1], changes=changes)["passed"]
    audit = {"expected": 3, "passed": True, "deadline_s": 25, "wait_s": 1, "deadline_at": 101}
    result = observation.run([0], [1], require_history=True, changes=changes, audit=audit)
    assert not result["passed"] and result["reason"] == "insufficient_coverage"
    assert result["history_reason"]["source"] == "initial_read_incomplete"
