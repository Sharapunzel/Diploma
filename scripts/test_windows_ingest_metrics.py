"""Host checks for the Windows profile, without a live broker or database."""

import hashlib
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock
from uuid import uuid4

import pytest

from scripts import windows_ingest_metrics as metrics


@pytest.fixture
def cohort(tmp_path):
    path = tmp_path / "input.jsonl"
    path.write_bytes("я\r\nя\r\nz\n".encode())
    ids = {offset: str(uuid4()) for offset in (0, 4, 8)}
    rows = [SimpleNamespace(
        origin_path=path.as_posix(), origin_offset=offset, delivery_id=ids[offset],
        processed_record_id=uuid4(), hot_id=uuid4(), archive_id=None,
        raw="z" if offset == 8 else "я",
    ) for offset in ids]
    return path, ids, rows


def test_byte_positions_survive_reordering_and_overlap_with_archive(cohort):
    path, ids, rows = cohort
    for row in rows[:2]:
        row.archive_id = row.hot_id
    rows[0].hot_id = rows[0].raw = None
    result, digest = metrics._check_rows(path, ids, reversed(rows))
    assert result == {"unique_events": 3, "unique_deliveries": 3, "distinct_texts": 2,
                      "hot": 2, "archived": 2, "released": 1}
    expected = sorted(row.archive_id.bytes + row.processed_record_id.bytes
                      + hashlib.sha256("я".encode()).digest() for row in rows[:2])
    assert digest == hashlib.sha256(b"".join(expected)).hexdigest()


def test_pause_verifies_only_the_prefix_of_the_existing_file(cohort):
    path, ids, rows = cohort
    before = path.read_bytes()
    prefix = {0: ids[0], 4: ids[4]}
    result, _ = metrics._check_rows(path, prefix, rows[:2], prefix_bytes=8)
    assert result["unique_deliveries"] == 2 and result["distinct_texts"] == 1
    assert path.read_bytes() == before and list(path.parent.iterdir()) == [path]
    with pytest.raises(RuntimeError, match="boundaries"):
        metrics._check_rows(path, ids, rows, prefix_bytes=8)
    with pytest.raises(RuntimeError, match="boundaries"):
        metrics._check_rows(path, {0: ids[0]}, rows[:1], prefix_bytes=8)


@pytest.mark.parametrize("cursor", [-1, 0, 1, 3, 5, 7, 9, 11])
def test_prefix_rejects_nonboundaries_and_truncation(cohort, cursor):
    path, ids, rows = cohort
    with pytest.raises(RuntimeError, match="cursor"):
        metrics._check_rows(path, ids, rows, prefix_bytes=cursor)


@pytest.mark.parametrize("damage", ["wrong_text", "new_id", "wrong_boundary",
                                    "repeated_event", "missing", "extra", "copy_mismatch"])
def test_integrity_rejects_lost_or_changed_events(cohort, damage):
    path, ids, rows = cohort
    if damage == "wrong_text":
        rows[0].raw = "z"
    elif damage == "new_id":
        rows[0].delivery_id = str(uuid4())
    elif damage == "wrong_boundary":
        ids[3] = ids.pop(4)
    elif damage == "repeated_event":
        rows[0].hot_id = rows[1].hot_id
    elif damage == "missing":
        rows.pop()
    elif damage == "extra":
        rows.append(rows[1])
    else:
        rows[0].archive_id = uuid4()
    with pytest.raises(RuntimeError):
        metrics._check_rows(path, ids, rows)


def test_telemetry_refresh_does_not_count_as_consumer_progress():
    def sample(index, position, state="known", expected=7):
        return {"api_at": index, "measured_at": f"2026-01-01T10:00:0{index}+00:00",
                "observed_at": f"2026-01-01T10:00:0{position}+00:00",
                "processing": state, "pending": "known", "input_state": "active",
                "complete": 7, "expected_complete": expected}

    samples = [sample(1, 0), sample(2, 0), sample(3, 0, "stale"), sample(4, 3, expected=9),
               sample(5, 3, expected=None)]
    assert metrics.telemetry_summary(samples) == {
        "polls": 5, "measurements": 5, "known_positions": 2, "compared": 3,
        "mismatches": 1, "regressions": 0, "max_position_gap_s": 3,
        "max_position_age_s": 2, "storage_known": 0, "storage_unconfirmed": 5,
        "storage_mismatches": 0, "storage_reasons": {"missing": 5},
    }


def test_lag_covers_uncommitted_partitions_and_rejects_gaps(monkeypatch):
    database = Mock()
    database.engine.url.database = "diploma_test"
    database.engine.url.host = "127.0.0.1"
    project = "diploma_t21_metrics"
    probe = metrics.WindowsIngestMetrics(database, uuid4(), "test",
                                         {"COMPOSE_PROJECT_NAME": project}, Mock(),
                                         ["docker", "compose", "-p", project])
    parts = [{"low": 0, "high": 12, "committed_next": 7},
             {"low": 0, "high": 6, "committed_next": None}]
    monkeypatch.setattr(metrics, "_kafka_positions", lambda *_: {"windows": {"partitions": parts}})
    assert probe.kafka()["lag"] == 11
    parts[0]["low"] = 1
    with pytest.raises(RuntimeError):
        probe.kafka()


def test_rates_use_actual_interval_without_rounding_or_averaging():
    points = [{"ecs_at": t, "complete": c}
              for t, c in [(30, 500), (70.001, 4500), (110, 10000), (150, 14000)]]
    a, b, c = metrics.rates(points)
    assert a < 100 and round(a, 2) == 100
    assert b > 100 and c == 100
    with pytest.raises(ValueError):
        metrics.rates(points[1:])
    with pytest.raises(ValueError):
        metrics.rates([points[0], points[0], *points[2:]])


def _boundaries():
    return [{"ecs_at": t, "ecs_before": t, "ecs_after": t, "complete": t * 200}
            for t in (30, 70, 110, 150)]


def test_windows_speed_requires_200_in_every_conservative_interval():
    assert metrics.MIN_RATE == 200
    points = _boundaries()
    result = metrics.speed_result(points, 0)
    assert result["passed"] and result["rates"] == result["lower_rates"] == [200] * 3
    for row in points:
        row["ecs_after"] += 0.1
        row["ecs_at"] += 0.05
    result = metrics.speed_result(points, 0)
    assert result["rates"] == pytest.approx([200] * 3)
    assert result["lower_rates"] == pytest.approx([8000 / 40.1] * 3)
    assert not result["passed"]


def test_one_199_999_interval_fails_even_between_two_fast_intervals():
    points = _boundaries()
    points[0]["complete"] = 0
    points[-1]["complete"] = 40000
    for key in ("ecs_at", "ecs_before", "ecs_after"):
        points[2][key] = points[1][key] + 8000 / 199.999
    result = metrics.speed_result(points, 0)
    a, b, c = result["lower_rates"]
    assert min(a, c) > 300 and b == pytest.approx(199.999) and round(b, 2) == 200
    assert not result["passed"]


def test_uncertain_or_missing_sql_boundary_cannot_pass():
    points = _boundaries()
    assert not metrics.speed_result(points[:-1], 0)["passed"]
    points[1]["ecs_after"] += 0.51
    assert metrics.speed_result(points, 0)["reason"] == "uncertain_time"
    points = _boundaries()
    points[1].update(records=14003, duplicates=2)
    assert metrics.speed_result(points, 0)["reason"] == "uncertain_coverage"


def test_confirmed_telemetry_never_interpolates_missing_boundary():
    start = datetime(2026, 12, 17, tzinfo=UTC)
    samples = [{"input_state": "active", "processing": "known", "pending": "known",
                "observed_at": (start + timedelta(seconds=t)).isoformat(),
                "measured_at": (start + timedelta(seconds=t + 1)).isoformat(),
                "complete": t * 100, "expected_complete": t * 100}
               for t in (31, 32, 75, 110, 152)]
    result = metrics.telemetry_windows(samples, start)
    assert result["rates"] == [100, 100, 100]
    assert [point["ecs_at"] for point in result["points"]] == [31, 75, 110, 152]
    samples[2]["observed_at"] = samples[1]["observed_at"]
    assert metrics.telemetry_windows(samples, start) == {"missing_coverage": 70}
    samples[0]["expected_complete"] = None
    assert metrics.telemetry_windows(samples, start) == {"missing_coverage": 30}


@pytest.mark.parametrize("damage", ["inactive", "pending", "processing", "late",
                                    "frozen", "wrong_prefix", "regression"])
def test_stale_or_inconsistent_api_cannot_certify_continuous_processing(damage):
    start = datetime(2026, 12, 17, tzinfo=UTC)
    samples = [{"input_state": "active", "processing": "known", "pending": "known",
                "observed_at": (start + timedelta(seconds=t)).isoformat(),
                "measured_at": (start + timedelta(seconds=t + 1)).isoformat(),
                "complete": t * 100, "expected_complete": t * 100}
               for t in metrics.BOUNDARIES]
    sample = samples[1]
    if damage == "inactive":
        sample["input_state"] = "paused"
    elif damage in {"pending", "processing"}:
        sample[damage] = "stale"
    elif damage == "late":
        sample["measured_at"] = (start + timedelta(seconds=80.01)).isoformat()
    elif damage == "frozen":
        sample["observed_at"] = samples[0]["observed_at"]
    elif damage == "wrong_prefix":
        sample["expected_complete"] += 1
    elif damage == "regression":
        sample["complete"] = sample["expected_complete"] = 1
    reason = "inconsistent_boundary" if damage in {"wrong_prefix", "regression"} else "missing_coverage"
    assert metrics.telemetry_windows(samples, start) == {reason: 70}


_START = datetime(2026, 12, 17, tzinfo=UTC)


def _report(t, count, **changes):
    return {"input_state": "active", "processing": "known", "pending": "known",
            "api_at": t + 1, "observed_at": (_START + timedelta(seconds=t)).isoformat(),
            "measured_at": (_START + timedelta(seconds=t + 1)).isoformat(),
            "complete": count, "expected_complete": count,
            "partial": 0, "expected_partial": 0, "failed": 0, "expected_failed": 0,
            "storage": "known", "available": count, "hot_copies": count, "archived_copies": 0,
            "released_hot_copies": 0, "unarchived_events": count, "pending_count": 0,
            "expected_pending": 0, "storage_observed_at": (_START + timedelta(seconds=t + 1)).isoformat(),
            "positions": {"0": count}, "topic_identity": "generation", **changes}


def test_one_bad_event_between_four_valid_boundaries_invalidates_the_api():
    samples = [_report(t, t * 100) for t in (31, 32, 75, 110, 152)]
    assert metrics.telemetry_windows(samples, _START)["rates"] == [100] * 3
    samples[1]["complete"] = 3199
    assert metrics.telemetry_summary(samples)["mismatches"] == 1
    assert metrics.telemetry_windows(samples, _START)["invalid_telemetry"]


def test_offset_regression_in_one_partition_cannot_hide_behind_total_growth():
    samples = [_report(t, t * 100) for t in (31, 32, 75, 110, 152)]
    samples[0]["positions"] = {"0": 1000, "1": 2100}
    samples[1]["positions"] = {"0": 999, "1": 2201}
    assert metrics.telemetry_windows(samples, _START)["regressions"] == 1
    samples[1]["topic_identity"] = "different"
    assert metrics.telemetry_summary(samples)["regressions"] == 0
    samples[1].update(topic_identity="generation", pending="stale")
    assert metrics.telemetry_summary(samples)["regressions"] == 0


def test_incomplete_coverage_is_distinct_from_a_proven_counter_error():
    from windows_ingest_telemetry import progress

    samples = [_report(5, 42), _report(10, 4, pending="stale"),
               _report(20, 42, expected_complete=None, positions=None),
               _report(25, 42), _report(80, 57)]
    totals = metrics.telemetry_summary(samples)
    assert totals["compared"] == 3 and not totals["mismatches"] and not totals["regressions"]
    seen = progress(samples, start=0, read_end=120, initial=40)
    assert seen["advances"] == 2 and seen["max_progress_gap_s"] == 75
    assert seen["first_gap_s"] == 6 and seen["last_gap_s"] == 39
    assert progress(samples, 0, 80, 42)["max_progress_gap_s"] == 80
    assert progress(samples, 0, 150, 42)["max_progress_gap_s"] == 81
    assert progress(samples, 0, 200, 42)["max_progress_gap_s"] == 119


@pytest.fixture
def pipeline(monkeypatch):
    import windows_ingest_telemetry as telemetry

    database = MagicMock()
    database.engine.url.database = "diploma_test"
    database.engine.url.host = "127.0.0.1"
    project = "diploma_t21_metrics"
    probe = metrics.WindowsIngestMetrics(database, uuid4(), "test",
                                         {"COMPOSE_PROJECT_NAME": project}, Mock(),
                                         ["docker", "compose", "-p", project])
    probe.kafka = Mock(return_value={"lag": 0, "high": 60001,
                                      "partitions": [{"partition": 0, "high": 60001}]})
    db = database.engine.connect.return_value.__enter__.return_value
    db.scalar.return_value = _START + timedelta(seconds=200)
    clock = [200.0]
    monkeypatch.setattr(telemetry, "time", SimpleNamespace(
        perf_counter=lambda: clock[-1], sleep=lambda delay: clock.append(clock[-1] + delay)))
    return probe


@pytest.mark.parametrize("stamp,pending,complete,available,hot,archived,released,unarchived,bad", [
    ("11:54:59.432239", 226, 9958, 9958, 0, 10829, 10637, 0, True),
    ("11:56:58.222703", 260, 38281, 38281, 0, 38537, 38281, 0, True),
    ("11:57:00.519643", 334, 39605, 39605, 300, 39561, 39305, 44, False),
    ("11:57:01", 0, 3, 3, 3, 4, 0, 0, True),
    ("11:57:02", 2, 1, 3, 3, 3, 0, 0, False),
])
def test_storage_snapshots_during_archiving(pipeline, stamp, pending, complete, available,
                                            hot, archived, released, unarchived, bad):
    measured = f"2026-12-17T{stamp}+00:00"
    storage = {"unique_available_events": available, "hot_copies": hot, "archived_copies": archived,
               "released_hot_copies": released, "unarchived_events": unarchived}
    body = {"source_id": str(pipeline.source_id), "input_state": "active", "measured_at": measured,
            "pending": {"state": "known", "value": pending, "observed_at": measured},
            "processing": {"state": "known", "value": {"totals": {"complete": complete}}},
            "storage": {"state": "known", "value": storage, "observed_at": measured}}
    db = pipeline.database.engine.connect.return_value.__enter__.return_value
    db.execute.return_value.mappings.return_value.one_or_none.return_value = {
        "topic_identity": "generation", "expected_complete": complete,
        "expected_partial": 0, "expected_failed": 0, "records": complete,
        "partitions": {"0": {"committed": complete, "low": 0, "high": complete + pending}}}
    row = pipeline.audit_source(body, 1, 2)
    stats = metrics.telemetry_summary([row])
    assert stats["mismatches"] == int(bad)
    assert stats["storage_mismatches"] == int(bad)
    assert stats["storage_known"] == 1 and stats["compared"] == 1
    assert row["storage_observed_at"] == measured
    assert row["available"] == available and row["unarchived_events"] == unarchived


@pytest.mark.parametrize("changes", [
    {"processing": "unknown", "expected_complete": None},
    {"input_state": "paused", "observed_at": None},
    {"pending": "stale", "measured_at": None},
])
def test_known_storage_is_checked_even_without_comparable_processing(changes):
    damaged = _report(10, 3, archived_copies=4, unarchived_events=0, **changes)
    stats = metrics.telemetry_summary([damaged])
    assert stats["compared"] == 0 and stats["mismatches"] == 1
    assert stats["storage_mismatches"] == 1


@pytest.mark.parametrize("changes", [
    {"released_hot_copies": 1, "hot_copies": 2},  # released without any archive
    {"released_hot_copies": -1, "hot_copies": 4},
    {"hot_copies": 2},
    {"hot_copies": 3.0},
    {"unarchived_events": 1},
    {"archived_copies": False},
    {"released_hot_copies": None},
])
def test_storage_requires_all_five_nonnegative_integer_counts(changes):
    stats = metrics.telemetry_summary([_report(10, 3, **changes)])
    assert stats["mismatches"] == 1


def test_storage_can_lead_but_cannot_omit_a_confirmed_partial_event():
    # Five physical positions include a duplicate and an error. Neither has a copy.
    row = _report(10, 2, positions={"0": 5}, partial=1, expected_partial=1,
                  failed=1, expected_failed=1)
    assert metrics.telemetry_summary([row])["mismatches"] == 1
    row.update(available=3, hot_copies=0, archived_copies=3, released_hot_copies=3,
               unarchived_events=0)
    assert metrics.telemetry_summary([row])["mismatches"] == 0
    row.update(available=4, hot_copies=1, unarchived_events=1)
    assert metrics.telemetry_summary([row])["mismatches"] == 0


@pytest.mark.parametrize("damage", ["between", "final"])
def test_one_bad_copy_fails_even_with_enough_speed_and_correct_ecs_total(pipeline, damage):
    samples = [_report(t, 200 * t) for t in (31, 32, 75, 110, 152)]
    final = _report(201, 60000, positions={"0": 60001})
    damaged = samples[1] if damage == "between" else final
    damaged.update(archived_copies=damaged["available"] + 1, unarchived_events=0)
    pipeline.telemetry = Mock(return_value=final)
    assert metrics.speed_result(_boundaries(), 0)["passed"]
    report = pipeline.confirm_telemetry(samples, expected=60000, start=0, read_end=180)
    assert not report["passed"] and not report["consistent"]
    assert report["storage_mismatches"] == 1
    assert report["final_confirmed"] == (damage == "between")
    assert metrics.telemetry_windows(samples, _START)["invalid_telemetry"]


def test_unconfirmed_storage_can_recover_without_claiming_old_or_missing_values(pipeline):
    samples = [_report(5, 50, storage="unknown", available=None, storage_reason="measurement_pending"),
               _report(15, 100), _report(25, 200, storage="stale", archived_copies=400,
                                         storage_reason="measurement_stale"),
               _report(80, 600)]
    pipeline.telemetry = Mock(return_value=_report(201, 60000, positions={"0": 60001}))
    report = pipeline.confirm_telemetry(samples, expected=60000, start=0, read_end=120)
    assert report["passed"] and report["storage_mismatches"] == 0
    assert report["storage_known"] == 3 and report["storage_unconfirmed"] == 2
    assert report["storage_reasons"] == {"measurement_pending": 1, "measurement_stale": 1}
    reading = report["progress"]
    assert reading["storage_known"] == reading["storage_unconfirmed"] == 2
    assert reading["max_storage_gap_s"] == 65


def test_final_alone_cannot_cover_missing_storage_throughout_reading(pipeline):
    samples = [_report(31, 200, storage="unknown", storage_reason="result_baseline_incomplete")]
    pipeline.telemetry = Mock(return_value=_report(201, 60000, positions={"0": 60001}))
    report = pipeline.confirm_telemetry(samples, expected=60000, start=0, read_end=180)
    assert report["consistent"] and report["final_confirmed"] and not report["passed"]
    assert report["progress"]["max_storage_gap_s"] == 180


def test_storage_reference_uses_its_own_time_even_while_processing_catches_up(pipeline):
    observed = _START + timedelta(seconds=42)
    body = {"source_id": str(pipeline.source_id), "input_state": "active",
            "measured_at": (observed + timedelta(seconds=1)).isoformat(),
            "pending": {"state": "known", "value": 0, "observed_at": observed.isoformat()},
            "processing": {"state": "unknown", "value": None, "reason": "counter_catching_up"},
            "storage": {"state": "known", "observed_at": observed.isoformat(), "value": {
                "unique_available_events": 2, "hot_copies": 2, "archived_copies": 0,
                "released_hot_copies": 0, "unarchived_events": 2}}}
    db = pipeline.database.engine.connect.return_value.__enter__.return_value
    db.execute.return_value.mappings.return_value.one_or_none.return_value = {
        "topic_identity": "generation", "expected_complete": 2, "expected_partial": 1,
        "expected_failed": 1, "records": 5,
        "partitions": {"0": {"committed": 5, "low": 0, "high": 5}}}
    row = pipeline.audit_source(body, 3, 4)
    assert row["storage_floor"] == 3 and row["expected_complete"] is None
    assert metrics.telemetry_summary([row])["storage_mismatches"] == 1
    body["storage"]["observed_at"] = (observed - timedelta(seconds=1)).isoformat()
    older = pipeline.audit_source(body, 5, 6)
    assert metrics.telemetry_summary([older])["storage_mismatches"] == 0
    body["storage"].update(state="stale", reason="measurement_stale")
    stale = pipeline.audit_source(body, 7, 8)
    assert stale["available"] is None and stale["storage_reason"] == "measurement_stale"
    assert metrics.telemetry_summary([stale])["storage_reasons"] == {"measurement_stale": 1}


def test_first_confirmation_shares_the_physical_read_budget(pipeline):
    pipeline.telemetry = Mock(return_value=_report(201, 60000, positions={"0": 60001}))
    report = pipeline.confirm_telemetry([_report(31, 3100)], expected=60000, start=0, read_end=180,
                                        began=171)
    assert report["deadline_at"] == 201 and report["deadline_s"] == 30
    assert report["passed"] and report["wait_s"] == 29
    pipeline.telemetry.assert_called_once_with(timeout=1, deadline_at=201)
    pipeline.telemetry.reset_mock()
    late = pipeline.confirm_telemetry([], expected=60000, start=0, read_end=180, began=169)
    assert late["reason"] == "insufficient_coverage" and not late["passed"]
    pipeline.telemetry.assert_not_called()


def test_expired_response_does_not_start_a_later_coverage_query(pipeline):
    now = (_START + timedelta(seconds=201)).isoformat()
    current = {"source_id": str(pipeline.source_id), "input_state": "active", "measured_at": now,
               "pending": {"state": "known", "value": 0, "observed_at": now},
               "processing": {"state": "known", "value": {"totals": {"complete": 60000}}},
               "storage": {"state": "unknown"}}
    with pytest.raises(TimeoutError):
        pipeline.audit_source(current, 199, 200, deadline_at=200)
    pipeline.database.engine.connect.assert_not_called()


def test_final_requires_storage_observed_after_drain(pipeline):
    old = _report(201, 60000, positions={"0": 60001},
                  storage_observed_at=(_START + timedelta(seconds=199)).isoformat())
    final = _report(202, 60000, positions={"0": 60001})
    pipeline.telemetry = Mock(side_effect=[old, final])
    report = pipeline.confirm_telemetry([_report(31, 3100)], expected=60000, start=0, read_end=180)
    assert report["passed"] and report["last"] == final and report["wait_s"] == 1


def test_storage_cannot_count_a_retry_even_if_all_five_counters_agree(pipeline):
    samples = [_report(31, 3100), _report(95, 25000, available=60001, hot_copies=60001,
                                          unarchived_events=60001)]
    pipeline.telemetry = Mock(return_value=_report(201, 60000, positions={"0": 60001}))
    report = pipeline.confirm_telemetry(samples, expected=60000, start=0, read_end=180)
    assert not report["passed"] and report["final_confirmed"]
    assert report["storage_mismatches"] == report["progress"]["storage_mismatches"] == 1
    assert report["progress"]["max_storage_gap_s"] == 148


def test_materialized_api_uses_the_reported_checkpoint_and_excludes_retry(pipeline):
    probe = pipeline
    observed = _START + timedelta(seconds=201)
    body = {"source_id": str(probe.source_id), "input_state": "active",
            "measured_at": (observed + timedelta(seconds=1)).isoformat(),
            "pending": {"state": "known", "value": 0, "observed_at": observed.isoformat()},
            "processing": {"state": "known", "value": {"totals": {"complete": 60000}}},
            "storage": {"state": "known", "observed_at": observed.isoformat(), "value": {
                "unique_available_events": 60000, "hot_copies": 50000, "archived_copies": 59000,
                "released_hot_copies": 10000, "unarchived_events": 1000}}}
    probe.api.request.return_value = body
    db = probe.database.engine.connect.return_value.__enter__.return_value
    proof = db.execute.return_value.mappings.return_value.one_or_none
    proof.return_value = {"topic_identity": "generation", "expected_complete": 60000,
                          "expected_partial": 0, "expected_failed": 0, "records": 60001,
                          "partitions": {"0": {"committed": 60001, "low": 0, "high": 60001}}}
    report = probe.confirm_telemetry([_report(32, 7000)], expected=60000, start=0, read_end=180)
    assert report["passed"] and report["physical"] == 60001
    assert report["last"]["available"] == report["last"]["complete"] == 60000
    assert db.execute.call_args.args[1] == {"source_id": probe.source_id, "observed_at": observed}
    proof.return_value["records"] -= 1
    assert probe.telemetry()["expected_complete"] is None


def test_final_wait_is_separate_and_requires_progress_while_reading(pipeline):
    old = _report(199, 60000, positions={"0": 60001})
    final = _report(201, 60000, positions={"0": 60001})
    pipeline.telemetry = Mock(side_effect=[old, final, final])
    report = pipeline.confirm_telemetry([_report(32, 500)], expected=60000,
                                        start=0, read_end=180)
    assert report["passed"] and report["wait_s"] == 1
    assert report["deadline_s"] == 30  # 60001 physical offsets require three passes
    report = pipeline.confirm_telemetry([], expected=60000, start=0, read_end=180)
    assert report["final_confirmed"] and report["consistent"] and not report["passed"]
    assert report["progress"]["max_progress_gap_s"] == 180


def test_last_get_straddling_actual_eof_does_not_prove_progress(pipeline):
    pipeline.telemetry = Mock(return_value=_report(201, 60000, positions={"0": 60001}))
    last = _report(177, 60000, positions={"0": 60001}, api_after=179.5)
    report = pipeline.confirm_telemetry([last], expected=60000, start=0,
                                        read_before=179, read_end=180)
    assert report["final_confirmed"] and report["consistent"] and not report["passed"]
    assert report["progress"]["advances"] == 0
    assert report["progress"]["max_progress_gap_s"] == 180
    earlier = _report(30, 2000, api_after=31)
    report = pipeline.confirm_telemetry([earlier, last], expected=60000, start=0,
                                        read_before=179, read_end=180)
    assert report["passed"] and report["progress"]["advances"] == 1
    assert report["progress"]["last_gap_s"] == 149
    assert report["progress"]["last_before_eof"] == earlier


@pytest.mark.parametrize("damage", ["complete", "partial", "failed", "available", "pending_count",
                                    "positions", "inactive", "stale", "too_old", "prior_error",
                                    "regression"])
def test_final_success_requires_consistent_progress_and_matching_storage(pipeline, damage):
    samples = [_report(31, 3100), _report(32, 3200)]
    final = _report(201, 60000, positions={"0": 60001})
    if damage == "prior_error":
        samples[1]["complete"] -= 1
    elif damage == "regression":
        samples[1]["positions"] = {"0": 3099}
    elif damage == "inactive":
        final["input_state"] = "paused"
    elif damage == "stale":
        final["pending"] = "stale"
    elif damage == "too_old":
        final["measured_at"] = (_START + timedelta(seconds=217)).isoformat()
    elif damage == "positions":
        final["positions"] = {"0": 60000}
    else:
        final[damage] += 1
    pipeline.telemetry = Mock(return_value=final)
    report = pipeline.confirm_telemetry(samples, expected=60000, start=0, read_end=180)
    assert not report["passed"]
    if damage in {"inactive", "stale", "positions", "too_old"}:
        assert report["wait_s"] == report["deadline_s"]
    if damage in {"prior_error", "regression"}:
        assert report["final_confirmed"] and not report["consistent"]


def test_slots_measure_simultaneity_only_during_primary_processing():
    from windows_ingest_trace import occupancy

    # A release at the same instant as a new acquisition is not an overlap.
    busy = occupancy([(2, 6), (4, 7), (6, 8), (9, 15)], 3, 10)
    assert busy == {"peak": 2, "mean": 9 / 7, "share_of_six": 9 / 42}
    assert occupancy([], 3, 10)["peak"] == 0


def test_diagnostic_medians_exclude_probe_and_pair_each_kafka_confirmation():
    from windows_ingest_performance import publication_times

    def summary(pairs):
        lines = "".join(f"PUBLISH_NS kafka {k * 1_000_000}\nPUBLISH_NS service {s * 1_000_000}\n"
                        for k, s in pairs)
        return publication_times([], {}, Mock(return_value=lines), 3)

    pairs = [(300, 400), (1, 21), (10, 11), (11, 25)]
    assert summary(pairs) == {"requests": 3, "service_ms": 21, "kafka_ms": 10, "other_ms": 14}
    with pytest.raises(RuntimeError, match="Missing"):
        summary(pairs[1:])
    with pytest.raises(RuntimeError, match="Inconsistent"):
        summary([*pairs, (22, 20)])
