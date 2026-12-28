"""Opt-in installed-agent measurement inside the managed-development profile."""

import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Event

from app.models import ManagedInput, ManagedTopic
from ingest_baseline import _Api, _create_admin
from managed_installed_https_scenarios import _wait
from pipeline_feed import WINDOW, Live, check, emit, stats
from pipeline_monitor import Monitor
from sqlalchemy import select


def aggregate(api, source, anchor, seconds, rule, name, budget):
    schedule = {
        "boundary": anchor.isoformat(),
        "timezone": "UTC",
        "duration_seconds": seconds,
    }
    body = {"source_id": str(source), "aggregate_rule": rule, "schedule": schedule}
    checked = api.request("POST", "/aggregates/validate", body)
    body.update(window_start_utc=anchor.isoformat(), time_basis="event_time")
    start = time.monotonic()
    identity = api.request("POST", "/aggregates/previews", body)["id"]
    while True:
        job = api.request("GET", f"/aggregates/previews/{identity}")
        check(
            job["state"] in ("queued", "running", "complete"),
            ("preview", job["state"], job["error"]),
        )
        if job["state"] == "complete":
            break
        check(time.monotonic() - start < 90, "preview stalled")
        time.sleep(0.1)
    elapsed = time.monotonic() - start
    emit("preview", [name, elapsed, budget, job["processed_events"]])
    card = api.request(
        "POST",
        "/aggregates",
        {
            **body,
            "name": name,
            "rule_hash": checked["rule_hash"],
            "preview_id": identity,
            "auto_cleanup_enabled": False,
        },
        idempotent=True,
    )
    api.request("POST", f"/aggregates/{card['id']}/start", {}, idempotent=True)
    return card["id"]


def warm(live, api, identity, *, diagnostic=False):
    history = []
    for i in range(300):
        live.observe()
        if diagnostic:
            waits = live.rows("""SELECT extract(epoch FROM clock_timestamp()-l.waitstart)::float AS age,
                substring(w.query from 'logs[.]([a-z_]+)') AS waiter,
                substring(b.query from '^[[:space:]]*([A-Za-z]+)') AS operation,
                substring(b.query from 'logs[.]([a-z_]+)') AS blocker,
                b.wait_event AS blocker_wait
                FROM pg_locks l JOIN pg_stat_activity w ON w.pid=l.pid
                JOIN pg_stat_activity b ON b.pid=ANY(pg_blocking_pids(w.pid))
                WHERE NOT l.granted AND l.locktype='transactionid' AND w.datname=current_database()
                AND w.query LIKE 'INSERT INTO logs.processed_kafka_records%'""")
            if waits:
                emit("write_wait", [i, [dict(w) for w in waits]])
        row = live.rows("""SELECT count(*) n, count(*) FILTER (WHERE event_count>0
                AND calculation_status='computed') usable, max(window_index) last_index,
                max(end_utc) newest FROM logs.working_window_points WHERE schedule_id=:a""")[
            0
        ]
        if i % 20 == 0:
            emit("warming", [dict(row), live.samples[-1]])
            if diagnostic:
                sample = live.samples[-1]
                history.append((sample["sent"] - sample["complete"], row["usable"]))
                if (
                    len(history) >= 3
                    and sample["seconds"] >= 150
                    and history[-1][0] > 4000
                    and history[-1][1] == history[-3][1] < 16
                    and history[-1][0] > history[-2][0] > history[-3][0]
                ):
                    raise RuntimeError(
                        "Live probe failed: growing backlog and stalled usable windows"
                    )
        if row["usable"] >= 16:
            break
        time.sleep(1)
    else:
        raise RuntimeError("Live aggregate did not publish 16 inputs")
    created = api.request(
        "POST",
        "/detectors",
        {
            "aggregate_id": identity,
            "name": "Continuous input",
            "accelerated": False,
            "allow_warmup_gaps": True,
            "config": {"trees": 20, "sample_size": 8, "output_after": 8, "seed": 42},
        },
        idempotent=True,
    )
    live.detector = created["detector_id"]
    path = "/detectors/" + live.detector
    api.request("POST", path + "/start", idempotent=True)
    for i in range(90):
        card = api.request("GET", path)
        live.observe()
        if i % 10 == 0:
            emit(
                "model",
                [card["execution_state"], card.get("model_state"), len(live.windows)],
            )
        check(card["execution_state"] != "failed", "live detector")
        if card["execution_state"] == "running" and any(
            r["kind"] == "evaluated" for r in live.windows.values()
        ):
            return
        time.sleep(1)
    raise RuntimeError("Live detector did not evaluate a point")


def measure(live, run_pair=None):
    live.since = datetime.now(UTC)
    start, count = live.observe()
    for seconds in (30, 40, 40, 40):
        prev = live.samples[-1]
        deadline = start + seconds
        while True:
            time.sleep(max(0, min(1, deadline - time.monotonic())))
            now, current = live.observe()
            if run_pair and run_pair.done():
                run_pair.result()
            if now >= deadline:
                break
        emit(
            "interval",
            [
                seconds,
                now - start,
                (current - count) / (now - start),
                (live.tail.sent - prev["sent"]) / (now - start),
                live.samples[-1],
            ],
        )
        start, count = now, current
    while run_pair is not None and not run_pair.done():
        time.sleep(1)
        live.observe()
    if run_pair:
        run_pair.result()
    live.until = datetime.now(UTC)


def joint(live, pair):
    stop = Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(pair.execute, stop)
        try:
            measure(live, None if pair.mode == "joint-probe" else future)
        finally:
            stop.set()
        future.result()


def verify(live):
    windows = sorted(
        (
            w
            for w in live.windows.values()
            if live.since <= w["due"]
            and w["due"] + timedelta(seconds=WINDOW) <= live.until
        ),
        key=lambda w: w["i"],
    )
    for i in range(0, len(windows), 20):
        emit("windows", windows[i : i + 20])
    samples = [
        s
        for s in live.samples
        if s["telemetry"] and live.since <= s["telemetry"]["at"] <= live.until
    ]
    duration = live.until - live.since
    for sample in samples:
        telemetry = sample["telemetry"]
        check(sum(telemetry["positions"].values()) == telemetry["totals"].get("complete", 0),
              "telemetry prefix differs from complete count")
    for i in range(3):
        lower = live.since + duration * i / 3
        upper = live.since + duration * (i + 1) / 3
        part = [s for s in samples if lower <= s["telemetry"]["at"] < upper]
        check(len(part) >= 2, "telemetry sample")
        elapsed = part[-1]["seconds"] - part[0]["seconds"]
        # A fresh telemetry timestamp alone does not establish that the saved
        # broker prefix has advanced while new events keep arriving.
        ages = [s["telemetry"]["checkpoint_age"] for s in part]
        emit("pace", [i, live.tail.rate, elapsed, part[0]["sent"], part[-1]["sent"],
                      (part[-1]["sent"] - part[0]["sent"]) / elapsed,
                      part[0]["complete"], part[-1]["complete"], part[-1]["producer_lag"]])
        due = [w for w in windows if lower <= w["due"] < upper]
        emit("current_delays", [i, stats([(w["first_seen"] - w["due"]).total_seconds() for w in due]),
                                stats([(w["seen"] - w["due"]).total_seconds() for w in due])])
        emit(
            "broker_age",
            [
                i,
                ages.count(None),
                stats([value for value in ages if value is not None]),
            ],
        )
        emit(
            "live",
            [
                lower,
                upper,
                (part[-1]["complete"] - part[0]["complete"]) / elapsed,
                stats([s["sent"] - s["complete"] for s in part]),
                stats([s["telemetry"]["age"] for s in part]),
                stats([s["overdue"][1] for s in part]),
                stats([s["waiting"][1] for s in part]),
                part[-1],
            ],
        )
    emit(
        "freshness",
        stats(
            [
                s["telemetry"]["age"]
                for s in live.samples
                if s["telemetry"] and s["telemetry"]["age"] is not None
            ]
        ),
    )
    check(
        windows
        and windows[0]["due"] < live.since + timedelta(seconds=WINDOW)
        and windows[-1]["due"] + timedelta(seconds=2 * WINDOW) > live.until
        and [w["i"] for w in windows]
        == list(range(windows[0]["i"], windows[-1]["i"] + 1)),
        "missing live outcomes",
    )
    for w in windows:
        check(w["kind"] == "evaluated" and w["n"] > 0, "unevaluated input")
        check(
            w["end"] + timedelta(seconds=WINDOW)
            == w["due"]
            <= w["closed_at"]
            <= w["scored"],
            "live closure chronology",
        )
        check(w["seen"] < w["due"] + timedelta(seconds=WINDOW), "deadline missed")


def run_history(env, run, compose, command, mode):
    """Historical diagnostic only. There is no live agent or concurrent traffic."""
    from uuid import uuid4

    from app.db import Database
    from pipeline_pair import Pair
    from pipeline_reconcile import reconcile, reference, verify_points
    from pipeline_restore import check_barrier

    database = Database(env["TEST_DATABASE_URL"])
    try:
        check_barrier(database)
        live = Live(database, uuid4(), None, env, run, None)
        api = _Api(env)
        credentials = _create_admin(command, env)
        check(mode in ("prefix-probe", "analysis"), "historical measurement")
        pair = Pair(live, api, credentials, mode)
        pair.reference = reference(database, probe=mode == "prefix-probe")
        api.login(*credentials)
        with Monitor(live, compose, command):
            pair.execute(Event())
        if mode == "analysis":
            reconcile(pair)
            check(not pair.checks, pair.checks)
            return
        for identity in pair.aggregates.values():
            api.request("POST", f"/aggregates/{identity}/pause", idempotent=True)
        for variant, identity in pair.aggregates.items():
            verify_points(pair, variant, pair.reference, probe=True)
        check(not pair.checks, pair.checks)
    finally:
        database.dispose()


def calibrate(live, pair, compose, command):
    # Keep one continuous stream on a full history. Only the last period
    # schedules historical work. Reconcile all three periods after drain.
    for label in ("control-1", "control-2", "joint"):
        emit("period", [label, datetime.now(UTC), live.tail.rate])
        with Monitor(live, compose, command):
            if label == "joint":
                joint(live, pair)
            else:
                measure(live)
        live.periods.append((label, live.since, live.until))
        verify(live)
    rows, _ = pair.histories()
    emit("calibration_history", rows)
    check(all(row["n"] for row in rows), "both historical aggregates must advance")


def run_pipeline(
    database, env, run, compose, command, name, agent_id, input_id, source_id, pipeline, rate
):
    if pipeline != "control":
        from pipeline_restore import check_barrier

        check_barrier(database)

    def ready():
        with database.session_factory() as session:
            item = session.get(ManagedInput, input_id)
            return item.state == "active" and item.first_started_at is not None

    _wait("live input active", ready)
    with database.session_factory() as session:
        topic = session.scalar(
            select(ManagedTopic.name).where(
                ManagedTopic.source_id == source_id,
                ManagedTopic.agent_id == agent_id,
                ManagedTopic.state == "ready",
            )
        )
    check(topic is not None, "managed source")
    live = Live(database, source_id, topic, env, run, name, rate)
    api = _Api(env)
    credentials = _create_admin(command, env)
    api.login(*credentials)
    pair = None
    if pipeline not in ("control", "restore-probe", "live-probe"):
        from pipeline_pair import Pair
        from pipeline_reconcile import reconcile, reference

        pair = Pair(live, api, credentials, "joint-probe" if pipeline == "calibrate" else pipeline)
        if pair.mode != "joint-probe":
            pair.reference = reference(database)
            from pipeline_storage import prepare

            pair.archive = (compose, command)
            prepare(pair, compose, command)
            api.login(*credentials)
    anchor = datetime.now(UTC).replace(microsecond=0) - timedelta(seconds=3 * WINDOW)
    rule = {
        "features": [
            {"key": "n", "name": "Rows", "op": "count"},
            {"key": "b", "name": "Bytes", "op": "sum", "field": "network.bytes"},
        ]
    }
    identity = aggregate(api, source_id, anchor, WINDOW, rule, "Continuous input", 10)
    live.schedule = live.rows(
        "SELECT schedule_id FROM logs.aggregates WHERE id=:id", id=identity
    )[0]["schedule_id"]
    if pipeline == "live-probe":
        from pipeline_writes import index_counts, install

        install(database)
        before = index_counts(database)
    live.kickoff()
    if pipeline == "restore-probe":
        try:
            time.sleep(10)
        finally:
            live.until = datetime.now(UTC)
            live.drain()
        return
    try:
        if pipeline == "live-probe":
            with Monitor(live, compose, command, warming=True):
                try:
                    warm(live, api, identity, diagnostic=True)
                finally:
                    from pipeline_monitor import ingest_timings

                    ingest_timings(live, compose, command)
        else:
            warm(live, api, identity)
        if pipeline == "calibrate":
            calibrate(live, pair, compose, command)
        else:
            with Monitor(live, compose, command):
                if pair:
                    joint(live, pair)
                else:
                    measure(live)
    except RuntimeError as error:
        if pipeline == "live-probe" and str(error).startswith(
            ("Live probe failed", "Live aggregate did not")
        ):
            emit("warm_failed", str(error))
            live.until = datetime.now(UTC)
            finish_probe(live, before)
        else:
            live.tail.finish()
        raise
    except BaseException:
        live.tail.finish()
        raise
    if pipeline == "live-probe":
        finish_probe(live, before)
    else:
        live.drain()
    if pipeline == "calibrate":
        check(not pair.checks, pair.checks)
        return
    if pipeline == "joint-probe":
        for agg in pair.aggregates.values():
            api.request("POST", f"/aggregates/{agg}/pause", idempotent=True)
        from pipeline_reconcile import verify_points

        prefix = reference(database, probe=True)
        for variant in pair.aggregates:
            verify_points(pair, variant, prefix, probe=True)
        from pipeline_storage import audit, certify, copy_release

        original = audit(live, "original", "hot", total=200_000)
        copy_release(live, compose, command, 2048, 1024)
        check(
            audit(live, "mixed", "mixed", total=200_000) == original, "probe signature"
        )
        copy_release(live, compose, command, 5632, "all")
        certify(live, total=200_000)
        check(
            audit(live, "released", "moving", total=200_000) == original,
            "released signature",
        )
    if pair and pipeline != "joint-probe":
        from pipeline_storage import audit

        state = "hot" if pipeline == "database" else pipeline
        pair.record(
            audit(live, "complete", state) == pair.storage, "final storage signature"
        )
        signatures = reconcile(pair)
    verify(live)
    if pair and pipeline != "joint-probe":
        from pipeline_findings import investigate

        investigate(pair, command)
        return pair.checks, (pair.storage, signatures)
    if pair:
        check(not pair.checks, pair.checks)


def finish_probe(live, before):
    from pipeline_monitor import write_report
    from pipeline_writes import index_counts

    after = index_counts(live.db)
    try:
        live.drain()
    finally:
        write_report(live, before, after)
