"""Only after a timed comparison, or on independent synthetic UI history."""

import json
import os
import sys
import time
from collections import defaultdict
from datetime import timedelta
from pathlib import Path
from urllib.parse import urlencode

from app.db import Database
from ingest_baseline import _Api, _create_admin
from managed_installed_https_scenarios import _event_codec
from pipeline_feed import Live, check, emit, stats
from pipeline_restore import ROOT


def browser(live, api, credentials, command, cases, *, examples=(), phase=None, checks=()):
    username, password = credentials
    config = live.run / "findings.json"
    config.write_text(
        json.dumps({"username": username, "password": password, "cases": cases,
                    "examples": examples, "phase": phase, "checks": checks}), encoding="utf-8"
    )
    env = {**live.env, "PLAYWRIGHT_BASE_URL": api.origin, "DETECTOR_BROWSER_CONFIG": str(config)}
    if not env.get("PLAYWRIGHT_CHROME_PATH"):
        for path in (
            r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
        ):
            if Path(path).is_file():
                env["PLAYWRIGHT_CHROME_PATH"] = path
                break
    command(
        [
            "npm.cmd" if os.name == "nt" else "npm",
            "run",
            "test:browser",
            "--",
            "pipeline.live.spec.ts",
            "--output",
            str(live.run / (phase or "pipeline-browser")),
        ],
        cwd=ROOT / "frontend",
        env=env,
        timeout=1200,
    )


def keep_examples(run, task):
    """Keep only the two synthetic feature tables per phase, never the browser report."""
    if not task or not task.isascii() or not task.isdigit():
        return
    directory = ROOT / ".test_runs" / "review" / ("task-" + task)
    if directory.resolve() != directory or run.resolve().parent != ROOT / ".test_runs" / "runs":
        raise ValueError("Unexpected screenshot directory")
    directory.mkdir(parents=True, exist_ok=True)
    for phase in ("before-clear", "after-clear"):
        for kind in ("general", "entity"):
            shot, = (run / phase).rglob(f"weights-{kind}.png")
            if shot.resolve() != shot or not shot.is_file():
                raise ValueError("Unexpected screenshot")
            with (directory / f"{kind}-{phase}-{run.name}.png").open("xb") as target:
                target.write(shot.read_bytes())


def exercise(live, api, case, expected, *, repeat=1):
    timings = defaultdict(list)
    identity = case["id"]
    source = case["source"]
    filters = {"timestamp_from": case["start"], "timestamp_to": case["stop"]}
    if case["filtered"]:
        filters.update(detector_id=case["detector"])
    codec = _event_codec(live.env)
    members = [
        r["event_id"]
        for r in live.rows(
            """SELECT m.event_id FROM logs.aggregate_memberships m
        JOIN logs.findings f ON f.working_point_id=m.closure_id WHERE f.id=:id
        ORDER BY m.event_time DESC, m.event_id DESC""",
            id=identity,
        )
    ]
    check(len(members) == case["count"], "saved participants")

    def get(label, path):
        before = time.monotonic()
        result = api.request("GET", path)
        timings[label].append(time.monotonic() - before)
        return result

    for i in range(repeat):
        ids = []
        start = time.monotonic()
        while len(ids) < len(expected):
            route = "/findings" if ids else "/findings/timeline"
            page = get(
                "continuation" if ids else "overview",
                route + "?" + urlencode(dict(filters, limit=100, offset=len(ids))),
            )
            check(
                page["total"] == len(expected) and page["offset"] == len(ids) and page["items"],
                "scale coverage",
            )
            if not ids:
                overview = page["overview"]
                check(
                    sum(overview["counts"]) == len(expected) and overview["windows"] == len(expected),
                    "timeline overview",
                )
                if "events" in case:
                    check(overview["events"] == case["events"], "timeline members")
            ids.extend(item["id"] for item in page["items"])
        timings["scale"].append(time.monotonic() - start)
        check(ids == expected, "timeline order")
        block = get("list", "/findings?" + urlencode(dict(filters, limit=100)))
        check([item["id"] for item in block["items"]] == expected[:100], "list order")
        card = get("card", f"/findings/{identity}")
        check(card["event_count"] == len(members) and card["source_id"] == source, "card")
        body = {"finding_id": identity, **card["event_range"], "limit": 100}
        found = []
        while True:
            before = time.monotonic()
            page = api.request("POST", f"/events/sources/{source}/search", body)
            timings["next" if found else "events"].append(time.monotonic() - before)
            check(
                page["items"] and all(item["participation"] == "participant" for item in page["items"]),
                "participant status",
            )
            found.extend(codec.decode(item["id"]) for item in page["items"])
            check(
                found == members[: len(found)]
                and page["has_more"] == (len(found) < len(members))
                and bool(page["next_cursor"]) == page["has_more"],
                "event order and continuation",
            )
            if not page["has_more"] or i:
                break
            body["cursor"] = page["next_cursor"]
        if not i:
            check(found == members, "all events")
            details = get("statistics", f"/findings/{identity}/statistics")
            emit("statistics_status", [identity, details["status"], details["count"], len(members)])
            check(
                (details["status"] == "complete" and details["count"] == len(members))
                or (details["status"] == "partial" and 0 < details["count"] < len(members)),
                "statistics",
            )
            if len(members) > 10000:
                check(details["status"] == "partial", "bounded statistics")
            if case.get("verifyOrder"):
                check(details["status"] == "complete", "control statistics")
    emit("investigation", [case, {key: stats(values) for key, values in timings.items()}])
    if repeat > 1:
        for key in ("scale", "list", "card", "events"):
            check(stats(timings[key][1:])["p95"] <= (5 if key in ("scale", "list") else 3), key)


def load_controls(compose, env, command):
    sys.path[:0] = [str(ROOT / "backend"), str(ROOT / "backend/tests")]
    from pipeline_controls import load
    from pipeline_restore import _fresh, start_capture

    command([*compose, "up", "-d", "--wait", "postgres"], env=env)
    command([*compose, "run", "--no-deps", "--rm", "migrate"], env=env)
    db = Database(env["TEST_DATABASE_URL"])
    try:
        with db.engine.connect() as conn:
            check(_fresh(conn), "new installation")
        load(db, env)
        # Imported events carry their original availability markers. Establish
        # a new local WAL boundary before the first managed writer starts.
        start_capture(db, 200)
    finally:
        db.dispose()


def controls(env, run, command):
    from uuid import uuid4

    from pipeline_controls import SOURCE, fingerprint, seed
    from pipeline_findings_fixture import seed as synthetic_examples
    from pipeline_reconcile import MEMBERS, REFERENCE
    from pipeline_restore import check_barrier
    from sqlalchemy import text

    credentials = _create_admin(command, env)
    database = Database(env["TEST_DATABASE_URL"])
    try:
        check_barrier(database)
        live = Live(database, uuid4(), None, env, run, None)
        api = _Api(env)
        api.login(*credentials)
        with database.session_factory.begin() as session:
            reference = {}
            for k, members, *values in session.execute(text(REFERENCE), {"history": SOURCE}):
                values.insert(10, (values[6] + values[7]) / values[0])
                reference[k] = (members, values)
            cases = seed(session, credentials[0], reference, MEMBERS)
        for case, ids, signature in cases:
            emit("control", [case["name"], len(ids), signature, fingerprint(ids)])
            exercise(live, api, case, [case["id"]])
        # A small BGL slice is fast enough to return complete statistics.
        # Exercise the real row limit and a missing range independently.
        with database.session_factory.begin() as session:
            fixture, keys, anchor, _ = synthetic_examples(session, credentials[0])
        checks = [
            {"id": keys[1], "detector": fixture["detectors"][0],
             "start": (anchor + timedelta(minutes=998)).isoformat(),
             "stop": (anchor + timedelta(minutes=999)).isoformat(), "status": "partial"},
            {"id": fixture["findings"]["legacy"], "detector": fixture["detectors"][1],
             "start": fixture["start"], "stop": fixture["stop"], "status": "unavailable"},
        ]
        for item in checks:
            item["name"] = fixture["detector_name"]
            status = api.request("GET", f"/findings/{item['id']}/statistics")
            check(status["status"] == item["status"], "statistics control")
            emit("control_stats", [item["status"], status.get("count")])
        browser(live, api, credentials, command, [case for case, _, _ in cases], checks=checks)
        codec = _event_codec(env)
        for case, ids, _ in cases:
            files = (run / "pipeline-browser").rglob("participants-" + case["id"] + ".json")
            path, = files
            pages = json.loads(path.read_bytes())
            actual = [codec.decode(token) for page in pages for token in page]
            check(actual == ids and len(set(actual)) == len(ids), "browser UUID order")
            emit("browser_order", [case["name"], list(map(len, pages)), fingerprint(actual)])
    finally:
        database.dispose()


def synthetic(env, run, command):
    from uuid import uuid4

    sys.path.insert(0, str(ROOT / "backend/tests"))
    from findings_attribution import clear_points, examples, verify_api
    from pipeline_findings_fixture import seed

    credentials = _create_admin(command, env)
    database = Database(env["TEST_DATABASE_URL"])
    try:
        with database.session_factory.begin() as session:
            fixture, ids, anchor, actor = seed(session, credentials[0])
            samples = examples(session, actor, fixture)
        live = Live(database, uuid4(), None, env, run, None)
        api = _Api(env)
        api.login(*credentials)

        def get(path):
            return api.request("GET", path)

        before = verify_api(get, samples)
        browser(live, api, credentials, command, [], examples=samples, phase="before-clear")
        clear_points(database, samples)
        check(verify_api(get, samples) == before, "saved explanations after clearing")
        browser(live, api, credentials, command, [], examples=samples, phase="after-clear")
        keep_examples(run, env.get("FINDINGS_REVIEW_TASK"))
        emit("saved explanations", ["general", "entity", "full", "legacy"])
        cases = []
        for n, filtered in ((1000, False), (1000, True), (100, True), (1, True)):
            case = {
                "id": ids[0],
                "source": fixture["source"],
                "detector": fixture["detectors"][0],
                "name": fixture["detector_name"],
                "start": (anchor + timedelta(minutes=1000 - n)).isoformat(),
                "stop": (anchor + timedelta(minutes=1000)).isoformat(),
                "filtered": filtered,
                "total": n,
                "events": n + 100 + (10000 if n > 1 else 0),
                "count": 101,
                "repeat": 21 if n == 1000 else 1,
            }
            exercise(live, api, case, ids[:n], repeat=case["repeat"])
            cases.append(case)
        dense = {
            **case,
            "id": ids[1],
            "start": (anchor + timedelta(minutes=998)).isoformat(),
            "stop": case["start"],
            "events": 10001,
            "count": 10001,
        }
        exercise(live, api, dense, ids[1:2])
        cases.append(dense)
        path = "/findings/" + fixture["findings"]["legacy"]
        check(api.request("GET", path + "/statistics")["status"] == "unavailable", "unavailable input")
        primary = fixture["findings"]["primary"]
        body = api.request(
            "POST",
            f"/events/sources/{fixture['source']}/search",
            {"finding_id": primary, "timestamp_from": fixture["from"], "timestamp_to": fixture["to"]},
        )
        check(
            sorted(row["participation"] for row in body["items"])
            == ["filtered", "late", "participant", "participant"],
            "late events",
        )
        browser(live, api, credentials, command, cases)
    finally:
        database.dispose()


def investigate(pair, command):
    from pipeline_history import SOURCE

    cases = []
    pair.api.login(*pair.credentials)
    for name, detector in pair.detectors.items():
        rows = pair.live.rows(
            """SELECT f.id, (f.data->>'event_count')::int AS n
            FROM logs.findings f JOIN logs.aggregate_closures c ON f.working_point_id=c.origin_point_id
            WHERE f.detector_id=:det AND c.window_index BETWEEN 1239 AND 20612
            ORDER BY c.window_index DESC,f.id DESC""",
            det=detector,
        )
        check(rows, "finding required")
        row = min(rows, key=lambda r: abs(r["n"] - 101))
        case = {
            "id": str(row["id"]),
            "name": name,
            "source": SOURCE,
            "detector": detector,
            "start": "2005-06-03T22:45:00Z",
            "stop": "2006-01-04T16:00:00Z",
            "filtered": True,
            "total": len(rows),
            "count": row["n"],
            "repeat": 1,
        }
        exercise(pair.live, pair.api, case, [str(r["id"]) for r in rows])
        cases.append(case)
    browser(pair.live, pair.api, pair.credentials, command, cases)
