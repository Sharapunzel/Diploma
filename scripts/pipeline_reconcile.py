"""Independent event-grid oracle and deterministic result checks in the isolated profile."""

import hashlib
import json
import time
from collections import Counter, defaultdict

from pipeline_feed import check, emit, stats
from pipeline_pair import CONTROLS, DENSE, LIMIT, SOURCE
from sqlalchemy import text

# The stream is still entirely hot here, prior to preparation of storage modes.
# A fixed-width tuple binds each UUID to the UTC event time and committed payload.
REFERENCE = """
WITH original AS (
    SELECT floor(extract(epoch FROM event_time_utc-timestamp '2005-06-03 22:45')/900)::int k,
        id, ecs_data#>>'{host,id}' AS node, ecs_data#>>'{service,name}' AS component,
        ecs_data#>>'{log,level}' AS severity, ecs_data->>'message' AS msg,
        uuid_send(id)||timestamp_send(event_time_utc)||
            sha256(convert_to(jsonb_build_array(ecs_data,normalization_diagnostics)::text,'UTF8')) AS item
    FROM logs.parsed_logs WHERE source_identity=:history
        AND event_time_utc>=timestamp '2005-06-03 22:45' AND event_time_utc<timestamp '2006-01-04 16:00'
        AND ecs_data#>>'{event,dataset}'='loghub.bgl'
)
SELECT k,encode(sha256(string_agg(item,''::bytea ORDER BY id)),'hex'),
       count(*), count(DISTINCT node) FILTER (WHERE node<>'UNKNOWN'),
       count(DISTINCT component) FILTER (WHERE component<>'UNKNOWN'),
       count(*) FILTER (WHERE component='KERNEL'),count(*) FILTER (WHERE component='APP'),
       count(*) FILTER (WHERE component='MMCS'),count(*) FILTER (WHERE severity='FATAL'),
       count(*) FILTER (WHERE severity='FAILURE'),count(*) FILTER (WHERE severity='ERROR'),
       count(*) FILTER (WHERE severity='WARNING'),count(DISTINCT msg) FILTER (WHERE msg<>'[no message]')
FROM original GROUP BY k ORDER BY k
"""

MEMBERS = """
SELECT c.window_index, encode(sha256(string_agg(uuid_send(m.event_id)||
    timestamp_send(m.event_time AT TIME ZONE 'UTC')||decode(m.fingerprint,'hex'),
    ''::bytea ORDER BY m.event_id)),'hex') AS digest, count(*) AS n
FROM logs.aggregate_memberships m JOIN logs.aggregate_closures c ON m.closure_id=c.origin_point_id
WHERE c.aggregate_id=:agg AND c.window_index BETWEEN 0 AND 20612 GROUP BY c.window_index
"""


def digest(value):
    return hashlib.sha256(
        json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False).encode()
    ).hexdigest()


def reference(database, *, probe=False):
    start = time.monotonic()
    with database.engine.connect() as conn:
        conn.exec_driver_sql("SET LOCAL max_parallel_workers_per_gather=0")
        rows = conn.execute(text(REFERENCE), {"history": SOURCE})
        evidence = {}
        for k, members, *values in rows:
            values.insert(10, (values[6] + values[7]) / values[0])
            evidence[k] = (members, values)
    if not probe:
        check(
            len(evidence) == 8621 and sum(v[0] for _, v in evidence.values()) == 4747310,
            "reference membership",
        )
    check(
        all(evidence[k][1] == v for k, v in CONTROLS.items() if not probe or k < 3),
        "independent feature checks",
    )
    emit("reference", [time.monotonic() - start, digest(evidence)])
    return evidence


def verify_points(pair, name, reference, *, probe=False):
    agg = pair.aggregates[name]
    members = pair.live.rows(MEMBERS, agg=agg)
    check(
        (probe or len(members) == len(reference))
        and all(
            r["window_index"] in reference
            and r["digest"] == reference[r["window_index"]][0]
            and r["n"] == reference[r["window_index"]][1][0]
            for r in members
        ),
        (name, "membership"),
    )
    rows = pair.live.rows(
        """SELECT w.window_index AS k, w.calculation_status, w.features,
        w.event_count, w.completeness, w.completeness_reason,
        extract(epoch FROM c.closed_at - (c.execution->>'started_at')::timestamptz)::float elapsed
        FROM logs.aggregate_closures c JOIN logs.working_window_points w ON c.origin_point_id=w.id
        WHERE c.aggregate_id=:agg AND c.window_index BETWEEN 0 AND 20612 ORDER BY c.window_index""",
        agg=agg,
    )
    if probe:
        check(
            len(rows) >= 3 and len(members) == sum(r["k"] in reference for r in rows),
            (name, "observed prefix"),
        )
    else:
        check(len(rows) == LIMIT, "grid size")
    timings, quality = defaultdict(list), Counter()
    ordered = []
    for k, row in enumerate(rows):
        check(row["k"] == k and row["calculation_status"] == "computed", (name, "window", k))
        n = row["event_count"]
        features = row["features"]
        check(n == (reference[k][1][0] if k in reference else 0), (name, "count", k))
        if n:
            values = [f["value"] for f in features]
            check(values == reference[k][1][: 6 if name == "3A" else 12], (name, "vector", k))
        quality[row["completeness"], row["completeness_reason"]] += 1
        ordered.append([k, features, row["completeness"], row["completeness_reason"]])
        bucket = next(b for b in (0, 10, 100, 1000, 8192, 103213) if n <= b)
        timings[k * 3 // LIMIT, bucket].append(row["elapsed"])
    if probe:
        emit("prefix", [name, len(rows), len(members), digest(ordered), list(quality.items())])
        return
    emit(
        "points",
        [
            name,
            digest(ordered),
            list(quality.items()),
            rows[DENSE]["elapsed"],
            [[key, stats(v)] for key, v in sorted(timings.items())],
        ],
    )
    pair.record(
        rows[DENSE]["elapsed"] <= (60 if pair.mode in ("analysis", "database") else 90),
        (name, "dense window", rows[DENSE]["elapsed"]),
    )
    return digest([[i, f[:6], q, r] for i, f, q, r in ordered]), digest(ordered)


def verify_scores(pair, name):
    detector = pair.detectors[name]
    rows = pair.live.rows(
        """SELECT o.window_index AS k,o.kind,o.reason,
        o.data->'result' AS result,o.data->'features' AS features,
        o.data->'zeroed_features' AS zeroed,o.data->'feature_error' AS feature_error,
        o.data->'completeness_reason' AS quality, f.id IS NOT NULL AS finding,
        o.data->'start' AS start, o.data->'end' AS stop, o.data->'late' AS late,
        (f.data - ARRAY['origin_point_id','aggregation_started_at','aggregation_completed_at',
            'evaluation_started_at','evaluation_completed_at']) #- '{quality,snapshot}'
            AS finding_data
        FROM logs.detector_outcomes o LEFT JOIN logs.findings f
          ON f.detector_id=o.detector_id AND f.working_point_id=o.working_point_id
        WHERE o.detector_id=:det AND o.window_index BETWEEN 1239 AND 20612 ORDER BY o.window_index""",
        det=detector,
    )
    check([r["k"] for r in rows] == list(range(1239, LIMIT)), (name, "all transitions"))
    scores = [dict(r) for r in rows if r["kind"] == "evaluated"]
    skips = [dict(r) for r in rows if r["kind"] == "skipped"]
    check(
        len(scores) == 8109 and len(skips) == 11265 and scores[0]["k"] == 1240 and skips[0]["k"] == 1239,
        (name, "evaluation counts"),
    )
    check(sum(r["k"] < 2583 for r in scores) == 557, "tuning range")
    if name == "3B":
        target = scores[4445 - 1]
        result = target["result"]
        details = [{"key": "failure", "reason": "rcf_small_negative_sum",
                    "high": -5.330525287415579e-13, "low": -5.330525287415579e-13}]
        check(
            target["k"] == 11786 and result["grade"] == 1
            and result["score"] == 1.2126135608522184 and result["attribution"][7] is None
            and result["attribution_unavailable"] == details and target["finding"]
            and target["finding_data"]["feature_keys"][7] == "failure"
            and all(target["finding_data"][key] == value for key, value in result.items()),
            "partial explanation and saved snapshot",
        )
        emit("partial explanation", [name, 4445, target["k"], target["start"], target["stop"],
                                     result["score"], result["grade"], details])
    check(
        all(r["result"] and (r["result"]["grade"] > 0) == r["finding"] for r in scores)
        and all(r["reason"] and not r["finding"] for r in skips),
        (name, "finding and skip consistency"),
    )
    for label, records in (("scores", scores), ("skips", skips)):
        # Temporary export includes evaluations without a finding. Do not copy
        # records to the terminal or outside the owning run.
        path = pair.live.run / f"{name}-{label}.jsonl"
        with path.open("x", encoding="utf-8") as output:
            for record in records:
                output.write(json.dumps(record, allow_nan=False, sort_keys=True) + "\n")
        emit(
            label,
            [name, len(records), sum(r["finding"] for r in records), digest(records), path.stat().st_size],
        )
    return digest(scores), digest(skips)


def reconcile(pair):
    start = time.monotonic()
    signatures, common = {}, []
    for name in pair.aggregates:
        shared, points = verify_points(pair, name, pair.reference)
        common.append(shared)
        signatures[name] = (points, *verify_scores(pair, name))
    check(common[0] == common[1], "shared six features and quality")
    emit("reconciled", [signatures, time.monotonic() - start])
    return signatures
