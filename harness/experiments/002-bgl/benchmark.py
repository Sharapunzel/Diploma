"""Reproduce BGL experiment 002. Freeze selections without a reference file."""

import argparse
import csv
import hashlib
import json
import subprocess
from collections import Counter
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from statistics import median
from uuid import UUID

START = datetime.fromisoformat("2005-06-03T22:45:00Z")
STEP = timedelta(minutes=15)
N = 20613
WARM = 512
CAL = 557
TEST = 7552
K = (TEST + 19) // 20
KEYS = "events nodes components kernel app mmcs fatal failure error warning critical_share messages".split()
METHODS = ["rcf_a", "mad_a", "rcf_b", "mad_b"]
PHASES = {"warmup": WARM, "calibration": CAL, "test": TEST}


def check(ok, message):
    if not ok:
        raise ValueError(message)


def iso(i):
    return (START + STEP * i).strftime("%Y-%m-%dT%H:%M:%SZ")


def phase(i):
    if i < 1239:
        return "warmup"
    return "calibration" if i < 2583 else "test"


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write_rows(path, rows):
    with path.open("x", encoding="ascii", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def extract(args):
    # One snapshot. Fetch only experiment aggregates and model outputs, no raw logs.
    sql = f"""
    SELECT json_build_array(p.variant,h.window_index,h.event_count,
           h.start_utc='{START.isoformat()}'::timestamptz+h.window_index*interval '15 min'
           AND h.end_utc=h.start_utc+interval '15 min' AND h.calculation_status='computed'
           AND (h.evidence_refs::jsonb->>'membership_count')::bigint=h.event_count,
           CASE WHEN h.event_count>0 THEN h.features END, o.kind,o.reason,
           o.data::jsonb->'result'->>'score',o.data::jsonb->'result'->>'grade',
           f.id IS NOT NULL, o.data::jsonb->'result'->'attribution_unavailable')
    FROM (VALUES ('a','{args.a}'::uuid),('b','{args.b}'::uuid)) p(variant,id)
    JOIN logs.detectors d ON d.id=p.id
    JOIN logs.aggregates a ON a.id=d.aggregate_id AND d.rule_hash=a.rule_hash
    JOIN logs.working_window_points h ON h.schedule_id=a.schedule_id
    LEFT JOIN logs.detector_outcomes o ON o.detector_id=d.id AND o.working_point_id=h.id
        AND o.window_index=h.window_index
    LEFT JOIN logs.findings f ON f.detector_id=d.id AND f.working_point_id=h.id
    WHERE a.source_identity='{args.source}' AND h.window_index BETWEEN 0 AND {N - 1}
      AND d.kind='general' AND d.evaluation_start_index=1239
      AND d.config::jsonb @> '{{"sample_size":256,"output_after":256,"seed":42,"trees":100,
                                "adaptation_mode":"adaptive","adaptation_speed":"standard"}}'
    ORDER BY h.window_index,p.variant"""
    cmd = ["docker", "exec", "-i", "-e",
           "PGOPTIONS=-c default_transaction_read_only=on -c statement_timeout=90000 -c lock_timeout=1500",
           args.container, "psql", "-X", "-v", "ON_ERROR_STOP=1", "-U", "diploma_user",
           "-d", "diploma_db", "-Atq"]
    lines = subprocess.run(cmd, input=sql.encode("ascii"), stdout=subprocess.PIPE,
                           check=True, timeout=110).stdout.splitlines()
    check(len(lines) == 2 * N, "Incomplete or duplicated grid")
    rows = []
    unavailable = Counter()
    for pos, line in enumerate(lines):
        v, i, n, valid, features, kind, reason, score, grade, found, missing = json.loads(
            line, parse_float=Decimal)
        check((i, v) == (pos // 2, "ab"[pos % 2]) and valid, f"Grid mismatch at {pos}")
        if v == "a":
            row = dict(index=i, start_utc=iso(i), phase=phase(i))
            count = n
        check(count == n, f"Window {i} has inconsistent counts")
        if i < 1239:
            check(kind is None and not found, f"Result during warmup {i}")
        elif not n:
            check((kind, reason, found) == ("skipped", "empty_window_excluded", False),
                  f"Unexpected skip {i}")
        else:
            check(kind == "evaluated" and score and grade and Decimal(score).is_finite()
                  and Decimal(score) >= 0 and 0 <= Decimal(grade) <= 1
                  and found == (Decimal(grade) > 0), f"Invalid result {i}")
            if missing:
                unavailable[v] += 1
        if not n:
            continue
        keys = KEYS[:6] if v == "a" else KEYS
        check([x["key"] for x in features] == keys, f"Feature order {i}")
        for key, feature in zip(keys, features):
            value = Decimal(feature["value"])
            check(value.is_finite() and not feature.get("reason")
                  and row.get(key, value) == value, f"Invalid {key} at {i}")
            row[key] = value
        check(row["events"] == n, f"Volume mismatch {i}")
        row["rcf_" + v] = score
        row["grade_" + v] = grade
        if v == "b":
            rows.append(row)
    check(Counter(r["phase"] for r in rows) == PHASES and
          sum(r["events"] for r in rows) == 4747310, "Unexpected phase sizes")
    return rows, dict(unavailable)


def deviations(previous, row):
    for key in KEYS:
        values = [Decimal(r[key]) for r in previous]
        center = median(values)
        mad = median([abs(x - center) for x in values])
        yield key, abs(Decimal(row[key]) - center) / max(1, Decimal("1.4826") * mad)


def score_mad(rows):
    # The first six coordinates are identical. Compute their maximum once.
    for i, row in enumerate(rows):
        row["mad_a"] = row["mad_b"] = None
        if i < WARM:
            continue
        peak = Decimal(0)
        for key, value in deviations(rows[i-256:i], row):
            peak = max(peak, value)
            if key == "mmcs":
                row["mad_a"] = peak
        row["mad_b"] = peak


def threshold(rows, method):
    # Consider complete groups of ties, including the empty selection.
    scores = Counter(Decimal(r[method]) for r in rows)
    options = [(len(rows), 0, None)]
    n = 0
    for score in sorted(scores, reverse=True):
        n += scores[score]
        options.append((abs(20 * n - len(rows)), n, str(score)))
    _, count, value = min(options)
    return {"minimum": value, "calibration_count": count}


def select(rows):
    limits = {m: threshold(rows[WARM:WARM+CAL], m) for m in METHODS}
    top = [{"rank": i+1} for i in range(K)]
    for method in METHODS:
        ordered = sorted(rows[WARM+CAL:], key=lambda r: (-Decimal(r[method]), int(r["index"])))
        for line, row in zip(top, ordered):
            line[method] = row["start_utc"]
    return limits, top


def freeze(args):
    check(not args.output.exists(), "Use a new directory to preserve previous results")
    rows, unavailable = extract(args)
    score_mad(rows)
    limits, top = select(rows)
    args.output.mkdir()
    write_rows(args.output / "observations.csv", rows)
    write_rows(args.output / "ranking.csv", top)
    manifest = dict(experiment="002", phases=PHASES, k=K, thresholds=limits,
                    unavailable_attribution_windows=unavailable,
                    sha256={name: sha(args.output / name) for name in ("observations.csv", "ranking.csv")})
    text = json.dumps(manifest, indent=2, sort_keys=True) + "\n"
    with (args.output / "freeze.json").open("x", encoding="ascii", newline="") as out:
        out.write(text)
    print(text)


def read_table(path):
    with path.open(encoding="ascii", newline="") as stream:
        return list(csv.DictReader(stream))


def load_reference(path, rows):
    check(sha(path) == "afa90caa6ca6bd8ce8619b99552327c9ea3587727f093555a1d9761e9ac86d0d",
          "Unexpected BGL reference")
    labels = read_table(path)
    check(len(labels) == N + 2, "Incomplete reference")
    by_id = {int(row["index"]): row for row in rows}
    for i, label in enumerate(labels, -1):
        events, alerts = int(label["events"]), int(label["alert_events"])
        check(label["start_utc"] == iso(i) and 0 <= alerts <= events
              and int(label["has_alert"]) == int(alerts > 0), f"Invalid label at {i}")
        if i in (-1, N):
            check(label["phase"] == "edge" and events == (645 if i == -1 else 8), "Edges")
        elif not events:
            check(label["phase"] == "empty" and i not in by_id, f"Empty window mismatch {i}")
        else:
            row = by_id[i]
            check(label["phase"] == row["phase"] and events == int(row["events"])
                  and label["start_utc"] == row["start_utc"], f"Reference mismatch {i}")
            row["alerts"] = alerts


def metrics(chosen, positives, population):
    tp, count = len(chosen & positives), len(chosen)
    fp, fn = count - tp, len(positives) - tp
    return dict(signals=count, tp=tp, fp=fp, fn=fn, tn=population-tp-fp-fn,
                precision=tp/count if count else None,
                recall=tp/len(positives) if positives else None,
                expected_random=count * len(positives) / population)


def novelty(rows, variant):
    keys = KEYS[:6] if variant == "a" else KEYS
    def vector(r):
        return tuple(Decimal(r[k]) for k in keys)
    initial = {vector(row) for row in rows[:WARM]}
    seen = initial.copy()
    counts = {name: Counter() for name in ("calibration", "test")}
    for row in rows[WARM:]:
        point = vector(row)
        item = counts[row["phase"]]
        for group, previous in (("absent_from_warmup", initial), ("first_appearance", seen)):
            if point not in previous:
                item[group] += 1
                item[group + "_found"] += int(Decimal(row["grade_" + variant]) > 0)
        seen.add(point)
    return counts


def diagnostics(rows, selections, positives):
    # Descriptive checks only. They never affect the frozen lists or thresholds.
    test = rows[WARM+CAL:]
    ties = {}
    for m in METHODS:
        cut = min(Decimal(r[m]) for r in test if r["start_utc"] in selections[m])
        tied = {r["start_utc"] for r in test if Decimal(r[m]) == cut}
        above = selections[m] - tied
        take = K - len(above)
        hits = len(above & positives)
        ties[m] = dict(tied=len(tied), taken=take,
                       min_tp=hits + max(0, take-len(tied-positives)),
                       max_tp=hits + min(take, len(tied & positives)))
    added = (selections["mad_b"] - selections["mad_a"]) & positives
    drivers = Counter()
    for i, row in enumerate(rows):
        if row["start_utc"] in added:
            parts = dict(deviations(rows[i-256:i], row))
            peak = max(parts.values())
            check(peak == Decimal(row["mad_b"]), "Inconsistent MAD decomposition")
            drivers[",".join(k for k, v in parts.items() if v == peak)] += 1
    combined = selections["native_a"] | selections["native_b"]
    return dict(boundary_ties=ties, added_mad_b_hits_by_maximum=drivers,
                native_union=metrics(combined, positives, TEST),
                native_union_without_critical=len(combined - selections["fatal_or_failure"]))


def evaluate(args):
    frozen = json.loads((args.output / "freeze.json").read_text(encoding="ascii"))
    for name in ("observations.csv", "ranking.csv"):
        check(sha(args.output / name) == frozen["sha256"][name], f"Modified {name}")
    rows = read_table(args.output / "observations.csv")
    rankings = read_table(args.output / "ranking.csv")
    limits, top = select(rows)
    check(limits == frozen["thresholds"] and len(rankings) == K and all(
        all(r[m] == t[m] for m in METHODS) and int(r["rank"]) == t["rank"]
        for r, t in zip(rankings, top)), "Frozen selection mismatch")
    load_reference(args.reference, rows)

    test = rows[WARM+CAL:]
    positives = {r["start_utc"] for r in test if r["alerts"]}
    def highest(ids, method):
        ordered = sorted((r for r in test if r["start_utc"] in ids),
                         key=lambda r: (-Decimal(r[method]), int(r["index"])))
        return [r["start_utc"] for r in ordered[:3]]
    selections = {}
    for method in METHODS:
        selections[method] = {r[method] for r in rankings}
        cutoff = limits[method]["minimum"]
        selections["fixed_" + method] = {r["start_utc"] for r in test
                                         if cutoff is not None and Decimal(r[method]) >= Decimal(cutoff)}
    selections["fatal_or_failure"] = {r["start_utc"] for r in test
                                      if int(r["fatal"]) + int(r["failure"]) > 0}
    report = dict(test=TEST, positives=len(positives), examples={}, novelty={}, overlap={})
    for v in ("a", "b"):
        method = "rcf_" + v
        found = {r["start_utc"] for r in test if Decimal(r["grade_" + v]) > 0}
        selections["native_" + v] = found
        report["examples"][v] = dict(only_rcf=highest(found-positives, method),
                                     both=highest(found & positives, method),
                                     only_reference=highest(positives-found, method))
        report["novelty"][v] = novelty(rows, v)
    for a, b in [("rcf_a", "mad_a"), ("rcf_b", "mad_b"), ("rcf_a", "rcf_b"),
                 ("mad_a", "mad_b"), ("native_a", "native_b")]:
        x, y = selections[a], selections[b]
        report["overlap"][a + "/" + b] = {
            key: [len(bucket), len(bucket & positives)] for key, bucket in
            [("left", x-y), ("both", x & y), ("right", y-x)]}
    report["metrics"] = {key: metrics(ids, positives, TEST) for key, ids in selections.items()}
    report["diagnostics"] = diagnostics(rows, selections, positives)
    for name in ("warmup", "calibration", "test"):
        part = [r for r in rows if r["phase"] == name]
        marked = {r["start_utc"] for r in part if r["alerts"]}
        critical = {r["start_utc"] for r in part if int(r["fatal"]) + int(r["failure"]) > 0}
        report.setdefault("critical_by_phase", {})[name] = metrics(critical, marked, len(part))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True)
    collect = commands.add_parser("freeze")
    collect.add_argument("output", type=Path)
    collect.add_argument("--source", type=UUID, required=True)
    collect.add_argument("--a", type=UUID, required=True)
    collect.add_argument("--b", type=UUID, required=True)
    collect.add_argument("--container", default="diploma-postgres-1")
    collect.set_defaults(run=freeze)
    compare = commands.add_parser("evaluate")
    compare.add_argument("output", type=Path)
    compare.add_argument("reference", type=Path)
    compare.set_defaults(run=evaluate)
    options = parser.parse_args()
    options.run(options)
