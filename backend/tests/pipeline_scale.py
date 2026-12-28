"""Opt-in scaling diagnostic. Each larger sample extends the same isolated source."""

import json
from collections import Counter
from datetime import datetime, timedelta
from hashlib import sha256
from math import ceil
from time import perf_counter
from uuid import UUID

from pipeline_cost import series, write_sample
from pipeline_history import (
    HISTORY,
    SOURCE,
    N,
    blocks,
    initialize,
    load_table,
    preview_pair,
    require,
    scan_sample,
    validate_history,
    verify_database,
)
from sqlalchemy.exc import DBAPIError

from app.aggregate_composition import build_aggregate_service
from app.aggregation.event_time import EventTimeBudgetError, OperationBudget
from app.core.errors import DomainError
from app.ecs import PackagedEcsCatalog
from app.services.implementations.aggregate_snapshot import AggregateSnapshotService
from app.services.implementations.delivery_history import refresh_history

SIZES = (200_000, 1_000_000, N)
ANCHOR = datetime.fromisoformat("2005-06-03T22:45:00Z")
REFERENCE = datetime.fromisoformat("2026-12-24T10:44:29Z")
UNIT = timedelta(seconds=900)


def lines(item):
    pending = b""
    for chunk in blocks(item):
        *rows, pending = (pending + chunk).split(b"\n")
        yield from rows
    require(not pending, "COPY text line ending")


def ordinal(item, row):
    # Interleave the three verified dense offset ranges. This determines
    # inclusion only. Event times and the original partition keys are intact.
    index = item["columns"].index("kafka_partition")
    values = row.split(b"\t", index + 2)
    return 3 * int(values[index + 1]) + int(values[index])


def select_windows(item):
    all_rows, small = Counter(), Counter()
    require(item["columns"][-3] == "event_time_utc", "time column")
    for row in lines(item):
        at = datetime.fromisoformat(row.rsplit(b"\t", 3)[1].decode("ascii"))
        k = (at - ANCHOR.replace(tzinfo=None)) // UNIT
        all_rows[k] += 1
        if ordinal(item, row) < SIZES[0]:
            small[k] += 1
    require(sum(small.values()) == SIZES[0] and sum(all_rows.values()) == N, "selection")
    candidates = [i for i in range(20613) if small[i] == all_rows[i]]
    result = {}
    for lo, hi in ((1, 10), (11, 100)):
        keys = [k for k in candidates if lo <= small[k] <= hi]
        require(len(keys) >= 30, "matching complete windows")
        result[hi] = [(keys[i * (len(keys) - 1) // 29], small[keys[i * (len(keys) - 1) // 29]])
                      for i in range(30)]
    return result


def selection(item, lower, upper, foreign=None):
    """Filter original bytes. Only one set of at most a million UUIDs is live."""
    if foreign is None:
        def include(row):
            n = ordinal(item, row)
            return lower <= n and (upper == N or n < upper)
    else:
        def needed(row):
            n = ordinal(foreign, row)
            return n < lower if upper == N else lower <= n < upper

        ids = {row.split(b"\t", 1)[0] for row in lines(foreign) if needed(row)}
        require(len(ids) == (lower if upper == N else upper - lower), "unique foreign keys")
        field = "event_id" if item["table"] == "logs.availability_markers" else "processed_record_id"
        index = item["columns"].index(field)

        def include(row):
            return (row.split(b"\t", index + 1)[index] in ids) != (upper == N)

    chunk = bytearray()
    for row in lines(item):
        if include(row):
            chunk.extend(row)
            chunk.append(10)
            if len(chunk) >= 1024**2:
                yield chunk
                chunk = bytearray()
    if chunk:
        yield chunk


def summary(samples):
    ordered = sorted(samples)
    n = len(ordered)
    return {"n": n, "first": samples[0], "p50": ordered[ceil(.5*n)-1],
            "p95": ordered[ceil(.95*n)-1], "max": ordered[-1], "total": sum(ordered),
            "rate": n / sum(ordered)}


def measure(database, catalog, count, windows, signatures, failed):
    metrics = {}
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        repo = api.repository

        def build():
            require(refresh_history(repo, api.uow, UUID(SOURCE), OperationBudget(720)) == 256,
                    "history rebuild")
        write_sample(database, "build", count, build)
        with api.uow.read_snapshot():
            require(repo._summary_visible(UUID(SOURCE), REFERENCE, OperationBudget(10)), "summary proof")
        try:
            series(database, catalog, UUID(SOURCE), ANCHOR, 900, count, REFERENCE, repeats=1)
        except (DBAPIError, DomainError, EventTimeBudgetError) as error:
            failed.append((count, "SQL sample", type(error).__name__))
            print("scale failure", failed[-1], flush=True)
        snapshots = AggregateSnapshotService(repo, api.uow, catalog, api.budget_limits)
        # Match the cutoff for the independent read-only diagnostic only.
        repo.now = lambda: REFERENCE
        for name in ("3A", "3B"):
            rule = json.loads((HISTORY / f"{name}.preview.json").read_bytes())["aggregate_rule"]
            for category, keys in windows.items():
                samples = []
                for index, expected in keys:
                    start = ANCHOR + index * UNIT
                    begin = perf_counter()
                    candidate = snapshots.build(UUID(SOURCE), rule, start, start + UNIT,
                        900, "initial_history", None, OperationBudget(api.budget_limits.working_timeout_ms / 1000))
                    elapsed = perf_counter() - begin
                    manifest = candidate["manifest"]
                    require(len(manifest) == expected, "membership count")
                    h = sha256()
                    for entry in manifest:
                        h.update(entry["event_id"].bytes)
                        h.update(entry["fingerprint"].encode("ascii"))
                    key = (name, index)
                    signature = h.hexdigest(), candidate["values"]
                    require(signatures.setdefault(key, signature) == signature, "window identity")
                    timing = candidate["timings"]
                    samples.append((index, expected, timing["cohorts"], timing["facts"], elapsed))
                print("scale seconds", count, name, category, json.dumps(samples), flush=True)
                for label, times in (("evidence", [s[2]+s[3] for s in samples]),
                                     ("candidate", [s[4] for s in samples])):
                    stats = summary(times)
                    metrics[name, category, label] = stats["p95"]
                    print("scale summary", count, name, category, label, json.dumps(stats), flush=True)
    for card in preview_pair(database, catalog, suffix=f" {count}"):
        try:
            times = scan_sample(database, catalog, card)
        except (DBAPIError, DomainError, EventTimeBudgetError) as error:
            failed.append((count, card.name, type(error).__name__))
            print("scale failure", failed[-1], flush=True)
            continue
        print("scale pages", count, card.name, json.dumps(summary(times)), flush=True)
        metrics[card.name.split()[0], 500, "page"] = summary(times)["p95"]
    return metrics


def test_scale(isolated_migration_database, capsys):
    with capsys.disabled():
        database = isolated_migration_database[1]
        data, source = validate_history()
        records, deliveries, markers, events, *metadata = data["copies"]
        windows = select_windows(events)
        catalog = PackagedEcsCatalog.load()
        initialize(database, source)
        # Keep the original ancillary evidence fixed. Neither partial size
        # is a usable BGL recovery or a full experiment.
        for item in metadata:
            load_table(database, item)
        previous, signatures, results, failed = 0, {}, {}, []
        for count in SIZES:
            start = perf_counter()
            for item, foreign in ((records, None), (deliveries, records), (markers, events), (events, None)):
                load_table(database, item, chunks=selection(item, previous, count, foreign),
                           expected=count - previous)
            print("scale preparation", previous, count, perf_counter() - start, flush=True)
            if count == N:
                verify_database(database, data, source)
            results[count] = measure(database, catalog, count, windows, signatures, failed)
            previous = count
        for key, actual in results[N].items():
            if key not in results[1_000_000]:
                failed.append((key, "missing baseline"))
                continue
            baseline = results[1_000_000][key]
            if key[-1] == "page":
                limit = .8
                passed = max(baseline, actual) <= limit
            else:
                limit = 1.5 * baseline + .05
                passed = actual <= limit
            print("scale comparison", key, baseline, actual, limit, passed, flush=True)
            if not passed:
                failed.append(key)
        require(not failed, failed)
