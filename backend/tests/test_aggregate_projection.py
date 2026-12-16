"""Agreement of compact diagnostic, short and resumable event-time calculations."""

from datetime import UTC, datetime, timedelta
from time import perf_counter
from uuid import UUID, uuid4

import pytest
from sqlalchemy import func, select, text
from test_event_time_pipeline import context, migrated, write_event

from app.aggregate_composition import build_aggregate_service
from app.models import (
    AggregateClosure,
    AggregateMembership,
    AggregateRun,
    AggregateRunEvent,
    AggregateSchedule,
    EntityAggregatePoint,
    ParsedLog,
    WorkingWindowPoint,
)
from app.repositories.sqlalchemy import aggregate_runs as queries
from app.schemas.aggregates import AggregatePreviewRequest, CreateAggregateRequest
from app.services.implementations import aggregate_runs

__all__ = ["context", "migrated"]


def feature(op, field=None, **extra):
    return {"key": op, "name": op, "op": op, **({"field": field} if field else {}), **extra}


def request(source, start, rule, entity=False):
    return AggregatePreviewRequest(source_id=source, kind="entity" if entity else "general",
        entity_field="user.name" if entity else None, time_basis="event_time",
        aggregate_rule=rule, schedule={"boundary": start - timedelta(minutes=1),
            "timezone": "UTC", "duration_seconds": 60}, window_start_utc=start)


def trial(api, body, actor):
    identity = api.start_preview(body, actor)["id"]
    began = perf_counter()
    assert api.advance_preview(identity)["state"] == "progress"
    elapsed = perf_counter() - began
    run = api.repository.run(identity)
    assert run.proof and not run.result
    size = run.storage_bytes
    for _ in range(18):
        api.advance_preview(identity)
        status = api.preview_status(identity, actor)
        assert not status["error"]
        if status["state"] == "complete":
            return identity, status["result"], size, elapsed
    pytest.fail("No complete preview")


def rows(session, identity):
    return {row.event_id: (row.ecs_data, row.fingerprint) for row in session.scalars(
        select(AggregateRunEvent).where(AggregateRunEvent.run_id == identity))}


def fingerprints(session, source):
    return dict(session.execute(text("""
        SELECT id, encode(sha256(convert_to(jsonb_build_array(ecs_data, normalization_diagnostics)::text,
                                              'UTF8')), 'hex')
        FROM logs.parsed_logs WHERE source_identity=:source
    """), {"source": source}).all())


def publish(api, body, actor, identity, result):
    now = api.repository.now
    api.repository.now = lambda: body.window_start_utc + timedelta(seconds=1)
    try:
        card = api.create(CreateAggregateRequest(**body.model_dump(), name=uuid4().hex,
            preview_id=identity, rule_hash=result.rule_hash), actor, uuid4().hex)
        api.aggregate_command(card.id, actor, str(uuid4()), "start")
    finally:
        api.repository.now = now
    assert card.next_index == 1
    for _ in range(20):
        outcome = api.advance(card.id)
        if outcome["state"] == "closed":
            break
    assert outcome["calculation_status"] == "computed"
    session = api.repository.session
    point = session.get(WorkingWindowPoint, outcome["point_id"])
    assert session.scalar(select(func.count()).select_from(AggregateClosure).where(
        AggregateClosure.schedule_id == card.schedule_id)) == 1
    assert session.get(AggregateSchedule, card.schedule_id).next_index == 2
    private = session.get(AggregateRun, UUID(outcome["execution"]["attempt_id"]))
    return point, private


@pytest.mark.parametrize("entity", [False, True])
@pytest.mark.parametrize(("count", "excluded"), [(0, False), (1, False), (4, True), (4, False)])
def test_small_windows_match_short_path_and_background_input(context, monkeypatch, entity, count, excluded):
    database, catalog, source, _ = context
    start = datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=5)
    # A field in a distinct window permits grouping even with no events.
    write_event(context, (start - timedelta(minutes=2)).isoformat(), offset=100, ecs={"user": {"name": "old"}})
    ids = {}
    for i, value in enumerate([1, 1, 3, 7][:count]):
        item = {"user": {"name": str(i % 2)}, "event": {"outcome": "success", "original": "private"}}
        key = write_event(context, (start + timedelta(seconds=i)).isoformat(), offset=i, value=value, ecs=item)
        ids[key] = {"network": {"bytes": value}, **({"user": item["user"]} if entity else {}),
                    **({"event": {"outcome": "success"}} if excluded else {})}
    rule = {"features": [feature("count"), feature("sum", "network.bytes")]}
    if excluded:
        rule["where"] = {"field": "event.outcome", "op": "eq", "value": "failure"}
    body = request(source, start, rule, entity)
    actor = uuid4()
    expected = 0 if excluded else count
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        hashes = fingerprints(session, source)
        for staged in (False, True):
            with monkeypatch.context() as patch:
                patch.setattr(aggregate_runs, "FIRST_PAGE", 1)
                identity, result, _, _ = trial(api, body, actor)
                assert rows(session, identity) == {key: (doc, hashes[key]) for key, doc in ids.items()}
                assert result.observed_rows == count and result.event_count == expected
                if entity:
                    assert result.entity_total == min(expected, 2) and result.excluded_values == {}
                else:
                    assert [f.value for f in result.features] == [expected, {0: None, 1: 1, 4: 12}[expected]]
                if staged and count < 2:
                    patch.setattr(api.repository, "needs_workspace", lambda *_: True)
                elif not staged:
                    patch.setattr(aggregate_runs, "FIRST_PAGE", 8192)
                point, run = publish(api, body, actor, identity, result)
                assert (run is not None) == staged
                if run:
                    assert rows(session, run.id) == rows(session, identity)
                assert dict(session.execute(select(AggregateMembership.event_id, AggregateMembership.fingerprint)
                    .where(AggregateMembership.closure_id == point.id)).all()) == {key: hashes[key] for key in ids}
                assert point.event_count == expected
                assert point.event_time_min == result.event_time_min == (start if expected else None)
                assert point.event_time_max == result.event_time_max == (
                    start + timedelta(seconds=expected - 1) if expected else None)
                if entity:
                    groups = list(session.scalars(select(EntityAggregatePoint).where(
                        EntityAggregatePoint.closure_id == point.id)))
                    assert len(groups) == result.entity_total
                    assert point.evidence_refs["entity_exclusions"] == result.excluded_values
                    assert sorted(g.features[1]["value"] for g in groups) == {0: [], 1: [1], 4: [4, 8]}[expected]
                else:
                    assert point.features == [f.model_dump() for f in result.features]
                    assert point.features[1]["reason"] == (None if expected else "no_values")


def test_exact_statistics_across_prefixes_and_entity_groups(context, monkeypatch):
    database, catalog, source, _ = context
    start = datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=4)
    for i, value in enumerate([1, 3, 1, 7]):
        write_event(context, (start + timedelta(seconds=i)).isoformat(), offset=i, value=value,
                    ecs={"user": {"name": str(i % 2)}})
    ops = ("count", "distinct_count", "sum", "avg", "min", "max", "range", "variance", "stddev",
           "median", "percentile", "mode_count", "mode_share")
    rule = {"features": [feature(op, None if op == "count" else "network.bytes",
        **({"percentile": .75} if op == "percentile" else {})) for op in ops]}
    monkeypatch.setattr(aggregate_runs, "FIRST_PAGE", 2)
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        for entity in (False, True):
            actor, body = uuid4(), request(source, start, rule, entity)
            identity, result, _, _ = trial(api, body, actor)
            point, run = publish(api, body, actor, identity, result)
            assert run.position == run.prepared == 4
            if entity:
                groups = list(session.scalars(select(EntityAggregatePoint).where(
                    EntityAggregatePoint.closure_id == point.id).order_by(EntityAggregatePoint.value_json)))
                assert len(groups) == 2
                checks = [(groups[0], [2, 1, 2, 1, 1, 1, 0, 0, 0, 1, 1, 2, 1]),
                          (groups[1], [2, 2, 10, 5, 3, 7, 4, 4, 2, 5, 6, 1, .5])]
            else:
                checks = [(point, [4, 3, 12, 3, 1, 7, 6, 6, 6**.5, 2, 4, 2, .5])]
            for item, expected in checks:
                assert [v["key"] for v in item.features] == list(ops)
                assert [v["value"] for v in item.features] == pytest.approx(expected)
                assert all((v["valid_count"], v["invalid_count"], v["reason"]) ==
                           (item.event_count, 0, None) for v in item.features)


def test_condition_only_grouping_missing_null_and_formula_inputs(context, monkeypatch):
    database, catalog, source, _ = context
    start = datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=4)
    expected = {}
    flag = "process.entry_leader.same_as_process"
    for i, value in enumerate([2**60+1, 2, None, "bad"]):
        event = {"category": ["authentication", "web"], "action": "a" if i < 2 else "b"}
        extras = {"event": {**event, "original": "omit"}, "user": {"name": "a" if i < 3 else None} if i else {}}
        selected = {"event": event, "network": {"bytes": value}}
        if i < 3:
            selected["process"] = extras["process"] = {"entry_leader": {"same_as_process": [True, False, None][i]}}
        key = write_event(context, start.isoformat(), offset=i, value=value, ecs=extras)
        expected[key] = selected
    monkeypatch.setattr(aggregate_runs, "FIRST_PAGE", 1)
    local = {"op": "eq", "field": "event.action", "value": "a"}
    rule = {"where": {"op": "all", "args": [
                {"op": "has_any", "field": "event.category", "value": ["web"]},
                {"op": "exists", "field": "event.action"}]},
            "auxiliary": [{"key": "accepted", "name": "Accepted", "op": "count", "where": local}],
            "features": [feature(op, flag) for op in ("present_count", "missing_count", "true_count", "false_count")]
                + [feature("sum", "network.bytes"),
                   feature("formula", expr={"op": "add", "args": [{"ref": "accepted"},
                       {"aggregate": {"op": "count", "where": local}}]}),
                   feature("derive", expr={"op": "divide", "args": [{"ref": "accepted"}, {"value": 0}]})]}
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        actor = uuid4()
        identity, result, _, _ = trial(api, request(source, start, rule), actor)
        actual = {k: v[0] for k, v in rows(session, identity).items()}
        assert actual == expected
        assert [(f.value, f.valid_count, f.invalid_count, f.reason) for f in result.features] == [
            (2, 2, 0, None), (2, 2, 0, None), (1, 1, 0, None), (1, 1, 0, None),
            (None, 2, 1, "invalid_input_type"), (4, 1, 0, None), (None, 0, 1, "division_by_zero")]
        body = request(source, start, {"features": [feature("count", where=local)]})
        identity, result, _, _ = trial(api, body, actor)
        assert result.features[0].value == result.features[0].valid_count == 2
        assert all(doc == {"event": {"action": expected[k]["event"]["action"]}}
                   for k, (doc, _) in rows(session, identity).items())
        body = request(source, start, {"features": [feature("count")]}, True)
        identity, result, _, _ = trial(api, body, actor)
        assert result.entity_total == 1 and result.entities[0].event_count == 2
        assert result.excluded_values == {"missing": 1, "null": 1}
        assert sorted(len(doc) for doc, _ in rows(session, identity).values()) == [0, 1, 1, 1]


def test_projection_transfer_bytes_before_groups_and_full_fingerprints(context, monkeypatch, capsys):
    database, catalog, source, _ = context
    start = datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=4)
    count = 64
    for i in range(count):
        write_event(context, start.isoformat(), offset=i, value=i,
            ecs={"user": {"name": str(i % 2)}, "event": {"original": "x"*50000, "outcome": "failure"}})
    actor = uuid4()
    with database.session_factory() as session:
        api = build_aggregate_service(session, catalog)
        source_size = session.scalar(text(
            "SELECT sum(octet_length(ecs_data::text)) FROM logs.parsed_logs WHERE source_identity=:source"),
            {"source": source})
        hashes = fingerprints(session, source)
        compact = []
        for entity in (False, True):
            rule = {"features": [feature("count")]}
            if entity:
                rule = {"where": {"op": "eq", "field": "event.outcome", "value": "failure"},
                        "features": [feature("sum", "network.bytes"), feature("max", "network.bytes")]}
            body = request(source, start, rule, entity)
            with monkeypatch.context() as patch:
                patch.setattr(queries, "_projection", lambda data, paths: data)
                full_id, full, before, full_time = trial(api, body, actor)
            identity, reduced, after, reduced_time = trial(api, body, actor)
            compact.append((body, identity, after))
            assert full.event_count == reduced.event_count == count
            assert after < before / 100
            assert full.features == reduced.features
            if entity:
                assert full.entities == reduced.entities and reduced.entity_total == 2
                for entry in reduced.entities:
                    values = []
                    for run in (identity, full_id):
                        selected = api.preview_status(run, actor, key=entry.entity_key)["result"].selected_entity
                        values.append([f.value for f in selected.features])
                    assert values[0] == values[1] and values[0] in ([992, 62], [1024, 63])
            else:
                assert reduced.features[0].value == count
            for event_id, (doc, digest) in rows(session, identity).items():
                assert digest == hashes[event_id]
                if entity:
                    value = doc["network"]["bytes"]
                    assert doc == {"network": {"bytes": value}, "event": {"outcome": "failure"},
                                   "user": {"name": str(value % 2)}}
                else:
                    assert doc == {}
            with capsys.disabled():
                print(f"projection entity={entity} n={count} source={source_size} full={before} "
                      f"compact={after} full_s={full_time:.4f} compact_s={reduced_time:.4f}", flush=True)

        for event in session.scalars(select(ParsedLog).where(ParsedLog.source_identity == source)):
            event.ecs_data = {**event.ecs_data, "event": {**event.ecs_data["event"], "original": "z"*60000}}
        session.commit()
        changed = fingerprints(session, source)
        assert all(changed[k] != digest for k, digest in hashes.items())
        for body, previous, size in compact:
            identity, _, new_size, _ = trial(api, body, actor)
            assert new_size == size
            assert rows(session, identity) == {k: (doc, changed[k]) for k, (doc, _) in rows(session, previous).items()}
