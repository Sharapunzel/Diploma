"""Reconstruct only the read side of the two known BGL findings from the verified copy."""

import hashlib
import json
from dataclasses import asdict
from datetime import UTC, datetime
from uuid import UUID, uuid4

from pipeline_history import HISTORY, SOURCE, initialize, load_table, require, validate_history
from pipeline_scale import ANCHOR, UNIT, lines
from sqlalchemy import select, text

from app.aggregation.rules import AggregateRule, compile_rule
from app.detection.contracts import ModelConfig, digest
from app.ecs import PackagedEcsCatalog
from app.models import (
    AggregateClosure,
    AggregateMembership,
    AggregateSchedule,
    Detector,
    Finding,
    User,
)
from app.models.aggregates import Aggregate

# Selected with the same nearest-to-101 rule as investigate(), latest first.
CONTROLS = {
    1603: (
        "3A",
        [97, 11, 4, 0, 0, 3],
        {
            "score": 2.54883126617837,
            "grade": 1,
            "confidence": 0.8396495417418421,
            "ml_input": [0.0018187329405918717, 0.0005370831349864602, 1.5, 0, 0, 1],
            "expected": ["7", "2", "1", "6.5", "0", "0"],
            "expected_origin": "preceding_median",
            "attribution": [
                1.4541414235750774,
                0.46699716350148907,
                0.4650634727231561,
                0.005266573980103677,
                0,
                0.15736263239854395,
            ],
            "attribution_origin": "aws_rcf",
            "explanation_version": 1,
        },
    ),
    14212: (
        "3B",
        [103, 9, 1, 103, 0, 0, 46, 0, 0, 0, 0.44660194174757284, 65],
        {
            "score": 0.9776052873189325,
            "grade": 0.0625,
            "confidence": 1,
            "ml_input": [
                0.0019324037712067366,
                0.0004394316638354212,
                0,
                0.0019513119477778673,
                0,
                0,
                0.0008714597206562757,
                0,
                0,
                0,
                0.446601927280426,
                0.007809639908373356,
            ],
            "expected": [
                "103.0000006593763846944",
                "8.9999999070132615972",
                "1.0",
                "103.0000011634547254305",
                "0.0",
                "0.0",
                "46.0000013548415128245",
                "0.0",
                "0.0",
                "0.0",
                "0.00",
                "64.999999049119652420",
            ],
            "expected_origin": "aws_rcf",
            "attribution": [
                0.0047427264845302875,
                0.0023601409048971717,
                0.02003083365089978,
                0.004678926808972562,
                0.003491199450011121,
                0,
                0.0017472716945723115,
                0,
                0,
                0.0007393771317883725,
                0.9226642171296111,
                0.01715059406364966,
            ],
            "attribution_origin": "aws_rcf",
            "explanation_version": 1,
        },
    ),
}


def fingerprint(ids):
    return hashlib.sha256(b"".join(x.bytes for x in ids)).hexdigest()


def load(database, env):
    manifest, source = validate_history()
    initialize(database, source, managed=env)
    parsed = manifest["copies"][3]
    schema = parsed["columns"]
    require(schema[-3] == "event_time_utc", "time column")
    origin = ANCHOR.replace(tzinfo=None)
    records, ids, rows = set(), set(), []
    for line in lines(parsed):
        stamp = datetime.fromisoformat(line.rsplit(b"\t", 3)[1].decode("ascii"))
        if (stamp - origin) // UNIT in CONTROLS:
            fields = line.split(b"\t")
            records.add(fields[schema.index("processed_record_id")])
            ids.add(fields[schema.index("id")])
            rows.append(line + b"\n")
    require(len(records) == len(ids) == len(rows) == 200, "two distinct control memberships")
    for item, field, selected in zip(
        manifest["copies"][:3],
        ("id", "processed_record_id", "event_id"),
        (records, records, ids),
        strict=True,
    ):
        index = item["columns"].index(field)
        chunks = (
            line + b"\n" for line in lines(item) if line.split(b"\t", index + 1)[index] in selected
        )
        load_table(database, item, chunks=chunks, expected=200)
    load_table(database, parsed, chunks=rows, expected=200)


def seed(session, username, reference, membership):
    source = UUID(SOURCE)
    actor = session.scalar(select(User.id).where(User.username == username))
    require(actor and set(reference) == set(CONTROLS), "control grid")
    cases = []
    for k, (name, values, result) in CONTROLS.items():
        expected_digest, features = reference[k]
        require(features[: len(values)] == values and result["grade"] > 0, "control inputs")
        preview = json.loads((HISTORY / (name + ".preview.json")).read_bytes())
        rule = preview["aggregate_rule"]
        rule_hash = compile_rule(
            AggregateRule.model_validate(rule), PackagedEcsCatalog.load()
        ).sha256
        keys = [f["key"] for f in rule["features"]]
        names = [f["name"] for f in rule["features"]]
        config = asdict(ModelConfig(dimensions=len(keys)))
        start, end = ANCHOR + k * UNIT, ANCHOR + (k + 1) * UNIT
        origin = datetime.now(UTC)
        schedule, aggregate, detector, point, finding = [uuid4() for _ in range(5)]
        session.add(
            AggregateSchedule(
                id=schedule,
                source_identity=source,
                anchor_utc=ANCHOR,
                duration_seconds=900,
                semantic_basis="event_time",
                paused=True,
            )
        )
        session.flush()
        session.add(
            Aggregate(
                id=aggregate,
                schedule_id=schedule,
                name=name,
                source_identity=source,
                source_name="BGL",
                source_type="kafka",
                rule=rule,
                rule_hash=rule_hash,
                original_boundary=ANCHOR.isoformat(),
                timezone="UTC",
                created_at=origin,
                created_by=actor,
                state="archived",
                request_key=str(aggregate),
                request_hash=digest(rule),
                semantic_basis="event_time",
                execution_mode="current",
            )
        )
        session.flush()
        session.add(
            Detector(
                id=detector,
                aggregate_id=aggregate,
                name=name,
                created_by=actor,
                created_at=origin,
                updated_at=origin,
                config=config,
                config_hash=digest(config),
                feature_keys=keys,
                feature_names=names,
                rule_hash=rule_hash,
                state="stopped",
                execution_state="stopped",
                step_seconds=900,
            )
        )
        session.add(
            AggregateClosure(
                origin_point_id=point,
                aggregate_id=aggregate,
                schedule_id=schedule,
                source_identity=source,
                window_index=k,
                start_utc=start,
                end_utc=end,
                time_basis="event_time",
                origin="initial_history",
                snapshot_reference_at=origin,
                closed_at=origin,
                close_not_before_at=end,
                payload_state="cleared",
                point_kind="working",
                cleared_at=origin,
                clear_reason="manual",
            )
        )
        session.flush()
        rows = session.execute(
            text("""
            SELECT id,event_time_utc AT TIME ZONE 'UTC',
                encode(sha256(convert_to(jsonb_build_array(ecs_data,normalization_diagnostics)::text,'UTF8')),'hex')
            FROM logs.parsed_logs WHERE source_identity=:source AND event_time_utc>=:start AND event_time_utc<:end
            ORDER BY event_time_utc DESC,id DESC"""),
            {
                "source": source,
                "start": start.replace(tzinfo=None),
                "end": end.replace(tzinfo=None),
            },
        ).all()
        require(len(rows) == values[0], "control size")
        for identity, at, signature in rows:
            session.add(
                AggregateMembership(
                    closure_id=point, event_id=identity, event_time=at, fingerprint=signature
                )
            )
        session.flush()
        require(
            session.execute(text(membership), {"agg": aggregate}).one()
            == (k, expected_digest, len(rows)),
            "saved participant fingerprint",
        )
        data = dict(
            result,
            start=start.isoformat(),
            end=end.isoformat(),
            detector_name=name,
            aggregate_name=name,
            source_id=SOURCE,
            source_name="BGL",
            feature_keys=keys,
            feature_names=names,
            rule_hash=rule_hash,
            origin="initial_history",
            origin_point_id=str(point),
            window_index=k,
            zeroed_features=[],
            event_range_reason=None,
            exact_values=[str(x) for x in values],
            event_count=len(rows),
            event_time_min=rows[-1][1].isoformat(),
            event_time_max=rows[0][1].isoformat(),
            time_basis="event_time",
            accelerated_used=False,
            aggregation_started_at=origin.isoformat(),
            aggregation_completed_at=origin.isoformat(),
            evaluation_started_at=origin.isoformat(),
            evaluation_completed_at=origin.isoformat(),
            aggregate_rule=rule,
            model_config=config,
            quality={"completeness": "interrupted", "reason": "known_source_or_processing_stop"},
        )
        session.add(
            Finding(
                id=finding,
                detector_id=detector,
                working_point_id=point,
                created_at=origin,
                late=False,
                data=data,
            )
        )
        case = {
            "id": str(finding),
            "name": name,
            "source": SOURCE,
            "detector": str(detector),
            "filtered": True,
            "start": start.isoformat(),
            "stop": end.isoformat(),
            "total": 1,
            "count": len(rows),
            "events": len(rows),
            "repeat": 1,
            "verifyOrder": True,
        }
        cases.append((case, [row[0] for row in rows], expected_digest))
    return cases
