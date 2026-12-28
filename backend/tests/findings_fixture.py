"""Synthetic read-side data for PostgreSQL and browser tests."""

import json
import os
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session

from app.core.security import hash_password
from app.db import Database
from app.detection.contracts import ModelConfig, digest
from app.models import (
    AggregateSchedule,
    KafkaConnection,
    ParsedLog,
    ProcessedKafkaRecord,
    Source,
    User,
)
from app.models.aggregate_history import (
    AggregateClosure,
    AggregateLateEvent,
    AggregateMembership,
    AggregateSnapshot,
)
from app.models.aggregates import Aggregate
from app.models.detectors import Detector, DetectorOutcome, Finding
from app.repositories.sqlalchemy.processing import SqlAlchemyProcessingRepository

ADMIN = UUID("00000000-0000-4000-8000-000000000001")
GUEST = UUID("00000000-0000-4000-8000-000000000002")
SOURCE_NAME = "zz-findings-original"
DETECTOR_NAME = "Сохранённый детектор"


def _browser_count_rule(keys, names):
    return {"features": [{"key": key, "name": name, "op": "count"}
                         for key, name in zip(keys, names, strict=True)]}


def seed_findings(session: Session, actor: UUID, *, extra_sources: int = 0, browser: bool = False,
                  anchor: datetime | None = None, allow_points: bool = False):
    now = datetime.now(UTC)
    anchor = anchor or (now - timedelta(minutes=10)).replace(second=0, microsecond=0)
    lower = anchor + timedelta(microseconds=123456)
    upper = lower + timedelta(seconds=1)
    source, connection, schedule, aggregate = (uuid4() for _ in range(4))
    detector_ids = [uuid4(), uuid4()]
    detector_names = [f"Текущий детектор {index}" for index in range(len(detector_ids))]
    model_config = asdict(ModelConfig(dimensions=3))
    feature_keys, feature_names = ["a", "b", "c"], ["А", "Б", "В"]
    rule = _browser_count_rule(feature_keys, feature_names) if browser else {"private": True}
    rule_hash = digest(rule) if browser else "a" * 64

    session.add(
        KafkaConnection(id=connection, name="findings-test", bootstrap_servers=["127.0.0.1:1"])
    )
    session.flush()
    session.add(
        Source(
            id=source,
            connection_id=connection,
            name=SOURCE_NAME,
            topic_name="findings-test",
            kafka_topic_identity=str(source),
        )
    )
    for index in range(extra_sources):
        session.add(
            Source(
                connection_id=connection,
                name=f"0-findings-decoy-{index:02}",
                topic_name=f"findings-decoy-{index:02}",
            )
        )
    session.add(
        AggregateSchedule(
            id=schedule,
            source_identity=source,
            anchor_utc=anchor,
            duration_seconds=60,
            semantic_basis="event_time",
            paused=not allow_points,
        )
    )
    session.flush()
    session.add(
        Aggregate(
            id=aggregate,
            schedule_id=schedule,
            name="Текущее имя агрегата",
            source_identity=source,
            source_name=SOURCE_NAME,
            source_type="kafka",
            rule=rule,
            rule_hash=rule_hash,
            original_boundary=anchor.isoformat(),
            timezone="UTC",
            created_at=anchor,
            created_by=actor,
            state="active" if allow_points else "archived",
            request_key=str(aggregate),
            request_hash="a" * 64,
            semantic_basis="event_time",
            execution_mode="current",
        )
    )
    session.flush()
    session.add_all(
        Detector(
            id=identity,
            aggregate_id=aggregate,
            name=detector_names[index],
            created_by=actor,
            created_at=anchor,
            updated_at=now,
            config=model_config,
            config_hash=digest(model_config),
            feature_keys=feature_keys,
            feature_names=feature_names,
            rule_hash=rule_hash,
            state="stopped",
            execution_state="stopped",
            step_seconds=60,
            checkpoint={"private": True},
        )
        for index, identity in enumerate(detector_ids)
    )
    session.flush()

    saved = {}
    cases = [
        ("older", -1, 1, 0.3, 0.9),
        ("primary", 0, 0, 0.8, 0.9),
        ("single", 0, 0, 0.8, 0.7),
        ("legacy", 60, 1, 0.4, 0.6),
        ("after", 120, 1, 0.6, 0.8),
        ("max", 180, 0, 0.9, 0.9),
    ]
    if extra_sources:
        cases.extend(
            (f"week-{index}", -days * 86400 + index * 60, index % 2, 0.5, 0.8)
            for index, days in enumerate((6, 5, 5, 3, 3, 3, 1, 1))
        )
    closures = {}
    for index, (key, start_delta, detector, grade, confidence) in enumerate(cases):
        start = anchor + timedelta(seconds=start_delta)
        end = start + timedelta(seconds=60)
        point, finding = uuid4(), uuid4()
        closures[key] = point
        time_basis = "availability_at" if key == "legacy" else "event_time"
        session.add(
            AggregateClosure(
                origin_point_id=point,
                aggregate_id=aggregate,
                schedule_id=schedule,
                source_identity=source,
                window_index=index,
                start_utc=start,
                end_utc=end,
                time_basis=time_basis,
                origin="online",
                snapshot_reference_at=end,
                closed_at=end,
                close_not_before_at=end,
                payload_state="cleared",
                point_kind="working",
                cleared_at=now,
                clear_reason="manual",
            )
        )
        session.flush()
        snapshot = {
            "start": start.isoformat(),
            "end": end.isoformat(),
            "detector_name": DETECTOR_NAME,
            "grade": grade,
            "confidence": confidence,
            "aggregate_name": "Сохранённый агрегат",
            "source_id": str(source),
            "source_name": SOURCE_NAME,
            "feature_keys": ["a", "b", "c"],
            "exact_values": ["1152921504606846977", "0.000000000000000001", "0.003"],
            "expected": ["1152921504606846976.75", "0.1", "0.004"],
            "expected_origin": "aws_rcf",
            "feature_names": ["Счётчик", "Плотность", "Без вклада"],
            "attribution": [3, 1, 0],
            "event_count": 2,
            "event_time_min": lower.isoformat(),
            "event_time_max": upper.isoformat(),
            "time_basis": time_basis,
            "accelerated_used": key == "primary",
            "aggregation_started_at": end.isoformat(),
            "aggregation_completed_at": end.isoformat(),
            "evaluation_started_at": end.isoformat(),
            "evaluation_completed_at": end.isoformat(),
            "model_config": {"private": True},
            "aggregate_rule": {"private": True},
            "checkpoint": {"private": True},
            "quality": {"snapshot": {"private": True}},
        }
        if key == "primary":
            snapshot["aggregate_rule"] = {
                **_browser_count_rule(feature_keys, feature_names),
                "where": {"op": "eq", "field": "event.outcome", "value": "failure"},
            }
        if key == "legacy":
            for field in (
                "time_basis",
                "event_time_min",
                "event_time_max",
                "event_count",
                "evaluation_started_at",
                "attribution",
                "expected_origin",
            ):
                del snapshot[field]
            snapshot["expected"] = ["1"]
        elif key == "single":
            snapshot.update(event_count=1, event_time_max=lower.isoformat())
        elif key == "max":
            snapshot.update(event_time_max=datetime.max.replace(tzinfo=UTC).isoformat())
        elif key.startswith("week-"):
            snapshot.update(event_count=0, event_time_min=None, event_time_max=None)
        session.add(
            Finding(
                id=finding,
                detector_id=detector_ids[detector],
                working_point_id=point,
                created_at=now,
                late=key == "primary",
                data=snapshot,
            )
        )
        saved[key] = str(finding)

    events = (
        (lower.isoformat(), "findings-min", []),
        (
            (upper + timedelta(seconds=30)).replace(tzinfo=None).isoformat() + "+00:00:30",
            "findings-max",
            [],
        ),
        (
            (lower + timedelta(microseconds=1)).isoformat(),
            "findings-late",
            [{"code": "event_time_fallback"}],
        ),
        ((lower + timedelta(milliseconds=500)).isoformat(), "findings-filtered", []),
        ((upper + timedelta(microseconds=1)).isoformat(), "findings-outside", []),
    )
    writer = SqlAlchemyProcessingRepository(session)
    for index, (event_time, message, diagnostics) in enumerate(events):
        record = ProcessedKafkaRecord(
            id=uuid4(),
            connection_id=connection,
            connection_identity=connection,
            source_id=source,
            kafka_topic_identity=str(source),
            kafka_topic="findings-test",
            kafka_partition=0,
            kafka_offset=index,
            result_status="complete",
            backend_received_at=now,
            backend_processed_at=now,
        )
        event_id = uuid4()
        written = writer.store_event(
            record,
            ParsedLog(
                id=event_id,
                source_id=source,
                connection_id=connection,
                normalizer_name="findings-test",
                normalizer_version=1,
                source_name=SOURCE_NAME,
                connection_name="findings-test",
                kafka_topic="findings-test",
                kafka_partition=0,
                kafka_offset=index,
                deduplication_key=f"{source}:{index}",
                fluent_bit_collected_at=now,
                backend_received_at=now,
                backend_processed_at=now,
                normalization_diagnostics=diagnostics,
                raw="private raw fixture",
                ecs_data={"@timestamp": event_time, "message": message,
                          "event": {"outcome": "success" if index == 3 else "failure"}},
            ),
        )
        assert written
        if index < 2 or index == 3:
            session.add(AggregateMembership(closure_id=closures["primary"], event_id=event_id))
        if index == 0:
            session.add(AggregateMembership(closure_id=closures["single"], event_id=event_id))
        if index == 2:
            session.add(AggregateLateEvent(closure_id=closures["primary"], event_id=event_id,
                event_time=datetime.fromisoformat(event_time), detected_at=now, reason="late"))
    return {
        "source": str(source),
        "source_name": SOURCE_NAME,
        "detector_name": DETECTOR_NAME,
        "detectors": [str(identity) for identity in detector_ids],
        "detector_names": detector_names,
        "findings": saved,
        "start": anchor.isoformat(),
        "stop": (anchor + timedelta(seconds=120)).isoformat(),
        "from": lower.isoformat().replace("+00:00", "Z"),
        "to": (upper + timedelta(microseconds=1)).isoformat().replace("+00:00", "Z"),
    }


def seed_activity(session, actor, aggregate_id, *, large=False, close_values=False):
    aggregate = session.get(Aggregate, aggregate_id)
    schedule = session.get(AggregateSchedule, aggregate.schedule_id)
    anchor = schedule.anchor_utc
    unit = timedelta(seconds=schedule.duration_seconds)
    model = asdict(ModelConfig(dimensions=2))
    detector, regular_only = uuid4(), uuid4()
    for identity, name, consumed in (
        (detector, "Архив оценок", 6), (regular_only, "Детектор без находок", 0),
    ):
        session.add(Detector(id=identity, name=name, aggregate_id=aggregate.id, created_by=actor,
            created_at=anchor, updated_at=anchor, config=model, config_hash=digest(model),
            feature_keys=["a", "b"], feature_names=["Число событий", "Размер сообщения"],
            rule_hash=aggregate.rule_hash, step_seconds=schedule.duration_seconds,
            state="ready", execution_state="stopped", checkpoint={"private": True},
            evaluation_start_index=0, consumed_index=consumed, evaluated_index=consumed))
    session.flush()
    for index in range(7):
        left, right = anchor + index * unit, anchor + (index + 1) * unit
        point_id = uuid4()
        cleared = index in (5, 6)
        session.add(AggregateClosure(origin_point_id=point_id, aggregate_id=aggregate.id,
            schedule_id=schedule.id, source_identity=aggregate.source_identity, window_index=index,
            start_utc=left, end_utc=right, origin="initial_history", time_basis="event_time",
            snapshot_reference_at=right, closed_at=right, close_not_before_at=right,
            payload_state="cleared" if cleared else "present", point_kind="working"))
        session.flush()
        if index == 4:
            session.add(AggregateSnapshot(closure_id=point_id, metadata_json={
                "membership_count": 0, "received_quality": "complete"}))
        grade = 0.75 if index in (2, 6) else 0
        confidence = 0.83 if grade else 0.61
        before = [2**60 + 1, 2**60 + 2] if large else [25, 33]
        actual_a = [*before, 45, None, None, 18, 37][index]
        actual_b = [31, 24, 29, 30, 20, 31, 27][index]
        expected = ["30", str(actual_b)] if grade else None
        if close_values and index == 2:
            actual_a = "0.003"
            expected[0] = "0.004"
        skipped = index == 3
        features = [{"key": "a", "value": actual_a, "reason": "division_by_zero" if skipped else
                     "no_values" if index == 4 else None}, {"key": "b", "value": actual_b}]
        payload = {"start": left.isoformat(), "end": right.isoformat(), "secret": "never-public"}
        if cleared:
            payload["compacted"] = True
        else:
            payload.update(features=features, result={"grade": grade, "confidence": confidence,
                "expected": expected, "expected_origin": "aws_rcf" if grade else None, "ml_input": [0, 1]},
                zeroed_features=["a"] if index == 4 else [],
                feature_error={"key": "a", "message": "В формуле произошло деление на ноль."} if skipped else None)
        session.add(DetectorOutcome(id=uuid4(), detector_id=detector, working_point_id=point_id,
            window_index=index, revision=0, kind="skipped" if skipped else "evaluated",
            reason="feature_quality:a" if skipped else None, data=payload))
        if index == 0:
            session.add(DetectorOutcome(id=uuid4(), detector_id=regular_only, working_point_id=point_id,
                window_index=index, revision=0, kind="evaluated", reason=None, data=payload))
        if grade:
            session.add(Finding(id=uuid4(), detector_id=detector, working_point_id=point_id,
                created_at=right, data={**payload, "grade": grade, "confidence": confidence,
                    "time_basis": "event_time", "detector_name": "Архив оценок",
                    "feature_keys": ["a", "b"], "feature_names": ["Число событий", "Размер сообщения"],
                    "exact_values": [str(actual_a), str(actual_b)], "expected": expected,
                    "expected_origin": "aws_rcf", "attribution": [3, 1]}))
    left, right = anchor + 7 * unit, anchor + 10 * unit
    session.add(DetectorOutcome(id=uuid4(), detector_id=detector, working_point_id=None,
        window_index=9, revision=0, kind="skipped", reason="intentional_archive",
        data={"first_index": 7, "start": left.isoformat(), "end": right.isoformat()}))
    return {"detector": str(detector), "regular_only": str(regular_only),
            "start": anchor.isoformat(), "stop": (anchor + 7 * unit).isoformat()}


def browser_activity(session, actor, source_id):
    source = UUID(source_id)
    anchor = (datetime.now(UTC) - timedelta(days=14)).replace(second=0, microsecond=0)
    schedule, identity = uuid4(), uuid4()
    rule = _browser_count_rule(["a", "b"], ["Число событий", "Размер сообщения"])
    session.add(AggregateSchedule(id=schedule, source_identity=source, anchor_utc=anchor,
        duration_seconds=600, next_index=10, semantic_basis="event_time", paused=True))
    session.flush()
    session.add(Aggregate(id=identity, schedule_id=schedule, name="Архив графика",
        source_identity=source, source_name=SOURCE_NAME, source_type="kafka", rule=rule,
        rule_hash=digest(rule), original_boundary=anchor.isoformat(), timezone="UTC", created_at=anchor,
        created_by=actor, request_key=str(identity), request_hash="b" * 64, state="archived",
        semantic_basis="event_time", execution_mode="current"))
    session.flush()
    return seed_activity(session, actor, identity, close_values=True)



def browser_series(session, actor, source_id, *, missing_weight=None):
    """Two typed values, 320 closed minutes and a shared pair across findings pages."""
    from app.aggregation.entities import entity_key
    from app.models import AggregateEntity, EntityAggregatePoint, WorkingWindowPoint

    source = UUID(source_id)
    anchor = (datetime.now(UTC) - timedelta(days=9)).replace(second=0, microsecond=0)
    schedule, aggregate, detector = uuid4(), uuid4(), uuid4()
    rule = _browser_count_rule(["count", "errors"], ["Входы", "Ошибки"])
    rule["features"][1]["where"] = {"field": "event.outcome", "op": "eq", "value": "failure"}
    session.add(AggregateSchedule(id=schedule, source_identity=source, anchor_utc=anchor,
        duration_seconds=60, next_index=320, semantic_basis="event_time", paused=False))
    session.flush()
    session.add(Aggregate(id=aggregate, schedule_id=schedule, name="Активность по пути",
        kind="entity", entity_field="file.path", source_identity=source, source_name=SOURCE_NAME,
        source_type="kafka", rule=rule, rule_hash=digest(rule), original_boundary=anchor.isoformat(),
        timezone="UTC", created_at=anchor, created_by=actor, request_key=str(aggregate),
        request_hash=digest(str(aggregate)), state="active", semantic_basis="event_time",
        execution_mode="current"))
    session.flush()
    model = asdict(ModelConfig(dimensions=4))
    coordinates = [f"entity:{role}:{key}" for key in ("count", "errors")
                   for role in ("current", "initial")]
    names = [name + " · " + role for name in ("Входы", "Ошибки")
             for role in ("текущая", "начальная")]
    title = "Активность файлов"
    session.add(Detector(id=detector, name=title, aggregate_id=aggregate, created_by=actor,
        created_at=anchor, updated_at=anchor, config=model, config_hash=digest(model),
        feature_keys=coordinates, feature_names=names, rule_hash=digest(rule), step_seconds=60,
        state="ready", execution_state="stopped", checkpoint={}, kind="entity", history_k=3,
        evaluation_start_index=0, consumed_index=319, evaluated_index=319))
    values = {}
    for value in (r"C:\Logs\daily", r"C:\Logs\rare"):
        raw = json.dumps(value)
        key = entity_key(source, "file.path", "string", raw)
        values[key] = raw
        session.add(AggregateEntity(aggregate_id=aggregate, entity_key=key,
                                    value_type="string", value_json=raw))
    session.flush()
    results, anomalies = [], []
    norm = {"period_start_utc": (anchor - timedelta(minutes=3)).isoformat(),
        "period_end_utc": anchor.isoformat(), "median": ["12", "2"], "mad": ["0", "1"], "scale": ["3", "1.4826"]}
    for index in range(320):
        start = anchor + timedelta(minutes=index)
        end = start + timedelta(minutes=1)
        closure = uuid4()
        session.add(AggregateClosure(origin_point_id=closure, aggregate_id=aggregate,
            schedule_id=schedule, source_identity=source, window_index=index, start_utc=start,
            end_utc=end, origin="online", time_basis="event_time", snapshot_reference_at=end,
            closed_at=end, close_not_before_at=end, payload_state="present", point_kind="entity_window"))
        counts = []
        for pos, (key, raw) in enumerate(values.items()):
            if (pos and index not in (0, 60, 120, 157, 162, 220)) or 158 <= index <= 161:
                continue
            identity = uuid4()
            spike = index in (0, 162, 319)
            grade = 0.81 if spike or index >= 220 else 0
            count = 80 if spike else 12 + index % 5
            counts.append(count)
            features = [{"key": k, "value": v, "valid_count": v, "invalid_count": 0, "reason": None}
                        for k, v in (("count", count), ("errors", index % 3))]
            session.add(EntityAggregatePoint(id=identity, closure_id=closure, aggregate_id=aggregate,
                window_index=index, entity_key=key, value_type="string", value_json=raw,
                event_count=count, event_time_min=start, event_time_max=start, features=features))
            prepared = [str((count - 14) / 3), str((count - 12) / 3), "0.123456", "0.75"]
            data = {"start": start.isoformat(), "end": end.isoformat(), "prepared_input": prepared,
                "original_values": [count, index % 3], "result": {"grade": grade, "confidence": 0.912345,
                "expected": [0] * 4, "expected_origin": "preceding_median"}}
            results.append(DetectorOutcome(id=uuid4(), detector_id=detector, working_point_id=closure,
                entity_point_id=identity, window_index=index, revision=0, kind="evaluated", data=data))
            if grade:
                snapshot = dict(**data, grade=grade, confidence=0.912345, kind="entity",
                    detector_name=title, source_name=SOURCE_NAME, source_id=source_id,
                    aggregate_rule=rule, feature_keys=coordinates, feature_names=names,
                    original_features=features, original_feature_values=[count, index % 3],
                    entity_field="file.path", entity_key=key, entity_value_json=raw,
                    entity_value_type="string", event_count=count, initial_norm=norm,
                    current_norm_before={**norm, "median": ["14", "1.25"]},
                    coordinate_attribution=[{"key": k, "value": w} for k, w in
                        zip(coordinates, [75, 20, 5, 0], strict=True)],
                    expected_model_coordinates=[{"key": k, "value": 0, "origin": "preceding_median"}
                        for k in coordinates])
                anomalies.append(Finding(id=uuid4(), detector_id=detector, working_point_id=closure,
                    entity_point_id=identity, created_at=end, data=snapshot))
        session.add(WorkingWindowPoint(id=closure, schedule_id=schedule, window_index=index,
            start_utc=start, end_utc=end, scheduled_at=end, actual_started_at=end,
            actual_completed_at=end, event_count=sum(counts), event_time_min=start if counts else None,
            event_time_max=start if counts else None,
            completeness="interrupted" if index == 159 else "complete",
            completeness_reason="known_source_or_processing_stop" if index == 159 else "received_event_snapshot",
            evidence_refs={}, time_basis="event_time",
            features=[]))
    session.flush()
    if missing_weight:
        last = anomalies[-1].data
        last["coordinate_attribution"][1]["value"] = None
        last["attribution_unavailable"] = [dict(missing_weight, key=coordinates[1])]
        last["ml_input"] = last["prepared_input"]
    session.add_all(results + anomalies)
    session.flush()
    session.get(AggregateSchedule, schedule).paused = True
    return {"detector": str(detector), "aggregate": str(aggregate), "start": anchor.isoformat(),
                "stop": end.isoformat(), "target": str(anomalies[-1].id), "key": next(iter(values)),
                "total": len(anomalies)}


def main():
    from app.config import settings

    if make_url(settings.database_url).database != "diploma_test":
        raise RuntimeError("Findings browser fixtures require the isolated profile database")
    database = Database(settings.database_url)
    try:
        with database.session_factory.begin() as session:
            actor = session.scalar(
                select(User.id).where(User.username == os.environ["BROWSER_USERNAME"])
            )
            if actor is None:
                raise RuntimeError("Missing browser admin")
            guest = "findings-browser-guest"
            session.add(
                User(
                    username=guest,
                    display_name="Findings guest",
                    role_id=GUEST,
                    password_hash=hash_password(os.environ["BROWSER_PASSWORD"]),
                )
            )
            config = seed_findings(session, actor, extra_sources=51, browser=True)
            config["series"] = browser_series(session, actor, config["source"])
            config["activity"] = browser_activity(session, actor, config["source"])
        print(json.dumps({**config, "guest": guest}))
    finally:
        database.dispose()


if __name__ == "__main__":
    main()
