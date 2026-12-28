"""Read-side only. No detector timing or ingestion claims use these events."""

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from findings_fixture import seed_findings
from sqlalchemy import insert, select

from app.models import (
    AggregateClosure,
    AggregateMembership,
    AvailabilityMarker,
    Finding,
    ParsedLog,
    ProcessedKafkaRecord,
    Source,
    User,
)


def seed(session, username):
    now = datetime.now(UTC)
    actor = session.scalar(select(User.id).where(User.username == username))
    db = session.get_bind().url.database or ""
    if not actor or not (db == "diploma_test" or db.startswith("diploma_test_migration_")):
        raise RuntimeError("Isolated profile required")
    # Keep the pre-existing late, filtered and unavailable examples outside
    # the default seven-day view, so its unfiltered total is exactly 1000.
    config = seed_findings(session, actor, browser=True, anchor=now - timedelta(days=10), allow_points=True)
    session.flush()
    source = session.get(Source, UUID(config["source"]))
    source.is_enabled = False
    sample = session.get(Finding, UUID(config["findings"]["primary"]))
    point = session.get(AggregateClosure, sample.working_point_id)
    anchor = (now - timedelta(days=2)).replace(microsecond=0)
    closures, events, records, members, findings = [], [], [], [], []
    for i in range(1000):
        start = anchor + timedelta(minutes=i)
        end = start + timedelta(minutes=1)
        closure = uuid4()
        closures.append(
            {
                "origin_point_id": closure,
                "aggregate_id": point.aggregate_id,
                "schedule_id": point.schedule_id,
                "source_identity": source.id,
                "window_index": i + 100,
                "start_utc": start,
                "end_utc": end,
                "time_basis": "event_time",
                "origin": "online",
                "snapshot_reference_at": end,
                "closed_at": end,
                "close_not_before_at": end,
                "payload_state": "cleared",
                "point_kind": "working",
                "cleared_at": now,
                "clear_reason": "manual",
            }
        )
        n = {998: 10001, 999: 101}.get(i, 1)
        for j in range(n):
            offset = 100 + len(events)
            stamp = start + timedelta(microseconds=j // 2)
            record, identity = uuid4(), uuid4()
            common = {
                "connection_id": source.connection_id,
                "source_id": source.id,
                "kafka_topic": source.topic_name,
                "kafka_partition": 0,
                "kafka_offset": offset,
                "backend_received_at": now,
                "backend_processed_at": now,
            }
            records.append(
                dict(
                    **common,
                    id=record,
                    connection_identity=source.connection_id,
                    kafka_topic_identity=source.kafka_topic_identity,
                    result_status="complete",
                )
            )
            events.append(
                dict(
                    **common,
                    id=identity,
                    source_identity=source.id,
                    normalizer_name="synthetic",
                    normalizer_version=1,
                    source_name=source.name,
                    connection_name="synthetic",
                    deduplication_key=f"{source.id}:{offset}",
                    processed_record_id=record,
                    fluent_bit_collected_at=now,
                    raw="synthetic",
                    ecs_data={
                        "@timestamp": stamp.isoformat(),
                        "message": f"test-{offset}",
                        "event": {"outcome": "failure"},
                    },
                )
            )
            members.append({"closure_id": closure, "event_id": identity, "event_time": stamp})
        data = {
            **sample.data,
            "start": start.isoformat(),
            "end": end.isoformat(),
            "event_count": n,
            "event_time_min": start.isoformat(),
            "event_time_max": stamp.isoformat(),
            "aggregate_rule": {"features": [{"key": "n", "name": "Rows", "op": "count"}]},
            "exact_values": [str(n)],
            "feature_keys": ["n"],
            "feature_names": ["Rows"],
            "expected": ["1"],
            "attribution": [1],
            "accelerated_used": False,
            "aggregation_started_at": end.isoformat(),
            "aggregation_completed_at": end.isoformat(),
            "evaluation_started_at": end.isoformat(),
            "evaluation_completed_at": end.isoformat(),
        }
        findings.append(
            {
                "id": uuid4(),
                "detector_id": sample.detector_id,
                "working_point_id": closure,
                "created_at": end,
                "late": False,
                "data": data,
            }
        )
    session.flush()
    for model, rows in (
        (AggregateClosure, closures),
        (ProcessedKafkaRecord, records),
        (ParsedLog, events),
        (AvailabilityMarker, [
            {"event_id": row["id"], "source_identity": source.id, "kind": "event"} for row in events
        ]),
        (AggregateMembership, members),
        (Finding, findings),
    ):
        session.execute(insert(model), rows)
    captured = session.scalars(select(AvailabilityMarker.event_id).where(
        AvailabilityMarker.source_identity == source.id, AvailabilityMarker.kind == "event"))
    assert {row["id"] for row in events} <= set(captured)
    return config, [str(f["id"]) for f in reversed(findings)], anchor, actor


def test_investigation_data(isolated_migration_database):
    """Verify sample cardinalities and availability of every synthetic member before timing."""
    from fastapi.testclient import TestClient
    from findings_attribution import clear_points, examples, verify_api
    from findings_fixture import ADMIN

    from app.config import Settings
    from app.core.security import hash_password
    from app.main import create_app

    url, db = isolated_migration_database
    password = uuid4().hex
    with db.session_factory.begin() as writer:
        writer.add(User(id=uuid4(), username="sample", display_name="Test", role_id=ADMIN,
                        password_hash=hash_password(password)))
        writer.flush()
        fixture, ids, anchor, actor = seed(writer, "sample")
        cases = examples(writer, actor, fixture)
    app = create_app(Settings(environment="test", database_url=url), database=db)
    with TestClient(app) as client:
        login = client.post("/api/v1/auth/local/login", json={"username": "sample", "password": password})
        assert login.status_code == 200
        client.headers.update({"X-CSRF-Token": login.json()["csrf_token"]})

        def get(path):
            response = client.get("/api/v1" + path)
            assert response.status_code == 200, response.text
            return response.json()

        before = verify_api(get, cases)
        clear_points(db, cases)
        assert verify_api(get, cases) == before
        response = client.get("/api/v1/findings/timeline", params={
            "timestamp_from": anchor.isoformat(), "timestamp_to": (anchor + timedelta(minutes=1000)).isoformat(),
            "limit": 100})
        assert response.status_code == 200, response.text
        overview = response.json()["overview"]
        assert overview["events"] == 11100 and overview["windows"] == sum(overview["counts"]) == 1000
        assert [row["id"] for row in response.json()["items"]] == ids[:100]
        for identity, n in zip(ids[:2], (101, 10001), strict=True):
            card = get("/findings/" + identity)
            query = {"finding_id": identity, **card["event_range"], "limit": 100}
            found = set()
            while True:
                page = client.post(f"/api/v1/events/sources/{fixture['source']}/search", json=query)
                assert page.status_code == 200, page.text
                data = page.json()
                assert all(x["participation"] == "participant" for x in data["items"])
                assert len(data["items"]) == min(100, n - len(found))
                found.update(x["id"] for x in data["items"])
                if not data["has_more"]:
                    break
                assert data["next_cursor"] and data["next_cursor"] != query.get("cursor")
                query["cursor"] = data["next_cursor"]
            assert len(found) == n
            summary = get("/findings/" + identity + "/statistics")
            assert summary["status"] == ("partial" if n > 10000 else "complete")
