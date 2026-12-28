import json
from datetime import datetime, timedelta
from uuid import UUID, uuid4

from fastapi.testclient import TestClient
from findings_fixture import ADMIN, GUEST, seed_findings
from sqlalchemy import func, select, text
from test_event_time_migration import legacy_database

from app.config import Settings
from app.core.security import hash_password
from app.db import Database
from app.main import create_app
from app.models import Finding, ParsedLog, Role, User, WorkingWindowPoint

__all__ = ["legacy_database"]
PATH = "/api/v1/findings"
PASSWORD = "findings-test-password"


def test_partial_explanation_after_clear(legacy_database):
    from findings_attribution import clear_points, examples, verify_api

    _, url, migrate = legacy_database
    migrate("upgrade", "head")
    db = Database(url)
    try:
        with db.session_factory.begin() as session:
            actor = uuid4()
            session.add(User(id=actor, username="admin", display_name="admin", role_id=ADMIN,
                             password_hash=hash_password(PASSWORD)))
            fixture = seed_findings(session, actor, browser=True, allow_points=True)
            cases = examples(session, actor, fixture)
        settings = Settings(environment="test", database_url=url)
        with TestClient(create_app(settings, database=db)) as client:
            response = client.post("/api/v1/auth/local/login",
                                   json={"username": "admin", "password": PASSWORD})
            assert response.status_code == 200

            def get(path):
                result = client.get("/api/v1" + path)
                assert result.status_code == 200, result.text
                return result.json()

            before = verify_api(get, cases)
            clear_points(db, cases)
            assert verify_api(get, cases) == before
    finally:
        db.dispose()


def test_findings_permission_migration(legacy_database):
    engine, _, migrate = legacy_database
    migrate("upgrade", "0024_aggregate_execution_budget")

    def permissions():
        with engine.connect() as connection:
            return dict(connection.execute(select(Role.id, Role.permissions)).all())

    before = permissions()
    migrate("upgrade", "head")
    assert permissions() == {
        identity: [*before[identity], "findings.read"] for identity in (ADMIN, GUEST)
    }
    migrate("check")
    migrate("downgrade", "0024_aggregate_execution_budget")
    assert permissions() == before
    migrate("upgrade", "head")


def test_findings_list_timeline_cards_and_exact_events(legacy_database):
    engine, url, migrate = legacy_database
    migrate("upgrade", "head")
    db = Database(url)
    try:
        with db.session_factory.begin() as session:
            admin_id = uuid4()
            password = hash_password(PASSWORD)
            session.add_all(
                User(
                    id=identity,
                    username=name,
                    display_name=name,
                    role_id=role,
                    password_hash=password,
                )
                for identity, name, role in ((admin_id, "admin", ADMIN), (uuid4(), "guest", GUEST))
            )
            fixture = seed_findings(session, admin_id)
        assert fixture["source"]
        ids = fixture["findings"]
        params = {"timestamp_from": fixture["start"], "timestamp_to": fixture["stop"]}
        start = datetime.fromisoformat(fixture["start"])
        event_path = f"/api/v1/events/sources/{fixture['source']}/search"
        settings = Settings(environment="test", database_url=url)
        with TestClient(create_app(settings, database=db)) as client:
            assert client.get(PATH, params=params).status_code == 401
            for username in ("admin", "guest"):
                client.cookies.clear()
                response = client.post(
                    "/api/v1/auth/local/login", json={"username": username, "password": PASSWORD}
                )
                assert response.status_code == 200, response.text
                assert "findings.read" in response.json()["permissions"]
                first = client.get(PATH, params={**params, "limit": 1})
                assert first.status_code == 200, first.text
                assert first.json()["total"] == 3
                assert first.json()["items"][0]["id"] == ids["legacy"]
                rest = client.get(PATH, params={**params, "limit": 2, "offset": 1}).json()
                assert [item["id"] for item in rest["items"]] == sorted(
                    [ids["primary"], ids["single"]], reverse=True
                )
                assert client.get(PATH, params={**params, "offset": 100}).json()["total"] == 3
                timeline = client.get(f"{PATH}/timeline", params=params)
                assert timeline.status_code == 200, timeline.text
                chart = timeline.json()
                assert sum(chart["overview"]["counts"]) == 3
                assert chart["overview"]["windows"] == 3
                assert chart["overview"]["events"] is None
                assert chart["total"] == first.json()["total"]
                table_items = first.json()["items"] + rest["items"]
                assert chart["items"] == [{**row, "top_contributions": []} for row in table_items]
                primary = next(row for row in table_items if row["id"] == ids["primary"])
                assert [feature["share"] for feature in primary["top_contributions"]] == [0.75, 0.25]
                other = next(row for row in table_items if row["id"] == ids["legacy"])
                assert other["top_contributions"] == []
                assert chart["items"][0]["time_basis"] == "availability_at"
                assert chart["items"][1]["window_start"] < chart["items"][1]["window_end"]
                for path in (PATH, f"{PATH}/timeline"):
                    anchor = {**params, "anchor_id": ids["primary"], "limit": 1}
                    located = client.get(path, params=anchor)
                    assert located.status_code == 200, located.text
                    assert located.json()["items"][0]["id"] == ids["primary"]
                    assert located.json()["offset"] == next(
                        index
                        for index, row in enumerate(chart["items"])
                        if row["id"] == ids["primary"]
                    )
                    assert (
                        client.get(path, params={**anchor, "anchor_id": uuid4()}).status_code == 404
                    )
                filtered = {
                    **params,
                    "detector_id": fixture["detectors"][0],
                    "grade_min": 0.8,
                    "grade_max": 0.8,
                    "confidence_min": 0.9,
                    "confidence_max": 0.9,
                }
                assert [row["id"] for row in client.get(PATH, params=filtered).json()["items"]] == [
                    ids["primary"]
                ]
                assert client.get(f"{PATH}/timeline", params=filtered).json()["total"] == 1
                _assert_histogram_zoom(client, filtered, start, ids["primary"])
                for path in (PATH, f"{PATH}/timeline"):
                    multiple = client.get(path, params={**params, "detector_ids": fixture["detectors"]})
                    assert multiple.status_code == 200, multiple.text
                    assert {item["id"] for item in multiple.json()["items"]} == {row["id"] for row in table_items}
                    subset = client.get(path, params={**params,
                        "detector_ids": [fixture["detectors"][0], str(uuid4())]})
                    assert subset.json()["total"] < multiple.json()["total"]
                assert (
                    client.get(PATH, params={**filtered, "anchor_id": ids["legacy"]}).status_code
                    == 404
                )
                long_timeline = client.get(
                    f"{PATH}/timeline",
                    params={**params, "limit": 1, "timestamp_from": "1900-01-01T00:00:00Z"},
                )
                assert long_timeline.status_code == 200 and len(long_timeline.json()["items"]) == 1
                catalog = client.get(f"{PATH}/detectors").json()
                assert {row["detector_id"] for row in catalog} == set(fixture["detectors"])
                assert {row["detector_name"] for row in catalog} == {fixture["detector_name"]}

                for invalid in (
                    {"detector_id": "invalid"},
                    {"detector_ids": ["invalid"]},
                    {"detector_id": fixture["detectors"][0], "detector_ids": fixture["detectors"]},
                    {"timestamp_from": "invalid"},
                    {"timestamp_from": start.isoformat().split("+")[0]},
                    {"timestamp_from": fixture["stop"]},
                    {"grade_min": 0.9, "grade_max": 0.1},
                    {"confidence_min": -1},
                    {"anchor_id": "invalid"},
                ):
                    for path in (PATH, f"{PATH}/timeline"):
                        assert client.get(path, params={**params, **invalid}).status_code == 422
                assert client.get(f"{PATH}/not-a-uuid").status_code == 422
                assert client.get(f"{PATH}/{uuid4()}").status_code == 404
                assert client.get(PATH, params={**params, "limit": 101}).status_code == 422
                response = client.get(f"{PATH}/{ids['primary']}")
                assert response.status_code == 200, response.text
                card = response.json()
                assert card["detector_name"] == fixture["detector_name"]
                assert card["aggregate_name"] == "Сохранённый агрегат"
                assert card["late"] and card["accelerated_used"]
                assert card["features"][0]["actual"] == "1152921504606846977"
                assert card["features"][0]["expected"] == "1152921504606846976.75"
                assert [feature["attribution"] for feature in card["features"]] == [3, 1, 0]
                assert "private" not in response.text and "checkpoint" not in response.text
                assert card["event_range"] == {
                    "timestamp_from": fixture["from"],
                    "timestamp_to": fixture["to"],
                }
                assert card["event_range_reason"] is None
                legacy = client.get(f"{PATH}/{ids['legacy']}").json()
                assert legacy["time_basis"] == "availability_at" and legacy["event_range"] is None
                assert legacy["event_range_reason"] == "unavailable"
                assert legacy["evaluation_started_at"] is None
                assert legacy["features"][1]["expected"] is None
                assert legacy["features"][0]["attribution"] is None
                assert (
                    client.get(f"{PATH}/{ids['max']}").json()["event_range_reason"]
                    == "unrepresentable"
                )

                csrf = client.get("/api/v1/auth/session").json()["csrf_token"]
                headers = {"X-CSRF-Token": csrf}
                result = client.post(event_path, json=card["event_range"], headers=headers)
                assert result.status_code == 200, result.text
                statistics = client.get(f"{PATH}/{ids['primary']}/statistics").json()
                assert statistics["status"] == "complete"
                assert sum(statistics["counts"]) == statistics["count"] == 2
                assert statistics["per_minute"] == 2
                linked = client.post(event_path, json={**card["event_range"],
                    "finding_id": ids["primary"]}, headers=headers).json()
                assert len(linked["items"]) == 4
                assert {row["fields"]["message"]: row["participation"] for row in linked["items"]} == {
                    "findings-min": "participant", "findings-max": "participant",
                    "findings-filtered": "filtered", "findings-late": "late",
                }
                only = {**params, "grade_min": 0.8, "confidence_min": 0.9}
                chart = client.get(f"{PATH}/timeline", params=only).json()
                assert chart["total"] == 1 and chart["overview"]["events"] == 2
                events = result.json()["items"]
                assert {event["fields"]["message"] for event in events} == {
                    "findings-min",
                    "findings-max",
                    "findings-late",
                    "findings-filtered",
                }
                max_event = next(
                    event for event in events if event["fields"]["message"] == "findings-max"
                )
                result = client.get(
                    f"/api/v1/events/sources/{fixture['source']}/events/{max_event['id']}"
                )
                assert result.status_code == 200, result.text
                single = client.get(f"{PATH}/{ids['single']}").json()["event_range"]
                assert datetime.fromisoformat(single["timestamp_to"]) - datetime.fromisoformat(
                    single["timestamp_from"]
                ) == timedelta(microseconds=1)
                result = client.post(event_path, json=single, headers=headers)
                assert [event["fields"]["message"] for event in result.json()["items"]] == [
                    "findings-min"
                ]

            with db.session_factory.begin() as session:
                original = session.get(Finding, UUID(ids["primary"]))
                session.add(Finding(id=uuid4(), detector_id=UUID(fixture["detectors"][1]),
                    working_point_id=original.working_point_id, data=original.data,
                    late=False, created_at=original.created_at))
            chart = client.get(f"{PATH}/timeline", params=only).json()
            assert chart["total"] == 2 and chart["overview"]["events"] == 2
            with engine.begin() as conn:
                assert conn.scalar(select(func.count()).select_from(WorkingWindowPoint)) == 0
                conn.execute(ParsedLog.__table__.delete())
                conn.execute(
                    text(
                        "UPDATE app.roles SET permissions=permissions-'findings.read' WHERE id=:role"
                    ),
                    {"role": GUEST},
                )
            assert (
                client.post(event_path, json=card["event_range"], headers=headers).json()["items"]
                == []
            )
            for path in (PATH, f"{PATH}/timeline", f"{PATH}/detectors", f"{PATH}/{ids['primary']}"):
                assert (
                    client.get(
                        path, params=params if path in (PATH, f"{PATH}/timeline") else {}
                    ).status_code
                    == 403
                )
    finally:
        db.dispose()


def test_dense_entity_activity_and_rare_history(legacy_database):
    from findings_fixture import browser_series

    from app.aggregate_composition import build_aggregate_service
    from app.dependencies import get_finding_service
    from app.detector_composition import build_detector_service
    from app.ecs import PackagedEcsCatalog
    from app.schemas.findings import FindingListQuery

    _, url, migrate = legacy_database
    migrate("upgrade", "head")
    db = Database(url)
    try:
        with db.session_factory.begin() as session:
            actor = uuid4()
            session.add(User(id=actor, username="reader", display_name="Reader",
                role_id=ADMIN, password_hash="disabled"))
            fixture = seed_findings(session, actor)
            series = browser_series(session, actor, fixture["source"])
        with db.session_factory() as session:
            catalog = PackagedEcsCatalog.load()
            detector = build_detector_service(session, catalog)
            identity = UUID(series["detector"])
            assert detector.public_card(identity).last_evaluated.index == 319
            key = detector.public_entities(identity, search=r"C:\Logs\rare").items[0].entity_key
            start, end = datetime.fromisoformat(series["start"]), datetime.fromisoformat(series["stop"])
            page = detector.public_activity(identity, start, end, None, None, 160, entity_key=series["key"])
            older = detector.public_activity(identity, start, end, None, page.next_before, 160,
                                              entity_key=series["key"])
            assert older.next_before is None
            assert [w.index for w in older.items + page.items] == list(range(320))
            assert all(w.empty_window for w in older.items[-2:] + page.items[:2])
            assert "прервана" in older.items[-1].reason and older.items[-1].actual is None
            assert all(w.anomalous for w in (older.items[0], page.items[2], page.items[-1]))
            aggregate = build_aggregate_service(session, catalog)
            assert aggregate.card(UUID(series["aggregate"])).kind == "entity"
            full = aggregate.points(UUID(series["aggregate"]), 3, 160, key)
            assert full["total"] == 320 and full["items"][0].completeness == "interrupted"
            history = aggregate.points(UUID(series["aggregate"]), 3, 3, key, hide_absent=True)
            assert history["total"] == 6 and [w.window_index for w in history["items"]] == [120, 60, 0]
            findings = get_finding_service(session)
            scope = FindingListQuery(timestamp_from=start, timestamp_to=end, limit=100)
            first = findings.page(scope, include_contributions=False)
            last = findings.page(scope.model_copy(update={"offset": 100}))
            assert first.total == series["total"] > 100
            assert first.items[-1].window_start == last.items[0].window_start
            assert first.items[-1].entity_key != last.items[0].entity_key
            assert findings.card(last.items[0].id).initial_norm.median == ["12", "2"]
    finally:
        db.dispose()


def test_catalog_name_and_visible_entity_search_are_independent(legacy_database):
    from findings_fixture import browser_series

    from app.aggregation.entities import entity_key
    from app.models import AggregateEntity

    _, url, migrate = legacy_database
    migrate("upgrade", "head")
    db = Database(url)
    try:
        with db.session_factory.begin() as session:
            actor = uuid4()
            session.add(User(id=actor, username="reader", display_name="Reader",
                             role_id=ADMIN, password_hash=hash_password(PASSWORD)))
            fixture = seed_findings(session, actor)
            series = browser_series(session, actor, fixture["source"])
        source = UUID(fixture["source"])
        identity = series["aggregate"]
        catalog = "/api/v1/aggregates"
        entities = f"{catalog}/{identity}/entities"
        with TestClient(create_app(Settings(environment="test", database_url=url), database=db)) as client:
            response = client.post("/api/v1/auth/local/login",
                                   json={"username": "reader", "password": PASSWORD})
            assert response.status_code == 200

            def search(path, q, **params):
                result = client.get(path, params={"q": q, **params})
                assert result.status_code == 200, result.text
                return result.json()

            page = search(catalog, "Активность по пути", kind="entity", state="active", limit=1)
            assert page["total"] == 1 and page["items"][0]["id"] == identity
            assert search(catalog, "Logs", kind="entity") == {"items": [], "total": 0}
            path = r"C:\Logs\rare"
            raw = json.dumps(path)
            key = entity_key(source, "file.path", "string", raw)
            for query in (path, "RARE", path.lower()):
                assert search(entities, query) == {
                    "total": 1, "items": [{"value_type": "string", "value_json": raw, "entity_key": key}]
                }
            assert search(entities, "\\")["total"] == 2
            assert search(entities, "\\\\")["total"] == 0
            special = json.dumps(r"C:\Logs\%_")
            special_key = entity_key(source, "file.path", "string", special)
            with db.session_factory.begin() as session:
                session.add(AggregateEntity(aggregate_id=UUID(identity), entity_key=special_key,
                                            value_type="string", value_json=special))
            for query in ("%", "_", r"\%_"):
                page = search(entities, query)
                assert page["total"] == 1 and page["items"][0]["entity_key"] == special_key
    finally:
        db.dispose()


def _assert_histogram_zoom(client, filtered, start, finding_id):
    # Same 48 bins and [from, to) bounds as the findings histogram.
    # Place the existing snapshot 20,900 µs into a one-second range.

    def interval(left, right):
        return {
            **filtered,
            "timestamp_from": (lower + timedelta(microseconds=left)).isoformat(),
            "timestamp_to": (lower + timedelta(microseconds=right)).isoformat(),
        }

    for duration in (100_000, 200_000):
        for delta in (-1, 0, 1):
            offset = duration // 4 + delta
            lower = start - timedelta(microseconds=offset)
            overview = client.get(f"{PATH}/timeline", params=interval(0, duration)).json()
            counts = overview["overview"]["counts"]
            position = offset * 48 // duration
            assert sum(counts) == counts[position] == 1
            zoomed = interval((position * duration + 47) // 48, ((position + 1) * duration + 47) // 48)
            for path in (PATH, f"{PATH}/timeline"):
                result = client.get(path, params=zoomed).json()
                assert result["total"] == 1 and result["items"][0]["id"] == finding_id

    lower = start - timedelta(microseconds=20_900)
    overview = client.get(f"{PATH}/timeline", params=interval(0, 1_000_000)).json()
    assert overview["overview"]["counts"] == [0, 1] + [0] * 46
    for path in (PATH, f"{PATH}/timeline"):
        zoom = client.get(path, params=interval(20_834, 41_667)).json()
        assert zoom["total"] == 1 and zoom["items"][0]["id"] == finding_id
        assert client.get(path, params=interval(21_000, 42_000)).json()["total"] == 0
        assert client.get(path, params=interval(0, 20_900)).json()["total"] == 0
        assert client.get(path, params=interval(20_900, 20_901)).json()["total"] == 1
