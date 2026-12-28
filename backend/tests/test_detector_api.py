"""Real app/session/DB contracts for detector commands and bounded public reads."""
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from event_time_fixtures import delete_aggregate
from fastapi import Depends
from fastapi.testclient import TestClient
from psycopg.errors import UniqueViolation
from sqlalchemy import event, func, select, text

from app.adapters.detector_lock import DetectorSessionLock
from app.aggregate_composition import build_aggregate_service
from app.config import Settings
from app.core.errors import DomainError
from app.core.security import hash_password
from app.db import Database, get_session
from app.dependencies import get_detector_service
from app.detection.contracts import digest
from app.detector_composition import build_detector_service
from app.ecs import PackagedEcsCatalog
from app.main import create_app
from app.models import (
    Aggregate,
    AggregateClosure,
    AggregateSchedule,
    AuthSession,
    Detector,
    DetectorCommand,
    DetectorOutcome,
    DetectorRecovery,
    DetectorWarmup,
    Role,
    User,
    WorkingWindowPoint,
)
from app.repositories.sqlalchemy.detectors import SqlAlchemyDetectorRepository

ADMIN = UUID("00000000-0000-4000-8000-000000000001")
GUEST = UUID("00000000-0000-4000-8000-000000000002")


@pytest.fixture(scope="module")
def database():
    url = os.environ["TEST_DATABASE_URL"]
    assert "/diploma_test" in url and "/diploma_db" not in url
    env = {**os.environ, "DATABASE_URL": url}
    env.pop("DATABASE_URL_FILE", None)
    subprocess.run([sys.executable, "-m", "alembic", "upgrade", "head"], env=env, check=True)
    db = Database(url)
    yield db
    db.dispose()


@pytest.fixture(scope="module")
def catalog():
    return PackagedEcsCatalog.load()


def _create_aggregate(database, *, kind="general", started=True, duration=10, online=0, elapsed=600):
    identity, schedule_id, source_id = uuid4(), uuid4(), uuid4()
    now = datetime.now(UTC)
    with database.session_factory.begin() as session:
        session.add(AggregateSchedule(id=schedule_id, source_identity=source_id,
            anchor_utc=now - timedelta(seconds=elapsed), duration_seconds=duration, next_index=max(online, elapsed // duration),
            semantic_basis="event_time", bootstrap_at=now - timedelta(seconds=elapsed), online_start_index=online,
            started=started))
        session.flush()
        session.add(Aggregate(id=identity, schedule_id=schedule_id, name="Aggregate", source_identity=source_id,
            source_name="Synthetic source", source_type="kafka", rule={"features": [{"key": "n", "name": "Count", "op": "count"}]},
            rule_hash="f" * 64, original_boundary=now.isoformat(), timezone="UTC", created_at=now,
            created_by=uuid4(), state="active", request_key=uuid4().hex, request_hash="e" * 64,
            semantic_basis="event_time", execution_mode="current", kind=kind,
            entity_field="user.name" if kind == "entity" else None))
    return identity


@pytest.fixture
def aggregate(database):
    identity = _create_aggregate(database)
    try:
        yield identity
    finally:
        with database.session_factory.begin() as session:
            delete_aggregate(session, identity)


@pytest.fixture
def entity_aggregate(database):
    identity = _create_aggregate(database, kind="entity")
    try:
        yield identity
    finally:
        with database.session_factory.begin() as session:
            delete_aggregate(session, identity)


def body(aggregate, **changes):
    return {"aggregate_id": str(aggregate), "name": "Detector", **changes}


def command(database, catalog, actor, action, key, target=None, payload=None):
    with database.session_factory() as session:
        return build_detector_service(session, catalog).command(action, actor, key, target, payload)


@pytest.mark.parametrize("kind", ["general", "entity"])
def test_create_without_start_requires_explicit_aggregate_start(database, catalog, client, kind):
    aggregate = _create_aggregate(database, kind=kind, started=False)
    try:
        actor, headers = login(database, client)
        url = "/api/v1/detectors"
        request = {"aggregate_id": str(aggregate), "kind": kind, "history_k": 2 if kind == "entity" else None}
        preview = client.post(url + "/history-check", json=request, headers={"X-CSRF-Token": headers["X-CSRF-Token"]})
        assert preview.status_code == 409 and preview.json()["code"] == "aggregate_not_started"
        created = client.post(url, json={**request, "name": "Detector"}, headers=headers)
        assert created.status_code == 201, created.text
        target = url + "/" + created.json()["detector_id"]
        for _ in range(2):
            refused = client.post(target + "/start", headers=headers)
            assert refused.status_code == 409 and refused.json()["code"] == "aggregate_not_started"
            card = client.get(target).json()
            assert card["reason"]["code"] == "aggregate_not_started"
            assert not card["aggregate_started"] and card["execution_state"] == "created"
            assert card["start_request_id"] is None and card["last_failure"] is None
        with database.session_factory() as session:
            build_aggregate_service(session, catalog).aggregate_command(aggregate, actor, uuid4().hex, "start")
        assert client.get(target).json()["aggregate_started"]
        preview = client.post(url + "/history-check", json=request, headers={"X-CSRF-Token": headers["X-CSRF-Token"]})
        assert preview.status_code == 200 and preview.json()["status"] == "unsuitable"
        started = client.post(target + "/start", headers=headers)
        assert started.status_code == 202, started.text
        assert client.post(target + "/start", headers=headers).json() == started.json()
    finally:
        with database.session_factory.begin() as session:
            delete_aggregate(session, aggregate)


@pytest.mark.parametrize(("index", "delay"), [(1, 0), (2, 300)])
def test_queue_agrees_at_exact_history_and_online_deadlines(database, catalog, index, delay):
    from checkpoint_fixtures import checkpoint_body

    from app.detection.checkpoint import seal_checkpoint
    from app.detection.contracts import validate_persisted_config

    aggregate = _create_aggregate(database, duration=300, online=2, elapsed=660)
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    try:
        pid = lock.acquire()
        assert pid is not None
        with database.session_factory() as session:
            api = build_detector_service(session, catalog)
            api.owner = api.acquire_owner(uuid4(), pid)
            identity = api.create(aggregate, uuid4(), "Queue", evaluation_mode="after_warmup")
            schedule = session.get(AggregateSchedule, session.get(Aggregate, aggregate).schedule_id)
            nominal = schedule.anchor_utc + timedelta(seconds=300 * (index + 1))
            detector = session.get(Detector, identity)
            detector.state, detector.execution_state = "ready", "running"
            detector.revision += 1
            detector.evaluation_start_index = index
            detector.checkpoint = seal_checkpoint(checkpoint_body({
                "config": detector.config, "feature_keys": detector.feature_keys,
                "rule_hash": detector.rule_hash}, validate_persisted_config(detector.config)))
            api.repository._initialize_replay(detector)
            session.commit()
            for name in ("read_context", "public_context", "worker_context", "lock_context"):
                read = getattr(api.repository, name)

                def fixed(key, read=read):
                    return {**read(key), "now": now}

                setattr(api.repository, name, fixed)

            def assert_recovery(count):
                previous = len(api.repository.recovery(identity))
                api.recover(identity)
                ranges = api.repository.recovery(identity)
                assert len(ranges) == previous + int(count > 0)
                if count:
                    assert any(row["first_index"] == index and row["last_index"] == index + count - 1
                               and row["started_at"] == now and row["reason"] == "crash_recovery"
                               for row in ranges)
                session.rollback()

            deadline = nominal + timedelta(seconds=delay)
            for delta in (-0.000001, 0, 60, 300):
                now = deadline + timedelta(seconds=delta)
                expected = 0 if delta < 0 else 2 if delta == 300 and index == 2 else 1
                card = api.public_card(identity)
                summary = api.public_list(aggregate_id=aggregate).items[0]
                diag = api.state(identity)["diagnostics"]
                assert card.next_close_not_before_at == diag["next_close_not_before_at"] == deadline
                assert card.backlog == summary.backlog == diag["backlog"] == expected
                dispatch = api.worker_state(identity)["diagnostics"]
                assert dispatch["backlog"] == expected
                assert dispatch["waiting_for_point"] == (index >= schedule.online_start_index)
                assert card.lag_seconds == summary.lag_seconds == diag["lag_seconds"] == max(0, delta)
                assert (card.reason.code == "waiting_close_deadline") == (delta < 0)
                assert_recovery(expected)
            saved = nominal + timedelta(seconds=42)
            session.add(AggregateClosure(origin_point_id=uuid4(), aggregate_id=aggregate, schedule_id=schedule.id,
                source_identity=schedule.source_identity, window_index=index, start_utc=nominal - timedelta(seconds=300),
                end_utc=nominal, time_basis="event_time", origin="online" if index == 2 else "initial_history",
                snapshot_reference_at=saved, closed_at=saved, close_not_before_at=saved,
                payload_state="cleared", point_kind="working"))
            session.commit()
            for delta in (-1, 0, 1):
                now = saved + timedelta(microseconds=delta)
                expected = int(delta >= 0)
                card = api.public_card(identity)
                diag = api.state(identity)["diagnostics"]
                assert card.next_close_not_before_at == diag["next_close_not_before_at"] == saved
                dispatch = api.worker_state(identity)["diagnostics"]
                assert card.backlog == diag["backlog"] == dispatch["backlog"] == expected
                assert not dispatch["waiting_for_point"]
                assert_recovery(expected)
    finally:
        lock.close()
        with database.session_factory.begin() as session:
            delete_aggregate(session, aggregate)


def test_replay_survives_opposite_commands_and_new_service(database, catalog, aggregate):
    actor = uuid4()
    created = command(database, catalog, actor, "create", "create", payload=body(aggregate, name="  Detector  "))
    identity = created["detector_id"]
    assert command(database, catalog, actor, "create", "create", payload=body(aggregate,
        config={"trees": 100, "sample_size": 256, "output_after": 256, "seed": 42},
        accelerated=False, step_seconds=None, allow_empty_incomplete=False)) == created
    with pytest.raises(DomainError) as error:
        command(database, catalog, actor, "create", "create",
                payload=body(aggregate, allow_empty_incomplete=True))
    assert error.value.code == "idempotency_conflict"
    started = command(database, catalog, actor, "start", "start", identity)
    stopped = command(database, catalog, actor, "stop", "stop", identity)
    assert command(database, catalog, actor, "start", "start", identity) == started
    with database.session_factory() as session:
        assert session.get(Detector, identity).execution_state == "stopped"
    restarted = command(database, catalog, actor, "start", "new-start", identity)
    assert restarted["start_request_id"] != started["start_request_id"]
    assert command(database, catalog, actor, "stop", "stop", identity) == stopped
    with database.session_factory() as session:
        assert session.get(Detector, identity).execution_state == "requested"
        revision = session.get(Detector, identity).revision
    command(database, catalog, actor, "start", "another-start", identity)
    with database.session_factory() as session:
        assert session.get(Detector, identity).revision == revision
    with pytest.raises(DomainError) as error:
        command(database, catalog, actor, "create", "create", payload=body(aggregate, name="Other"))
    assert error.value.code == "idempotency_conflict"
    with pytest.raises(DomainError) as error:
        command(database, catalog, actor, "start", "start", uuid4())
    assert error.value.code == "idempotency_conflict"  # Key lookup precedes current target validation.
    # Different actor/action scopes do not collide.
    assert command(database, catalog, uuid4(), "create", "create", payload=body(aggregate))["detector_id"] != identity
    command(database, catalog, actor, "stop", "create", identity)


def test_concurrent_independent_sessions(database, catalog, aggregate):
    actor = uuid4()
    def create(_):
        return command(database, catalog, actor, "create", "parallel", payload=body(aggregate))
    with ThreadPoolExecutor(max_workers=4) as executor:
        receipts = list(executor.map(create, range(4)))
    assert all(item == receipts[0] for item in receipts)
    with database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(Detector).where(Detector.aggregate_id == aggregate)) == 1
        assert session.scalar(select(func.count()).select_from(DetectorCommand).where(DetectorCommand.actor_id == actor)) == 1
    identity = receipts[0]["detector_id"]
    with ThreadPoolExecutor(max_workers=4) as executor:
        receipts = list(executor.map(lambda _: command(database, catalog, actor, "start", "same", identity), range(4)))
    assert all(item == receipts[0] for item in receipts)
    with ThreadPoolExecutor(max_workers=4) as executor:
        list(executor.map(lambda i: command(database, catalog, actor, "stop" if i % 2 else "start", str(i), identity), range(12)))
    with database.session_factory() as session:
        latest = session.scalar(select(DetectorCommand).where(DetectorCommand.detector_id == identity)
            .order_by(DetectorCommand.recorded_at.desc()).limit(1))
        assert session.get(Detector, identity).execution_generation == latest.execution_generation


def test_atomic_rollback_and_unknown_commit(database, catalog, aggregate):
    actor = uuid4()
    with database.session_factory() as session:
        api = build_detector_service(session, catalog)
        original = api.repository.receipt
        def fail(*args):
            original(*args)
            raise RuntimeError("synthetic before commit")
        api.repository.receipt = fail
        with pytest.raises(RuntimeError):
            api.command("create", actor, "before", payload=body(aggregate))
    with database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(Detector).where(Detector.aggregate_id == aggregate)) == 0
        assert session.scalar(select(func.count()).select_from(DetectorCommand).where(DetectorCommand.actor_id == actor)) == 0
    for committed in (False, True):
        key = str(committed)
        with database.session_factory() as session:
            api = build_detector_service(session, catalog)
            commit = api.uow.commit
            def uncertain(committed=committed, commit=commit):
                if committed:
                    commit()
                raise RuntimeError("lost acknowledgement")
            api.uow.commit = uncertain
            with pytest.raises(DomainError) as error:
                api.command("create", actor, key, payload=body(aggregate))
            assert error.value.details["outcome"] == "unknown"
        replay = command(database, catalog, actor, "create", key, payload=body(aggregate))
        assert command(database, catalog, actor, "create", key, payload=body(aggregate)) == replay
    with database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(Detector).where(Detector.aggregate_id == aggregate)) == 2


@pytest.fixture
def client(database, catalog):
    app = create_app(Settings(environment="test", database_url=os.environ["TEST_DATABASE_URL"]),
        database=database, ecs_catalog=catalog, start_consumers=False)
    with TestClient(app) as value:
        yield value


def login(database, client, role=ADMIN):
    name = "detector-" + uuid4().hex
    identity = uuid4()
    with database.session_factory.begin() as session:
        session.add(User(id=identity, username=name, password_hash=hash_password("synthetic-password"),
            display_name=name, role_id=role))
    assert client.post("/api/v1/auth/local/login", json={"username": name, "password": "synthetic-password"}).status_code == 200
    return identity, {"X-CSRF-Token": client.get("/api/v1/auth/session").json()["csrf_token"], "Idempotency-Key": uuid4().hex}


def test_activity_reads_exact_event_time_measurements_and_retained_findings(database, aggregate, client):
    from findings_fixture import seed_activity

    actor, headers = login(database, client)
    with database.session_factory.begin() as session:
        fixture = seed_activity(session, actor, aggregate, large=True)
    url = f'/api/v1/detectors/{fixture["detector"]}/activity'
    params = {"timestamp_from": fixture["start"], "timestamp_to": fixture["stop"]}
    response = client.get(url, params=params)
    assert response.status_code == 200, response.text
    data = response.json()
    assert data["feature"] == "a" and [item["key"] for item in data["features"]] == ["a", "b"]
    items = data["items"]
    assert [item["index"] for item in items] == list(range(7))
    assert items[0]["actual"] == items[0]["expected"] == "1152921504606846977"
    assert items[1]["actual"] == "1152921504606846978"
    assert items[2]["anomalous"] and (items[2]["actual"], items[2]["expected"]) == ("45", "30")
    assert items[2]["expected_origin"] == "aws_rcf" and items[2]["confidence"] == 0.83
    assert items[2]["finding_id"] is not None and items[0]["finding_id"] is None
    assert items[3]["kind"] == "skipped" and "деление на ноль" in items[3]["reason"]
    assert items[4]["zeroed"] and items[4]["actual"] == "0"
    assert items[4]["empty_window"] and not items[0]["empty_window"]
    assert items[5]["kind"] == "unavailable" and items[5]["actual"] is None and items[5]["confidence"] is None
    assert items[6]["anomalous"] and items[6]["actual"] == "37"
    assert "never-public" not in response.text and "ml_input" not in response.text and "checkpoint" not in response.text
    second = client.get(url, params={**params, "feature": "b", "limit": 2}).json()
    assert [row["index"] for row in second["items"]] == [5, 6] and second["next_before"] == "5"
    older = client.get(url, params={**params, "feature": "b", "before": "5"}).json()["items"]
    assert older[2]["anomalous"] and older[2]["actual"] == older[2]["expected"] == "29"
    focused = client.get(url, params={**params, "focus_at": items[2]["start_utc"], "limit": 2}).json()
    assert [row["index"] for row in focused["items"]] == [1, 2]
    assert client.get(url, params={**params, "feature": "missing"}).status_code == 422
    clipped = client.get(url, params={"timestamp_from": items[2]["start_utc"],
                                     "timestamp_to": items[4]["start_utc"]}).json()
    assert [row["index"] for row in clipped["items"]] == [2, 3]
    stop = datetime.fromisoformat(fixture["stop"])
    range_response = client.get(url, params={"timestamp_from": stop.isoformat(),
        "timestamp_to": (stop + timedelta(seconds=10)).isoformat()}).json()["items"]
    assert range_response[0]["index"] == 9 and range_response[0]["kind"] == "skipped"
    normal = client.get(f'/api/v1/detectors/{fixture["regular_only"]}/activity', params=params).json()
    assert len(normal["items"]) == 1 and not normal["items"][0]["anomalous"]
    assert client.post("/api/v1/auth/logout", headers=headers).status_code == 200
    login(database, client, GUEST)
    assert client.get(url, params=params).status_code == 403
    assert client.get("/api/v1/findings", params=params).status_code == 200


def test_real_http_auth_csrf_permissions_and_openapi(database, catalog, aggregate, client):
    url = "/api/v1/detectors"
    assert client.get(url).status_code == 401
    assert client.post(url, json=body(aggregate)).status_code == 401
    actor, headers = login(database, client)
    assert client.post(url, json=body(aggregate), headers={"Idempotency-Key": "no-csrf"}).status_code == 403
    assert client.post(url, json=body(aggregate), headers={**headers, "X-CSRF-Token": "wrong"}).status_code == 403
    assert client.post(url, json=body(aggregate, allow_empty_incomplete="false"), headers=headers).status_code == 422
    response = client.post(url, json=body(aggregate), headers=headers)
    assert response.status_code == 201, response.text
    created = response.json()
    identity = created["detector_id"]
    assert client.post(url, json=body(aggregate), headers=headers).json() == created
    card = client.get(f"{url}/{identity}").json()
    assert card["execution_state"] == "created" and card["model_state"] == "waiting"
    assert card["allow_empty_incomplete"] is False
    assert card["include_empty_windows"] is False and card["allow_warmup_gaps"] is False
    assert card["backlog"] is None and card["lag_seconds"] is None and card["warmup"] is None
    assert card["feature_keys"] == ["n"] and card["config"]["dimensions"] == 1
    assert client.post(f"{url}/{identity}/start", headers=headers).status_code == 202
    assert client.post(f"{url}/{identity}/stop", headers=headers, json={}).status_code == 200
    assert client.post(f"{url}/{identity}/stop", headers=headers, json={"config": {}}).status_code == 422
    for path, method, status in [(url, "post", "201"), (url, "get", "200"),
            (url + "/{detector_id}", "get", "200"), (url + "/{detector_id}/start", "post", "202"),
            (url + "/{detector_id}/stop", "post", "200")]:
        assert client.app.openapi()["paths"][path][method]["responses"][status]["content"]["application/json"]["schema"]["$ref"]
    # Authorization is checked before replay, including on a previously authorized session.
    with database.session_factory.begin() as session:
        session.get(User, actor).role_id = GUEST
    assert client.post(url, json=body(aggregate), headers=headers).status_code == 403
    for path in (url, f"{url}/{identity}"):
        assert client.get(path).status_code == 403
    for path in (url, f"{url}/{identity}/start", f"{url}/{identity}/stop"):
        assert client.post(path, json={} if path != url else body(aggregate), headers=headers).status_code == 403
    assert client.post("/api/v1/auth/logout", headers=headers).status_code == 200
    login(database, client, GUEST)
    assert client.get(url).status_code == 403


def test_mixed_detector_kinds_are_filtered_before_paging(database, catalog, aggregate, entity_aggregate):
    actor = uuid4()
    prefix = uuid4().hex
    for index in range(12):
        extra = {"kind": "entity", "history_k": 2} if index % 2 else {}
        payload = body(entity_aggregate if extra else aggregate, name=f"{prefix}-{index}", **extra)
        command(database, catalog, actor, "create", uuid4().hex, payload=payload)
    with database.session_factory() as session:
        api = build_detector_service(session, catalog)
        assert api.public_list(5, 0, name=prefix).total == 12
        for kind in ("general", "entity"):
            first = api.public_list(5, 0, name=prefix, kind=kind)
            second = api.public_list(5, 5, name=prefix, kind=kind)
            assert first.total == second.total == 6 and len(second.items) == 1
            assert len({item.id for item in first.items + second.items if item.kind == kind}) == 6


def test_entity_http_create_kind_filter_and_paged_status(database, entity_aggregate, client):
    aggregate = entity_aggregate
    _, headers = login(database, client)
    url = "/api/v1/detectors"
    payload = body(aggregate, kind="entity", history_k=2,
        config={"sample_size": 2, "output_after": 2, "trees": 4})
    assert client.post(url, json=body(aggregate), headers=headers).status_code == 409
    preview = client.post(url + "/history-check", json={
        key: value for key, value in payload.items() if key != "name"}, headers=headers)
    assert preview.status_code == 200, preview.text
    assert preview.json()["entity_history"]["k"] == 2
    created = client.post(url, json=payload, headers=headers)
    assert created.status_code == 201, created.text
    identity = created.json()["detector_id"]
    entity_page = client.get(url, params={"kind": "entity"}).json()
    assert entity_page["total"] == 1 and entity_page["items"][0]["id"] == identity
    assert client.get(url, params={"kind": "general"}).json()["total"] == 0
    card = client.get(f"{url}/{identity}")
    assert card.status_code == 200, card.text
    assert card.json()["kind"] == "entity"
    assert card.json()["history_k"] == 2 and card.json()["config"]["dimensions"] == 2
    status = client.get(f"{url}/{identity}/entities", params={"limit": 1})
    assert status.status_code == 200 and status.json() == {
        "total": 0, "limit": 1, "offset": 0, "items": []}


def test_adaptation_http_preserves_old_create_receipts(database, catalog, aggregate, client):
    url = "/api/v1/detectors"
    actor, headers = login(database, client)
    key = headers["Idempotency-Key"]
    old_payload = body(aggregate, accelerated=False, step_seconds=None,
                       config={"trees": 100, "sample_size": 256, "output_after": 256, "seed": 42})
    with database.session_factory() as session:
        identity = build_detector_service(session, catalog).create(aggregate, actor, old_payload["name"])
    with database.session_factory.begin() as session:
        SqlAlchemyDetectorRepository(session).receipt(actor, "create", key,
            digest({"target": str(aggregate), "payload": old_payload}), identity)

    assert client.post(url, json=body(aggregate), headers=headers).json()["detector_id"] == str(identity)
    default = body(aggregate, config={"adaptation_mode": "adaptive", "adaptation_speed": "standard"})
    assert client.post(url, json=default, headers=headers).json()["detector_id"] == str(identity)
    old_config = client.get(f"{url}/{identity}").json()["config"]
    assert (old_config["adaptation_mode"], old_config["adaptation_speed"], old_config["time_decay"]) == (
        "adaptive", "standard", 1 / 256)
    fast = body(aggregate, config={"adaptation_speed": "fast"})
    assert client.post(url, json=fast, headers=headers).status_code == 409
    new_headers = {**headers, "Idempotency-Key": "adaptation-fast"}
    created = client.post(url, json=fast, headers=new_headers)
    assert created.status_code == 201, created.text
    assert client.post(url, json=fast, headers=new_headers).json() == created.json()
    assert client.post(url, json=default, headers=new_headers).status_code == 409
    config = client.get(f"{url}/{created.json()['detector_id']}").json()["config"]
    assert (config["adaptation_mode"], config["adaptation_speed"], config["time_decay"]) == (
        "adaptive", "fast", 2 / 256)


@pytest.mark.parametrize("changes", [
    {"name": " "}, {"name": "n" * 201}, {"accelerated": 1}, {"step_seconds": True},
    {"step_seconds": 1}, {"accelerated": True}, {"accelerated": True, "step_seconds": 11},
    {"accelerated": True, "step_seconds": 1.5}, {"accelerated": True, "step_seconds": "1"},
    {"config": {"trees": True}}, {"config": {"sample_size": 1}}, {"config": {"trees": 0}},
    {"config": {"seed": 2**63}}, {"config": {"trees": 2**40}}, {"config": {"dimensions": 1}},
    {"owner": "x"}, {"dimensions": 1}, {"config": {"output_after": 5000}},
    {"config": {"adaptation_mode": "fixed", "adaptation_speed": "fast"}},
    {"config": {"time_decay": 0.1}},
])
def test_strict_http_creation(database, aggregate, client, changes):
    _, headers = login(database, client)
    response = client.post("/api/v1/detectors", json=body(aggregate, **changes), headers=headers)
    assert response.status_code == 422, response.text


def test_history_check_http_requires_permission_and_never_creates(database, aggregate, client):
    url = "/api/v1/detectors/history-check"
    payload = {"aggregate_id": str(aggregate), "config": {"seed": -(2**63)}}
    assert client.post(url, json=payload).status_code == 401
    _, headers = login(database, client, GUEST)
    assert client.post(url, json=payload, headers=headers).status_code == 403
    assert client.post("/api/v1/auth/logout", headers=headers).status_code == 200
    _, headers = login(database, client)
    assert client.post(url, json=payload).status_code == 403
    response = client.post(url, json=payload, headers={"X-CSRF-Token": headers["X-CSRF-Token"]})
    assert response.status_code == 200, response.text
    result = response.json()
    assert (result["status"], result["reason"]["code"]) == ("unsuitable", "history_insufficient")
    assert result["required_windows"] == 512 and result["available"] == [] and not result["coverage_ok"]
    assert client.post(url, json={**payload, "history_mode": "manual"}, headers=headers).status_code == 422
    with database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(Detector).where(Detector.aggregate_id == aggregate)) == 0


def test_http_filters_errors_keys_and_safe_envelope(database, aggregate, client):
    _, headers = login(database, client)
    url = "/api/v1/detectors"
    for key in ("", "   ", "x" * 201):
        assert client.post(url, json=body(aggregate), headers={**headers, "Idempotency-Key": key}).status_code == 422
    assert client.post(url, json=body(aggregate), headers={"X-CSRF-Token": headers["X-CSRF-Token"]}).status_code == 422
    identities = []
    for step in (None, 10, 5):
        response = client.post(url, headers={**headers, "Idempotency-Key": uuid4().hex},
            json=body(aggregate, **({"accelerated": True, "step_seconds": step} if step else {})))
        assert response.status_code == 201, response.text
        identities.append(response.json()["detector_id"])
    for query in ("limit=101", "offset=100001", "execution_state=bogus", "aggregate_id=bad"):
        assert client.get(f"{url}?{query}").status_code == 422
    page = client.get(url, params={"aggregate_id": str(aggregate), "execution_state": "created", "limit": 1}).json()
    assert page["total"] == 3 and len(page["items"]) == 1 and page["items"][0]["id"] == identities[-1]
    second = client.get(url, params={"aggregate_id": str(aggregate), "offset": 1, "limit": 1}).json()
    assert second["items"][0]["id"] == identities[-2]
    for response in (client.get(f"{url}/{uuid4()}"), client.post(f"{url}/{uuid4()}/start", headers=headers)):
        assert response.status_code == 404
        assert set(response.json()) == {"code", "message", "request_id", "details"}
        assert response.headers["X-Request-ID"] == response.json()["request_id"]


def test_failed_worker_attempt_and_replay_do_not_restart(database, catalog, aggregate, client, monkeypatch):
    _, headers = login(database, client)
    url = "/api/v1/detectors"
    identity = UUID(client.post(url, json=body(aggregate), headers=headers).json()["detector_id"])
    start = client.post(f"{url}/{identity}/start", headers=headers).json()
    # Genuine coordinator/control/history scenario. No JVM is needed to prove insufficient history.
    lock = DetectorSessionLock(os.environ["TEST_DATABASE_URL"])
    try:
        pid = lock.acquire()
        assert pid is not None
        with database.session_factory() as session:
            api = build_detector_service(session, catalog)
            api.owner = api.acquire_owner(uuid4(), pid)
            monkeypatch.setattr(api.models, "warmup", lambda *_: pytest.fail("HTTP/history started JVM"))
            api.begin_start(identity)
            assert client.get(f"{url}/{identity}").json()["execution_state"] == "starting"
            api.prepare_warmup(identity)
        card = client.get(f"{url}/{identity}").json()
        assert card["execution_state"] == "failed" and card["reason"]["code"] == "history_insufficient"
        assert client.post(f"{url}/{identity}/start", headers=headers).json() == start
        assert client.get(f"{url}/{identity}").json() == card
        with database.session_factory.begin() as session:
            row = session.get(Aggregate, aggregate)
            row.state = "deleted"
        assert client.post(url, json=body(aggregate), headers=headers).status_code == 201
        assert client.post(f"{url}/{identity}/start", headers={**headers, "Idempotency-Key": "new"}).status_code == 409
        assert client.get(f"{url}/{identity}").status_code == 200
    finally:
        lock.close()


def test_read_projection_excludes_vectors_and_preserves_revision(database, catalog, aggregate):
    identity = command(database, catalog, uuid4(), "create", "projection", payload=body(aggregate))["detector_id"]
    with database.session_factory.begin() as session:
        row = session.get(Detector, identity)
        row.checkpoint = {"secret": "never-public", "padding": "x" * 1000000}
        row.revision += 1
    statements = []
    def observe(connection, cursor, statement, parameters, context, many):
        statements.append(statement)
    event.listen(database.engine, "before_cursor_execute", observe)
    try:
        with database.session_factory() as session:
            api = build_detector_service(session, catalog)
            card = api.public_card(identity)
            assert api.public_card(identity) == card
            assert api.public_list(10, 0, aggregate).items[0].id == identity
    finally:
        event.remove(database.engine, "before_cursor_execute", observe)
    assert "never-public" not in card.model_dump_json()
    assert all("checkpoint" not in sql and "features" not in sql for sql in statements)
    assert card.revision == 1


def test_command_migration_preserves_old_data_and_roles(isolated_migration_database):
    url, database = isolated_migration_database
    _create_aggregate(database)
    env = {**os.environ, "DATABASE_URL": url}
    env.pop("DATABASE_URL_FILE", None)
    with database.session_factory() as session:
        before = session.execute(text("SELECT id,checkpoint,execution_state,execution_generation FROM logs.detectors ORDER BY id")).all()
        roles = {row.id: list(row.permissions) for row in session.scalars(select(Role))}
    refused = subprocess.run([sys.executable, "-B", "-m", "alembic", "downgrade", "0019_detector_worker"],
        env=env, capture_output=True, text=True, check=False)
    assert refused.returncode != 0 and "explicit data-preserving migration" in refused.stderr
    for args in (["upgrade", "head"], ["check"]):
        subprocess.run([sys.executable, "-m", "alembic", *args], env=env, check=True)
    with database.session_factory() as session:
        assert session.execute(text("SELECT id,checkpoint,execution_state,execution_generation FROM logs.detectors ORDER BY id")).all() == before
        for row in session.scalars(select(Role)):
            assert set(row.permissions) == set(roles[row.id])
        assert {"detectors.read", "detectors.write"} <= set(session.get(Role, ADMIN).permissions)
        assert not {"detectors.read", "detectors.write"} & set(session.get(Role, GUEST).permissions)


def test_diagnostics_warmup_windows_recovery_and_timezone(database, catalog, aggregate):
    # The archive-skipping projection is the compatibility path for saved plans.
    with database.session_factory() as session:
        identity = build_detector_service(session, catalog).create(
            aggregate, uuid4(), "Detector", accelerated=True, step=1)
    with database.session_factory.begin() as session:
        d = session.get(Detector, identity)
        a = session.get(Aggregate, aggregate)
        s = session.get(AggregateSchedule, a.schedule_id)
        anchor, schedule_id = s.anchor_utc, s.id
        at = anchor + timedelta(seconds=300)
        inputs = [{"start": (anchor + timedelta(seconds=i)).isoformat(),
            "end": (anchor + timedelta(seconds=i + 10)).isoformat(),
            "completeness": "complete", "ml_input": ["private-vector" * 10000], "exact": [123]} for i in range(8)]
        attempt_id = uuid4()
        session.add(DetectorWarmup(id=attempt_id, detector_id=identity, cutoff=at,
            plan={"count": 8}, inputs=inputs, inputs_hash="f" * 64,
            status="prepared", reason=None, created_at=at))
        session.flush()
        d.active_attempt_id, d.state, d.execution_state = attempt_id, "warming", "starting"
        d.revision += 1
        d.last_failure = {"code": "resource_limit", "at": at.isoformat(), "start_request_id": None,
            "details": {"factor": "model_seconds", "secret": "never-public"}}
    with database.session_factory() as session:
        api = build_detector_service(session, catalog)
        warming = api.public_card(identity)
        assert warming.warmup.materialized_windows == warming.warmup.eligible_windows == 8
        assert warming.warmup.materialized_coverage_seconds == warming.warmup.eligible_coverage_seconds == 17
        assert warming.warmup.readiness == "warming" and warming.warmup.required_windows == 512
        assert not warming.accelerated_used and warming.backlog is None
    with database.session_factory.begin() as session:
        d = session.get(Detector, identity)
        d.state, d.execution_state, d.reason = "ready", "running", None
        d.evaluation_start_index, d.consumed_index, d.evaluated_index = 0, 2, 1
        d.accelerated_used = True
        d.revision += 1
        for index, kind in [(1, "evaluated"), (2, "skipped")]:
            left = anchor + timedelta(seconds=index * 10)
            right = left + timedelta(seconds=10)
            point_id = uuid4()
            session.add(AggregateClosure(origin_point_id=point_id, aggregate_id=aggregate,
                schedule_id=schedule_id, source_identity=uuid4(), window_index=index,
                start_utc=left, end_utc=right, time_basis="event_time", origin="online",
                snapshot_reference_at=right, closed_at=right + timedelta(seconds=1),
                close_not_before_at=right + timedelta(seconds=10), payload_state="present", point_kind="working"))
            session.flush()
            session.add(WorkingWindowPoint(id=point_id, schedule_id=schedule_id, window_index=index,
                start_utc=left, end_utc=right, scheduled_at=right, actual_started_at=right,
                actual_completed_at=right + timedelta(seconds=1), event_count=0, completeness="unknown",
                completeness_reason="unknown", evidence_refs={}, features=[{"private-vector": 1}], time_basis="event_time"))
            session.flush()
            session.add(DetectorOutcome(id=uuid4(), detector_id=identity, working_point_id=point_id,
                window_index=index, revision=2, kind=kind, reason="coverage:unknown" if kind == "skipped" else None,
                data={"actual_started_at": at.isoformat(), "actual_completed_at": at.isoformat(),
                    "late": True, "result": {"secret": "never-public"}}))
        for index in range(30):
            session.add(DetectorRecovery(id=uuid4(), detector_id=identity, first_index=index,
                last_index=index, started_at=at + timedelta(seconds=index), coordinator_generation=0,
                reason="manual_resume" if index == 29 else "crash_recovery"))
        a = session.get(Aggregate, aggregate)
        a.skipped_ranges = [{"reason": "intentional_archive", "start_utc": (anchor + timedelta(seconds=i * 10)).isoformat(),
            "end_utc": (anchor + timedelta(seconds=j * 10)).isoformat()} for i, j in [(3, 5), (5, 7)]]
    cards = []
    for zone in ("UTC", "Asia/Yekaterinburg", "America/New_York"):
        with database.session_factory() as session:
            session.execute(select(func.set_config("TimeZone", zone, False)))
            session.commit()
            api = build_detector_service(session, catalog)
            read = api.repository.public_context
            def fixed(*args, read=read):
                context = read(*args)
                context["now"] = at
                return context
            api.repository.public_context = fixed
            cards.append(api.public_card(identity))
    assert cards[0] == cards[1] == cards[2]
    card = cards[0]
    assert card.last_consumed.index == 2 and card.last_consumed.kind == "skipped"
    assert card.last_consumed.evaluation_completed_at is None
    assert card.last_evaluated.index == 1 and card.last_evaluated.evaluation_completed_at is not None
    assert card.next_scheduled_at == anchor + timedelta(seconds=80)
    assert card.next_close_not_before_at == anchor + timedelta(seconds=90)
    assert card.backlog == 22 and card.lag_seconds == 210
    assert card.recovery.first_index == 29 and card.recovery.reason == "manual_resume"
    assert card.reason is None or card.reason.code == "working_point_pending"
    assert card.last_failure.reason.factor == "model_seconds"
    assert "private-vector" not in card.model_dump_json() and "never-public" not in card.model_dump_json()


def test_list_all_states_and_archived_deleted_history(database, catalog, aggregate):
    states = ["created", "requested", "starting", "running", "stopped", "failed", "terminated"]
    for state in states:
        identity = command(database, catalog, uuid4(), "create", state, payload=body(aggregate))["detector_id"]
        with database.session_factory.begin() as session:
            d = session.get(Detector, identity)
            d.execution_state = state
            d.revision += 1
    with database.session_factory() as session:
        api = build_detector_service(session, catalog)
        page = api.public_list(100, 0, aggregate)
        assert page.total == 7 and {item.execution_state for item in page.items} == set(states)
        for state in states:
            assert api.public_list(100, 0, aggregate, state).total == 1
        identity = page.items[0].id
    for state in ("archived", "deleted"):
        with database.session_factory() as session:
            build_aggregate_service(session, catalog).lifecycle(aggregate, "archive" if state == "archived" else "delete", uuid4())
        with database.session_factory() as session:
            assert build_detector_service(session, catalog).public_card(identity).aggregate_state == state
        with pytest.raises(DomainError) as error:
            command(database, catalog, uuid4(), "start", "inactive", identity)
        assert error.value.status_code == 409


def test_delete_competes_with_command_and_replay(database, catalog, aggregate):
    actor = uuid4()
    created = command(database, catalog, actor, "create", "create", payload=body(aggregate))
    identity = created["detector_id"]
    def remove():
        with database.session_factory() as session:
            build_aggregate_service(session, catalog).lifecycle(aggregate, "delete", actor)
    def start():
        try:
            return command(database, catalog, actor, "start", "start", identity)
        except DomainError as error:
            assert error.status_code == 409
            return None
    with ThreadPoolExecutor(max_workers=2) as executor:
        deletion, starting = executor.submit(remove), executor.submit(start)
        deletion.result(timeout=10)
        receipt = starting.result(timeout=10)
    with database.session_factory() as session:
        d = session.get(Detector, identity)
        assert d.execution_state == "terminated"
        generation = d.execution_generation
    assert command(database, catalog, actor, "create", "create", payload=body(aggregate)) == created
    if receipt:
        assert command(database, catalog, actor, "start", "start", identity) == receipt
    command(database, catalog, actor, "stop", "after-delete", identity)
    with database.session_factory() as session:
        assert session.get(Detector, identity).execution_generation == generation


def test_http_does_not_invoke_model_and_expired_session_is_unauthorized(database, aggregate, client, monkeypatch):
    from app.adapters.model_runtime import ModelRuntime
    from app.detection import model_process
    def forbidden(*args, **kwargs):
        pytest.fail("HTTP attempted a model subprocess")
    monkeypatch.setattr(ModelRuntime, "invoke", forbidden)
    monkeypatch.setattr(model_process.BoundedModelFactory, "restore", forbidden)
    monkeypatch.setattr(model_process.BoundedModelFactory, "warmup", forbidden)
    actor, headers = login(database, client)
    url = "/api/v1/detectors"
    response = client.post(url, json=body(aggregate), headers=headers)
    assert response.status_code == 201
    identity = response.json()["detector_id"]
    assert client.post(f"{url}/{identity}/start", headers=headers).status_code == 202
    assert client.get(f"{url}/{identity}").json()["execution_state"] == "requested"
    assert client.get(url).status_code == 200
    assert client.post(f"{url}/{identity}/stop", headers=headers).status_code == 200
    with database.session_factory.begin() as session:
        for row in session.scalars(select(AuthSession).where(AuthSession.user_id == actor)):
            past = datetime.now(UTC) - timedelta(hours=1)
            row.created_at = row.last_seen_at = past
            row.expires_at = past + timedelta(seconds=1)
    assert client.get(url).status_code == 401
    assert client.post(f"{url}/{identity}/start", headers=headers).status_code == 401


def test_sql_unique_scope_and_different_payload_race(database, catalog, aggregate):
    from sqlalchemy.exc import IntegrityError
    actor = uuid4()
    def create(name):
        try:
            return command(database, catalog, actor, "create", "conflicting", payload=body(aggregate, name=name))
        except DomainError as error:
            assert error.code == "idempotency_conflict"
            return None
    with ThreadPoolExecutor(max_workers=2) as executor:
        receipts = list(executor.map(create, ["A", "B"]))
    assert sum(item is not None for item in receipts) == 1
    with database.session_factory() as session:
        receipt = session.scalar(select(DetectorCommand).where(DetectorCommand.actor_id == actor))
        session.add(DetectorCommand(id=uuid4(), actor_id=actor, action="create", key="conflicting",
            fingerprint="a" * 64, detector_id=receipt.detector_id, recorded_at=datetime.now(UTC),
            execution_generation=0))
        with pytest.raises(IntegrityError) as error:
            session.flush()
        assert isinstance(error.value.orig, UniqueViolation)
        session.rollback()


def test_http_unknown_acknowledgement_resolves_same_key(database, catalog, aggregate, client):
    actor, headers = login(database, client)
    def uncertain_service(session=Depends(get_session)):
        api = build_detector_service(session, catalog)
        commit = api.uow.commit
        def uncertain():
            commit()
            raise RuntimeError("synthetic lost acknowledgement; never-public")
        api.uow.commit = uncertain
        return api
    client.app.dependency_overrides[get_detector_service] = uncertain_service
    response = client.post("/api/v1/detectors", json=body(aggregate), headers=headers)
    assert response.status_code == 503
    assert response.json()["details"]["outcome"] == "unknown"
    assert "never-public" not in response.text
    client.app.dependency_overrides.clear()
    receipt = client.post("/api/v1/detectors", json=body(aggregate), headers=headers)
    assert receipt.status_code == 201
    with database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(DetectorCommand).where(DetectorCommand.actor_id == actor)) == 1
        assert session.scalar(select(func.count()).select_from(Detector).where(Detector.aggregate_id == aggregate)) == 1


def test_command_key_timeout_is_safe_and_rolls_back(database, catalog, aggregate):
    actor = uuid4()
    with database.session_factory() as holder:
        build_detector_service(holder, catalog).repository.command(actor, "create", "locked")
        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(command, database, catalog, actor, "create", "locked", None, body(aggregate))
            with pytest.raises(DomainError) as error:
                future.result(timeout=10)
            assert error.value.code == "detector_unavailable" and error.value.status_code == 503
            assert "SQL" not in error.value.message
        holder.rollback()
    with database.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(Detector).where(Detector.aggregate_id == aggregate)) == 0
        assert session.scalar(select(func.count()).select_from(DetectorCommand).where(DetectorCommand.actor_id == actor)) == 0
    assert command(database, catalog, actor, "create", "locked", payload=body(aggregate))["detector_id"]


def test_empty_warmup_attempt_does_not_invent_progress(database, catalog, aggregate):
    identity = command(database, catalog, uuid4(), "create", "empty", payload=body(aggregate))["detector_id"]
    with database.session_factory.begin() as session:
        attempt_id = uuid4()
        at = datetime.now(UTC)
        session.add(DetectorWarmup(id=attempt_id, detector_id=identity, cutoff=at, plan={"count": 512},
            inputs=[], inputs_hash="f" * 64, status="preparing", reason=None, created_at=at))
        session.flush()
        d = session.get(Detector, identity)
        d.active_attempt_id, d.execution_state, d.state = attempt_id, "starting", "warming"
        d.revision += 1
    with database.session_factory() as session:
        card = build_detector_service(session, catalog).public_card(identity)
    assert card.warmup is None and card.backlog is None and card.lag_seconds is None
