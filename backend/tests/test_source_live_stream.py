"""Bounded, source-scoped updates for the managed source card."""

import asyncio
import json
from datetime import UTC, datetime
from threading import BoundedSemaphore
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi import HTTPException

from app import dependencies
from app.api.v1.endpoints import ingest_telemetry as endpoint
from app.core.errors import DomainError
from app.services.implementations.ingest_telemetry import IngestTelemetryReadService


class _Repository:
    def __init__(self):
        self.calls = []

    def series(self, source_id, granularity, start, end, after, limit):
        self.calls.append((source_id, granularity, start, end, after, limit))
        return [SimpleNamespace(bucket=start, values={"pending": {"state": "known", "value": 3}})]


def test_live_reads_only_current_graph_buckets(monkeypatch):
    source_id = uuid4()
    repository = _Repository()
    service = IngestTelemetryReadService(repository)
    monkeypatch.setattr(service, "source", lambda requested, now: {"source_id": str(requested)})
    now = datetime(2026, 12, 8, 12, 34, 56, tzinfo=UTC)

    live = service.live(source_id, now)

    assert live["telemetry"] == {"source_id": str(source_id)}
    assert live["minute_point"]["at"] == "2026-12-08T12:34:00+00:00"
    assert live["hour_point"]["at"] == "2026-12-08T12:00:00+00:00"
    assert [call[1] for call in repository.calls] == ["minute", "hour"]
    assert all(call[0] == source_id and call[4:] == (None, 1) for call in repository.calls)


class _Request:
    def __init__(self):
        self.app = SimpleNamespace(state=SimpleNamespace(
            database=SimpleNamespace(session_factory=object()),
            settings=SimpleNamespace(session_cookie_name="sid"),
        ))
        self.cookies = {"sid": "test-session"}

    async def is_disconnected(self):
        return False


def _event(frame):
    lines = frame.splitlines()
    return lines[0], json.loads(lines[1].removeprefix("data: "))


def test_stream_sends_one_source_changes_and_releases_slot(monkeypatch):
    source_id, other_id = uuid4(), uuid4()
    observed = []
    calls = 0

    def snapshot(_database, requested):
        nonlocal calls
        calls += 1
        observed.append(requested)
        if calls == 3:
            return None
        return {
            "telemetry": {"source_id": str(requested), "measured_at": str(calls)},
            "minute_point": None,
            "hour_point": None,
        }

    monkeypatch.setattr(endpoint, "_live_snapshot", snapshot)
    monkeypatch.setattr(endpoint, "authorize_live_source_telemetry", lambda *_args: None)
    monkeypatch.setattr(endpoint, "STREAM_INTERVAL_SECONDS", 0)
    monkeypatch.setattr(endpoint, "_stream_slots", BoundedSemaphore(1))

    async def exercise():
        response = endpoint.source_stream(source_id, _Request())
        first = _event(await anext(response.body_iterator))
        assert first[0] == "event: update"
        assert first[1]["telemetry"]["source_id"] == str(source_id)
        with pytest.raises(HTTPException) as limited:
            endpoint.source_stream(other_id, _Request())
        assert limited.value.status_code == 429
        second = _event(await anext(response.body_iterator))
        assert second[0] == "event: update"
        assert second[1]["telemetry"]["measured_at"] == "2"
        gone = _event(await anext(response.body_iterator))
        assert gone == ("event: gone", {})
        await response.body_iterator.aclose()

    asyncio.run(exercise())
    assert observed == [source_id, source_id, source_id]
    assert endpoint._stream_slots.acquire(blocking=False)
    endpoint._stream_slots.release()


def test_stream_unknown_source_does_not_consume_slot(monkeypatch):
    source_id = uuid4()
    monkeypatch.setattr(endpoint, "_live_snapshot", lambda _database, _source_id: None)
    monkeypatch.setattr(endpoint, "authorize_live_source_telemetry", lambda *_args: None)
    monkeypatch.setattr(endpoint, "_stream_slots", BoundedSemaphore(1))
    with pytest.raises(HTTPException) as missing:
        endpoint.source_stream(source_id, _Request())
    assert missing.value.status_code == 404
    assert endpoint._stream_slots.acquire(blocking=False)
    endpoint._stream_slots.release()


def test_disconnect_before_stream_body_releases_slot(monkeypatch):
    source_id = uuid4()
    monkeypatch.setattr(endpoint, "_stream_slots", BoundedSemaphore(1))
    monkeypatch.setattr(endpoint, "authorize_live_source_telemetry", lambda *_args: None)
    monkeypatch.setattr(endpoint, "_live_snapshot", lambda _database, requested: {
        "telemetry": {"source_id": str(requested)}, "minute_point": None, "hour_point": None,
    })
    response = endpoint.source_stream(source_id, _Request())

    async def receive():
        return {"type": "http.disconnect"}

    async def send(_message):
        pass

    asyncio.run(response({"type": "http", "asgi": {"spec_version": "2.0"},
                          "method": "GET", "path": "/", "headers": []}, receive, send))
    assert endpoint._stream_slots.acquire(blocking=False)
    endpoint._stream_slots.release()


def test_stream_stops_after_session_loses_source_permission(monkeypatch):
    source_id = uuid4()
    checks = 0

    def authorize(_factory, _settings, _token):
        nonlocal checks
        checks += 1
        if checks > 1:
            raise DomainError("permission_denied", "Permission denied", 403)

    monkeypatch.setattr(endpoint, "authorize_live_source_telemetry", authorize)
    monkeypatch.setattr(endpoint, "_live_snapshot", lambda _database, requested: {
        "telemetry": {"source_id": str(requested)}, "minute_point": None, "hour_point": None,
    })
    monkeypatch.setattr(endpoint, "_stream_slots", BoundedSemaphore(1))
    monkeypatch.setattr(endpoint, "STREAM_INTERVAL_SECONDS", 0)
    monkeypatch.setattr(endpoint, "STREAM_AUTH_INTERVAL_SECONDS", 0)

    async def exercise():
        response = endpoint.source_stream(source_id, _Request())
        assert _event(await anext(response.body_iterator))[0] == "event: update"
        assert _event(await anext(response.body_iterator)) == ("event: access_lost", {})
        await response.body_iterator.aclose()

    asyncio.run(exercise())
    assert checks == 2
    assert endpoint._stream_slots.acquire(blocking=False)
    endpoint._stream_slots.release()


@pytest.mark.parametrize("permissions,status", [
    (None, 401),
    (set(), 403),
    ({"sources.read"}, None),
])
def test_stream_authorization_uses_current_session_and_closes_db(
        monkeypatch, permissions, status):
    closed = []

    class _Context:
        def __enter__(self):
            return object()

        def __exit__(self, _type, _value, _traceback):
            closed.append(True)

    principal = (object(), object(), SimpleNamespace(permissions=permissions)) if permissions is not None else None
    monkeypatch.setattr(dependencies, "build_auth_service", lambda _session, _settings: (
        SimpleNamespace(inspect_session=lambda token: principal if token == "test-session" else None)
    ))
    if status is None:
        dependencies.authorize_live_source_telemetry(_Context, object(), "test-session")
    else:
        with pytest.raises(DomainError) as error:
            dependencies.authorize_live_source_telemetry(_Context, object(), "test-session")
        assert error.value.status_code == status
    assert closed == [True]
