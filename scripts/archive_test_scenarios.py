"""Real Fluent Bit/Kafka/PostgreSQL archive check in the existing isolated profile."""

import http.cookiejar
import json
import ssl
import time
import urllib.request
from uuid import UUID

from sqlalchemy import create_engine, text


def configure_production_source(env, password, topic):
    """Enable the real TLS agent source before Fluent Bit sends its event."""
    port = env["HTTPS_BIND"].split(":")[1]
    origin = f"https://localhost:{port}"
    context = ssl.create_default_context(cafile=env["KAFKA_CA_FILE"])
    opener = urllib.request.build_opener(
        urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()),
        urllib.request.HTTPSHandler(context=context))

    def call(method, path, payload=None, csrf=None):
        headers = {"Content-Type": "application/json"} if payload is not None else {}
        if csrf:
            headers["X-CSRF-Token"] = csrf
        request = urllib.request.Request(origin + path, method=method, headers=headers,
            data=json.dumps(payload).encode() if payload is not None else None)
        with opener.open(request, timeout=20) as response:
            if response.status not in {200, 201}:
                raise RuntimeError(f"Archive source setup returned {response.status}")
            return json.load(response)

    login = call("POST", "/api/v1/auth/local/login",
                 {"username": "task21admin", "password": password})
    csrf = login.get("csrf_token")
    if not csrf:
        raise RuntimeError("Archive source setup login has no CSRF token")
    sources = call("GET", "/api/v1/sources")
    matches = [item for item in sources["items"] if item["topic_name"] == topic]
    if len(matches) != 1 or matches[0]["is_enabled"]:
        raise RuntimeError("TLS agent source is missing or unexpectedly enabled")
    source_id = matches[0]["id"]
    rule = {"format_version": 1, "variants": [{
        "key": "plain", "priority": 1,
        "when": {"kind": "contains", "value": "task21"},
        "blocks": [{"key": "message", "kind": "map_ecs", "target": "message",
                    "source": {"ref": "log"}, "required": True}],
    }]}
    normalizer = call("POST", "/api/v1/normalizers",
                      {"name": "Task 48 production archive normalizer", "rule": rule}, csrf)
    root = f"/api/v1/sources/{source_id}"
    assigned = call("PUT", root + "/normalizer", {"normalizer_id": normalizer["id"]}, csrf)
    if assigned["normalizer_id"] != normalizer["id"]:
        raise RuntimeError("TLS source did not accept the archive normalizer")
    enabled = call("POST", root + "/enable", csrf=csrf)
    if not enabled["is_enabled"]:
        raise RuntimeError("TLS source did not enable for archive ingestion")
    print("Production TLS archive source enabled through API", flush=True)

VERIFY = '''
import os
from uuid import UUID, uuid4
from datetime import timedelta
from sqlalchemy import select
from app.adapters.wal_bootstrap import read_setting
from app.adapters.event_archive_files import ArchiveFileStore
from app.config import settings
from app.core.errors import DomainError
from app.db import Database
from app.ecs import PackagedEcsCatalog
from app.models import EventArchiveEvent, ParsedLog
from app.repositories.sqlalchemy.event_archive import SqlAlchemyEventArchiveRepository
from app.repositories.sqlalchemy.events import SqlAlchemyEventQueryRepository
from app.schemas.events import EventSearchRequest
from app.services.implementations.event_archive import EventArchiveServiceImpl
from app.services.implementations.event_archive_deletion import EventArchiveDeletionServiceImpl
from app.services.implementations.events import PostgreSqlEventQueryProvider
source = UUID(os.environ["TASK48_SOURCE"])
event_id = UUID(os.environ["TASK48_EVENT"])
phase = os.environ["TASK48_PHASE"]
database = Database(read_setting("DATABASE_URL"))
try:
    with database.session_factory() as session:
        repository = SqlAlchemyEventArchiveRepository(session)
        archive = EventArchiveServiceImpl(repository, ArchiveFileStore(settings.archive_root),
                                          allow_release=phase in {"release", "delete"})
        provider = PostgreSqlEventQueryProvider(
            SqlAlchemyEventQueryRepository(session), PackagedEcsCatalog.load(),
            "task48-isolated-id", archive)
        opaque = provider.ids.encode(event_id)
        if phase in {"hot", "mixed", "archived"}:
            card = provider.get(source, opaque)
            assert card.details.raw == os.environ["TASK48_RAW"]
            rows = provider.search(source, EventSearchRequest()).items
            assert sum(provider.ids.decode(row.id) == event_id for row in rows) == 1
            assert (repository.locator(source, event_id) is not None) == (phase != "hot")
            if phase == "mixed":
                assert session.get(ParsedLog, event_id) is not None
            if phase == "archived":
                assert session.get(ParsedLog, event_id) is None
        elif phase == "queue_delete":
            locator = repository.locator(source, event_id)
            assert locator is not None
            stamp = locator[0].event_time
            deletion = EventArchiveDeletionServiceImpl(repository, ArchiveFileStore(settings.archive_root))
            preview = deletion.preview(source, stamp, stamp + timedelta(microseconds=1))
            assert preview.event_count == 1
            result = deletion.confirm(uuid4(), "task50-e2e", preview, defer=True)
            assert result.status == "pending" and result.selected_count == 1
            assert provider.get(source, opaque).details.raw == os.environ["TASK48_RAW"]
        elif phase == "deleted":
            try:
                provider.get(source, opaque)
            except DomainError as error:
                assert error.code == "event_deleted"
            else:
                raise AssertionError("deleted event remained visible")
            assert all(provider.ids.decode(row.id) != event_id
                       for row in provider.search(source, EventSearchRequest()).items)
        else:
            raise ValueError(phase)
        print("archive e2e phase passed:", phase, flush=True)
finally:
    database.dispose()
'''


def verify_archive_lifecycle(compose, project, env, run, source, event_id, command,
                             *, password, raw, production, services, record_volumes):
    """Use the same source created by the real agent, then exercise both mounts."""
    source, event_id = UUID(str(source)), UUID(str(event_id))
    archive_compose = [*compose, "--profile", "archive"]

    def database_rows(sql, parameters=None):
        parameters = parameters or {}
        if production:
            code = (
                "import json; from sqlalchemy import create_engine,text; "
                "from app.adapters.wal_bootstrap import read_setting; "
                "engine=create_engine(read_setting('DATABASE_URL')); "
                "connection=engine.connect(); "
                f"rows=connection.execute(text({sql!r}),json.loads({json.dumps(parameters, default=str)!r})).all(); "
                "connection.close(); engine.dispose(); "
                "print(json.dumps([list(row) for row in rows],default=str))"
            )
            output = command([*archive_compose, "exec", "-T", "api", "python", "-c", code],
                             env=env, capture=True)
            return json.loads(output)
        engine = create_engine(env["TEST_DATABASE_URL"])
        try:
            with engine.connect() as connection:
                return [list(row) for row in connection.execute(text(sql), parameters).all()]
        finally:
            engine.dispose()

    def phase(name, service="api"):
        action = "run" if service == "archive-worker" else "exec"
        flags = ["--rm", "--no-deps", "--user", "10001:10001"] if action == "run" else ["-T"]
        command([*archive_compose, action, *flags,
                 "-e", f"TASK48_SOURCE={source}", "-e", f"TASK48_EVENT={event_id}",
                 "-e", f"TASK48_RAW={raw}",
                 "-e", f"TASK48_PHASE={name}", service, "python", "-c", VERIFY],
                env=env, timeout=120)

    def api_card(opaque=None):
        port = (env["HTTPS_BIND"] if production else env["PROXY_BIND"]).split(":")[1]
        origin = f"{'https' if production else 'http'}://localhost:{port}"
        context = ssl.create_default_context(cafile=env["KAFKA_CA_FILE"]) if production else None
        opener = urllib.request.build_opener(
            urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()),
            urllib.request.HTTPSHandler(context=context))
        csrf = None

        def call(path, payload=None):
            headers = {"Content-Type": "application/json"} if payload is not None else {}
            if payload is not None and csrf:
                headers["X-CSRF-Token"] = csrf
            request = urllib.request.Request(origin + path,
                data=json.dumps(payload).encode() if payload is not None else None,
                headers=headers)
            with opener.open(request, timeout=20) as response:
                if response.status != 200:
                    raise RuntimeError(f"Archive HTTP API returned {response.status}")
                return json.load(response)

        login = call("/api/v1/auth/local/login", {"username": "task21admin", "password": password})
        if not login.get("csrf_token"):
            raise RuntimeError("Archive HTTP API login has no CSRF token")
        csrf = login["csrf_token"]
        root = f"/api/v1/events/sources/{source}"
        if opaque is None:
            listing = call(root + "/search", {})
            matches = [item["id"] for item in listing["items"]]
            if len(matches) != 1:
                raise RuntimeError(f"Expected one archived API event, got {len(matches)}")
            opaque = matches[0]
        card = call(root + "/events/" + opaque)
        if card["details"]["raw"] != raw or card["id"] != opaque:
            raise RuntimeError("Archive HTTP API changed the event identity or raw content")
        return opaque

    def volume_ids():
        names = (f"{project}_postgres_data", f"{project}_archive_data")
        result = command(["docker", "volume", "inspect", "--format", "{{.Name}}:{{.Mountpoint}}", *names],
                         env=env, capture=True)
        lines = set(result.splitlines())
        if len(lines) != 2 or any(not any(line.startswith(name + ":") for line in lines) for name in names):
            raise RuntimeError("Archive restart did not find both owned volumes")
        return lines

    phase("hot")
    command([*archive_compose, "up", "-d", "--wait", "archive-worker"], env=env)
    worker_id = command([*archive_compose, "ps", "-q", "archive-worker"], env=env, capture=True).strip()
    api_id = command([*archive_compose, "ps", "-q", "api"], env=env, capture=True).strip()
    if not worker_id or not api_id:
        raise RuntimeError("Archive worker or API is unavailable")
    worker = json.loads(command(["docker", "inspect", worker_id], env=env, capture=True))[0]
    api = json.loads(command(["docker", "inspect", api_id], env=env, capture=True))[0]
    def archive_mount(container):
        mounts = [mount for mount in container["Mounts"]
                  if mount["Destination"] == "/var/lib/diploma/archive"]
        if len(mounts) != 1 or mounts[0]["Name"] != f"{project}_archive_data":
            raise RuntimeError("Archive volume is not the owned Compose volume")
        return mounts[0]["RW"]
    if not archive_mount(worker) or archive_mount(api):
        raise RuntimeError("Archive worker must have writable volume and API read-only volume")
    if production:
        secret_check = ("import os,pathlib; from app.adapters.wal_bootstrap import read_setting; "
                        "path=pathlib.Path('/run/secrets/database_url'); "
                        "assert os.getenv('DATABASE_URL') == ''; "
                        "assert os.getenv('DATABASE_URL_FILE') == str(path); "
                        "assert path.is_file() and read_setting('DATABASE_URL') == path.read_text().strip(); "
                        "assert read_setting('DATABASE_URL').endswith('/diploma_test')")
        command([*archive_compose, "exec", "-T", "archive-worker", "python", "-c", secret_check],
                env=env)
        print("Production archive worker DATABASE_URL_FILE verified", flush=True)
    query = (
        "import os; from sqlalchemy import create_engine,text; "
        "from app.adapters.wal_bootstrap import read_setting; "
        "engine=create_engine(read_setting('DATABASE_URL')); "
        "print(engine.connect().execute(text("
        "\"SELECT count(*) FROM logs.event_archive_events "
        "WHERE source_identity=:source AND event_id=:event\""
        "), {'source':os.environ['TASK48_SOURCE'], "
        "'event':os.environ['TASK48_EVENT']}).scalar_one())"
    )
    engine = create_engine(env["TEST_DATABASE_URL"]) if not production else None
    try:
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            if production:
                found = int(command([*archive_compose, "exec", "-T",
                    "-e", f"TASK48_SOURCE={source}", "-e", f"TASK48_EVENT={event_id}",
                    "api", "python", "-c", query], env=env, capture=True).strip())
            else:
                with engine.connect() as connection:
                    found = connection.execute(text(
                        "SELECT count(*) FROM logs.event_archive_events "
                        "WHERE source_identity=:source AND event_id=:event"
                    ), {"source": source, "event": event_id}).scalar_one()
            if found == 1:
                break
            time.sleep(1)
        else:
            raise RuntimeError("Real Fluent Bit event was not copied to the archive")
    finally:
        if engine is not None:
            engine.dispose()
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        hot_count = database_rows(
            "SELECT count(*) FROM logs.parsed_logs WHERE id=:event", {"event": event_id})[0][0]
        if hot_count == 0:
            break
        time.sleep(1)
    else:
        raise RuntimeError("Archive worker did not release the confirmed hot event")
    command([*archive_compose, "stop", "archive-worker"], env=env)
    phase("archived")
    opaque = api_card()
    volumes = volume_ids()
    record_volumes(project, env, run)
    command([*archive_compose, "down", "--remove-orphans"], env=env)
    if volume_ids() != volumes:
        raise RuntimeError("Archive restart removed or replaced a persistent volume")
    command([*archive_compose, "up", "-d", "--wait", *services], env=env)
    command([*archive_compose, "up", "-d", "--wait", "archive-worker"], env=env)
    if volume_ids() != volumes:
        raise RuntimeError("Archive restart replaced a persistent volume")
    phase("archived")
    api_card(opaque)
    print("Archive PostgreSQL/volume restart kept the same API event ID and raw content", flush=True)
    command([*archive_compose, "stop", "archive-worker"], env=env)
    phase("queue_delete", "archive-worker")
    command([*archive_compose, "up", "-d", "--wait", "archive-worker"], env=env)
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        state = database_rows(
            "SELECT status, freed_file_bytes FROM logs.event_archive_deletions "
            "WHERE idempotency_key='task50-e2e'")
        retired = database_rows(
            "SELECT count(*) FROM logs.event_archive_parts "
            "WHERE retired_by_operation_id IS NOT NULL")[0][0]
        if state and state[0][0] == "completed" and state[0][1] > 0 and retired == 0:
            break
        time.sleep(1)
    else:
        raise RuntimeError("Archive worker did not physically complete queued deletion")
    command([*archive_compose, "stop", "archive-worker"], env=env)
    phase("deleted")
    print(f"Archive lifecycle passed for real Fluent Bit event {event_id} in {project}", flush=True)
