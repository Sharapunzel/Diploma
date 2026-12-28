"""Exercise the packaged Linux agent against a real isolated Compose HTTPS server."""

from __future__ import annotations

import hashlib
import hmac
import queue
import secrets
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from uuid import UUID, uuid4

import httpx
from sqlalchemy import func, select

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "backend"))

from app.cli import ADMIN_ROLE_ID
from app.core.security import hash_password
from app.db import Database
from app.models import (
    EventArchiveEvent,
    ManagedAgent,
    ManagedInput,
    ManagedSample,
    ManagedTopic,
    Normalizer,
    ParsedLog,
)
from app.repositories.sqlalchemy import SqlAlchemyUserRepository
from app.repositories.sqlalchemy.managed_agents import SqlAlchemyManagedAgentRepository
from app.services.implementations.events import LocalEventIdCodec
from app.services.implementations.managed_agents import ManagedAgentService

from managed_agent import __version__ as AGENT_VERSION

# The TASK-53 measurements and the original HTTPS scenarios use a fixed release.
BASELINE_VERSION = "0.1.8"


def _run(*args: str, input_text: str | None = None, timeout: int = 180) -> str:
    # Windows text pipes translate LF to CRLF; getpass in the Linux package
    # would then include the CR in the one-time registration code.
    payload = input_text.encode("utf-8") if input_text is not None else None
    result = subprocess.run(args, input=payload, capture_output=True,
                            check=False, timeout=timeout)
    stdout = result.stdout.decode("utf-8", errors="replace")
    stderr = result.stderr.decode("utf-8", errors="replace")
    if result.returncode:
        raise RuntimeError(f"installed agent command failed ({result.returncode}): "
                           + (stderr or stdout)[-1200:])
    return stdout.strip()


def _wait(label: str, condition, *, seconds: int = 120) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.5)
    raise RuntimeError(f"installed agent timed out: {label}")


def _setup(name: str, server: str, code: str, ca: str | None) -> tuple[int, str]:
    """Use a guest PTY for the real setup prompts without an argv secret or transcript."""
    process = subprocess.Popen(
        ["docker", "exec", "-i", name, "script", "-q", "-e", "-c",
         "stty -echo; /opt/diploma-managed-agent/managed-agent --state-dir /probe/state setup",
         "/dev/null"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, bufsize=0,
    )
    assert process.stdin is not None and process.stdout is not None
    output = bytearray()
    received: queue.Queue[bytes] = queue.Queue()

    def read_output() -> None:
        while chunk := process.stdout.read(1):
            received.put(chunk)

    reader = threading.Thread(target=read_output, daemon=True)
    reader.start()

    def answer(prompt: bytes, value: str) -> None:
        deadline = time.monotonic() + 45
        while prompt not in output:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("installed setup prompt timed out")
            try:
                output.extend(received.get(timeout=remaining))
            except queue.Empty as exc:
                raise TimeoutError("installed setup prompt timed out") from exc
        process.stdin.write((value + "\n").encode("utf-8"))
        process.stdin.flush()

    try:
        answer(b": ", server)
        answer(b"CA PEM]: ", "2" if ca else "1")
        if ca:
            answer(b"CA PEM: ", ca)
        answer(b"One-time registration code: ", code)
        result = process.wait(timeout=45)
    except Exception:
        process.kill()
        process.wait(timeout=10)
        raise
    finally:
        process.stdin.close()
        reader.join(timeout=2)
        while not received.empty():
            output.extend(received.get_nowait())
    return result, output.decode("utf-8", errors="replace").replace(code, "[redacted]")


def _cursor(name: str, input_id: UUID) -> str:
    path = f"/probe/state/fluent/{input_id.hex}/cursor.db"
    return _run("docker", "exec", name, "sqlite3", "-readonly", path,
                "SELECT name,inode,offset FROM in_tail_files ORDER BY name,inode;")


def _deb_name(version: str) -> str:
    return f"diploma-managed-agent_{version}+ubuntu2404_amd64.deb"


def _package(run: Path, *, version: str = BASELINE_VERSION) -> Path:
    source = ROOT / "dist" / "managed-agent"
    name = _deb_name(version)
    manifest = source / f"SHA256SUMS-{version}.txt"
    checks = {name: digest for digest, name in (
        line.split("  ", 1) for line in manifest.read_text(
            encoding="utf-8").splitlines() if line.strip()
    )}
    package = source / name
    digest = hashlib.sha256(package.read_bytes()).hexdigest()
    if not hmac.compare_digest(digest, checks[name]):
        raise RuntimeError("installed agent package manifest mismatch")
    staged = run / "managed-installed-package"
    staged.mkdir()
    shutil.copy2(package, staged / name)
    shutil.copy2(ROOT / "scripts" / "managed_agent_package_systemctl_stub.sh",
                 staged / "systemctl")
    return staged


def _https_package(run: Path, *, merged_path: bool) -> tuple[Path, str]:
    release = AGENT_VERSION if merged_path else BASELINE_VERSION
    return _package(run, version=release), release


def _install_agent(name: str, release: str) -> None:
    _run("docker", "exec", name, "sh", "-c",
         "apt-get update -qq >/tmp/apt.log 2>&1 && "
         "DEBIAN_FRONTEND=noninteractive apt-get install -y -qq "
         "--no-install-recommends passwd socat systemd util-linux sqlite3 >/tmp/apt.log 2>&1 && "
         "install -d /probe/bin && install -d -m 700 /probe/state && "
         "install -m 755 /probe/packages/systemctl /probe/bin/systemctl && "
         'PATH=/probe/bin:$PATH dpkg -i "$1" >/tmp/dpkg.log 2>&1 && '
         "printf 'ok installed HTTPS Tail\\n' > /tmp/managed-agent.log",
         "sh", f"/probe/packages/{_deb_name(release)}", timeout=300)
    version = _run("docker", "exec", name,
                   "/opt/diploma-managed-agent/managed-agent", "version")
    if version.partition(";")[0] != f"managed-agent {release}":
        raise RuntimeError("installed agent version mismatch")
    print(f"Installed {release} DEB and bundled Fluent Bit", flush=True)


def _rule() -> dict:
    return {"format_version": 1, "variants": [{
        "key": "plain", "priority": 1,
        "when": {"kind": "prefix", "value": "ok"},
        "blocks": [
            {"key": "message", "kind": "map_ecs", "target": "message",
             "source": {"ref": "log"}, "required": True},
            {"key": "event_time", "kind": "map_ecs", "target": "@timestamp",
             "source": {"literal": "2026-12-03T00:00:00Z"}, "required": True},
        ],
    }]}


def _merged_path_rule() -> dict:
    """Use each installed Tail line's own time for the event-time aggregate."""
    return {"format_version": 1, "variants": [{
        "key": "stage2", "priority": 1,
        "when": {"kind": "prefix", "value": "20"},
        "blocks": [
            {"key": "columns", "kind": "columns", "candidates": [{
                "delimiter": " ", "columns": ["date", "time", "label"],
            }]},
            {"key": "message", "kind": "map_ecs", "target": "message",
             "source": {"ref": "columns.label"}, "required": True},
            {"key": "event_time", "kind": "map_ecs", "target": "@timestamp",
             "source": {"refs": ["columns.date", "columns.time"], "join": " "},
             "transform": {"date_format": "%Y-%m-%d %H:%M:%S", "timezone": "UTC"},
             "required": True},
        ],
    }]}


def _event_codec(env: dict[str, str]) -> LocalEventIdCodec:
    secret = env.get("OIDC_STATE_SECRET")
    if not secret and env.get("OIDC_STATE_SECRET_FILE"):
        secret = Path(env["OIDC_STATE_SECRET_FILE"]).read_text(
            encoding="utf-8").strip()
    # Match the isolated development Compose default when no override is set.
    return LocalEventIdCodec(secret or "development-only-change-me-please-32-bytes")


def _https_origin(env: dict[str, str]) -> str:
    if "HTTPS_BIND" in env:
        origin = env["PUBLIC_ORIGIN"].rstrip("/")
    else:
        origin = "https://localhost:" + env["DEV_HTTPS_BIND"].split(":")[1]
    if not origin.startswith("https://"):
        raise ValueError("installed event API requires an HTTPS origin")
    return origin


def _read_installed_event(database: Database, env: dict[str, str], run: Path,
                          source_id: UUID, event_id: UUID, expected_raw: str,
                          expected_metadata: dict) -> None:
    username = f"task59-{uuid4().hex[:12]}"
    password = secrets.token_urlsafe(24)
    with database.session_factory() as session:
        SqlAlchemyUserRepository(session).create_local(
            username, hash_password(password), "TASK-59 event reader", ADMIN_ROLE_ID)
        session.commit()
    origin = _https_origin(env)
    codec = _event_codec(env)
    with httpx.Client(base_url=origin, verify=str(run / "ca.pem"),
                      trust_env=False, timeout=20) as client:
        login = client.post("/api/v1/auth/local/login", json={
            "username": username, "password": password})
        login.raise_for_status()
        root = f"/api/v1/events/sources/{source_id}"
        listing = client.post(root + "/search", json={}, headers={
            "X-CSRF-Token": login.json()["csrf_token"]})
        listing.raise_for_status()
        ids = [row["id"] for row in listing.json()["items"]]
        if len(ids) != 1 or codec.decode(ids[0]) != event_id:
            raise RuntimeError("Installed event API listing is not exactly one durable UUID")
        card = client.get(root + "/events/" + ids[0])
        card.raise_for_status()
        body = card.json()
        metadata = body["details"]["metadata"]
        if (body["id"] != ids[0] or body["source_id"] != str(source_id)
                or body["details"]["raw"] != expected_raw
                or any(metadata.get(key) != value
                       for key, value in expected_metadata.items())):
            raise RuntimeError("Installed event API card lost raw or Kafka provenance")
    print("Installed event API card matched durable ECS and Kafka provenance", flush=True)


def _archive_and_read_same_event(database: Database, env: dict[str, str],
                                 run: Path, compose: list[str], command,
                                 source_id: UUID, event_id: UUID,
                                 expected_raw: str, expected_metadata: dict) -> None:
    username = f"task55-{uuid4().hex[:12]}"
    password = secrets.token_urlsafe(24)
    with database.session_factory() as session:
        SqlAlchemyUserRepository(session).create_local(
            username, hash_password(password), "TASK-55 archive reader", ADMIN_ROLE_ID)
        session.commit()
    origin = _https_origin(env)
    root = f"/api/v1/events/sources/{source_id}"
    codec = _event_codec(env)
    with httpx.Client(base_url=origin, verify=str(run / "ca.pem"),
                      trust_env=False, timeout=20) as client:
        login = client.post("/api/v1/auth/local/login", json={
            "username": username, "password": password})
        login.raise_for_status()
        csrf = login.json()["csrf_token"]

        def read_event(opaque: str | None = None) -> tuple[str, dict]:
            listing = client.post(root + "/search", json={},
                                  headers={"X-CSRF-Token": csrf})
            listing.raise_for_status()
            ids = [row["id"] for row in listing.json()["items"]]
            if len(ids) != 1 or codec.decode(ids[0]) != event_id:
                raise RuntimeError("Archive API changed the installed event listing")
            card_token = opaque or ids[0]
            card = client.get(root + "/events/" + card_token)
            card.raise_for_status()
            body = card.json()
            metadata = body["details"]["metadata"]
            if (body["id"] != card_token or body["source_id"] != str(source_id)
                    or body["details"]["raw"] != expected_raw
                    or any(metadata.get(key) != value
                           for key, value in expected_metadata.items())):
                raise RuntimeError("Archive API changed installed event content or provenance")
            return ids[0], body

        opaque, before = read_event()
        command([*compose, "--profile", "archive", "up", "-d", "--no-build",
                 "--wait", "archive-worker"], env=env)

        def released() -> bool:
            with database.session_factory() as session:
                archived = session.scalar(select(EventArchiveEvent).where(
                    EventArchiveEvent.source_identity == source_id,
                    EventArchiveEvent.event_id == event_id))
                return archived is not None and session.get(ParsedLog, event_id) is None

        _wait("installed event archive and hot release", released, seconds=120)
        command([*compose, "--profile", "archive", "stop", "archive-worker"], env=env)
        new_token, after = read_event(opaque)
        if after != before or codec.decode(new_token) != event_id:
            raise RuntimeError("Installed event changed after archive release")
    print(f"Installed archive E2E: source={source_id} event={event_id} "
          "same API card after release", flush=True)


def _tail_sample(database, input_id, *, ordered: bool, pipeline: bool):
    """A completed empty preview cannot acquire rows by waiting longer."""
    def request():
        with database.session_factory() as session:
            return ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).sample(input_id)

    run_id = request()

    def sampled():
        nonlocal run_id
        with database.session_factory() as session:
            item = session.get(ManagedInput, input_id)
            if item.sample_run_id != run_id:
                raise RuntimeError("Unexpected installed Tail sample identity")
            count = session.scalar(select(func.count()).select_from(ManagedSample).where(
                ManagedSample.input_id == input_id, ManagedSample.sample_run_id == run_id))
            if item.sample_ready:
                return count == 2 if ordered else count >= 1
            if not pipeline or count:
                return False
            command = SqlAlchemyManagedAgentRepository(session).sample_command(
                input_id, item.draft_id, run_id)
            if (not command or command.state != "applied" or not command.outcome
                    or command.outcome.get("count") != 0 or command.outcome.get("empty") is not True):
                return False
        # Only the synthetic, pre-activation Tail preview can be repeated.
        # Keep the original deadline, unchanged input and both ordinal checks.
        print("Installed Tail preview explicitly empty, requesting another sample", flush=True)
        run_id = request()
        return False

    _wait("installed ordered Tail sample" if ordered else "installed Tail sample", sampled)
    return run_id


def run_installed_https_smoke(env: dict[str, str], project: str,
                              run: Path, *, production: bool, archive: bool = False,
                              compose: list[str] | None = None, command=None,
                               merged_path: bool = False, pipeline: str | None = None,
                               pipeline_rate: int | None = None) -> tuple | None:
    if archive and (production or compose is None or command is None):
        raise ValueError("Archive E2E requires the isolated managed development Compose")
    if merged_path and not archive:
        raise ValueError("Merged path requires the isolated archive profile")
    if pipeline and (production or archive or merged_path or not compose or not command):
        raise ValueError("Pipeline requires the isolated managed development profile")
    staged, release = _https_package(run, merged_path=merged_path or bool(pipeline))
    name = f"{project}-installed-https"
    # A test-local TCP relay preserves the public hostname in TLS and Host while
    # reaching the Compose Nginx from the installed package container.
    origin = "https://localhost"
    proxy_port = "443" if production else "8443"
    database = Database(env["TEST_DATABASE_URL"])
    container_started = False
    try:
        _run("docker", "run", "-d", "--name", name,
             "--label", f"diploma.prototype.project={project}",
             "--network", f"{project}_internal", "--memory", "1024m", "--cpus", "1",
             "--mount", f"type=bind,source={staged.resolve()},target=/probe/packages,readonly",
             "--mount", f"type=bind,source={(run / 'ca.pem').resolve()},target=/probe/ca.pem,readonly",
             "ubuntu:24.04", "sleep", "infinity", timeout=90)
        container_started = True
        _install_agent(name, release)
        _run("docker", "exec", "-d", name, "sh", "-c",
             "socat TCP-LISTEN:443,bind=127.0.0.1,fork,reuseaddr "
             f"TCP:proxy:{proxy_port} >/tmp/relay.log 2>&1")
        def relay_ready() -> bool:
            check = subprocess.run(
                ["docker", "exec", name, "sh", "-c",
                 "printf x | socat - TCP4:127.0.0.1:443,connect-timeout=2 >/dev/null 2>&1"],
                capture_output=True, check=False, timeout=8,
            )
            return check.returncode == 0

        _wait("HTTPS relay", relay_ready, seconds=15)
        with database.session_factory() as session:
            created = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).create_agent("installed HTTPS edge", "linux")
            agent_id = UUID(created["agent_id"])
            rule = _merged_path_rule() if merged_path or pipeline else _rule()
            if pipeline:
                blocks = rule["variants"][0]["blocks"]
                blocks[0]["candidates"][0]["columns"].append("bytes")
                blocks.append({"key": "size", "kind": "map_ecs", "target": "network.bytes",
                               "source": {"ref": "columns.bytes"}, "required": True})
            normalizer = Normalizer(name=f"installed-rule-{uuid4()}", rule=rule)
            session.add(normalizer)
            session.commit()
            normalizer_id = normalizer.id
        untrusted_code, untrusted_error = _setup(
            name, origin, created["registration_code"], None)
        # Current CLI intentionally reports a safe generic enrollment error;
        # the same one-time code must succeed below only after CA is supplied.
        if (untrusted_code == 0
                or "Регистрация не подтверждена" not in untrusted_error):
            raise RuntimeError("installed agent untrusted HTTPS result: "
                               f"code={untrusted_code}, "
                               f"output={untrusted_error[-600:]!r}")
        enrolled_code, enrolled = _setup(
            name, origin, created["registration_code"], "/probe/ca.pem")
        if enrolled_code:
            raise RuntimeError("installed agent trusted setup failed: "
                               + enrolled[-600:])
        if str(agent_id) not in enrolled:
            raise RuntimeError("installed agent enrollment identity mismatch")
        print("Installed agent enrolled over Nginx HTTPS", flush=True)
        _run("docker", "exec", "-d", name, "sh", "-c",
             "/opt/diploma-managed-agent/managed-agent --state-dir /probe/state "
             "run --fluent-bin /opt/diploma-managed-agent/fluent-bit-wrapper "
             "--poll-interval 0.5 >/tmp/agent-service.log 2>&1")

        def topic_ready(source_id: UUID | None) -> bool:
            with database.session_factory() as session:
                return session.scalar(select(ManagedTopic.id).where(
                    ManagedTopic.agent_id == agent_id,
                    ManagedTopic.source_id == source_id,
                    ManagedTopic.state == "ready").limit(1)) is not None

        _wait("sample topic", lambda: topic_ready(None))
        with database.session_factory() as session:
            entry = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).create_input(agent_id, {
                "kind": "file", "selector": "/tmp/managed-agent.log",
                "read_from_head": True,
            })
            input_id = entry.id

        def prepared() -> bool:
            with database.session_factory() as session:
                item = session.get(ManagedInput, input_id)
                return item.state == "prepared" and item.applied_revision == 1

        _wait("Tail preparation", prepared)
        print("Installed Tail input prepared", flush=True)
        _tail_sample(database, input_id, ordered=False, pipeline=bool(pipeline))
        print("Installed Tail sample persisted", flush=True)
        _run("docker", "exec", name, "sh", "-c",
             "printf 'probe second ordinal\\n' >> /tmp/managed-agent.log")
        ordered_run = _tail_sample(database, input_id, ordered=True, pipeline=bool(pipeline))
        with database.session_factory() as session:
            rows = list(session.scalars(select(ManagedSample).where(
                ManagedSample.input_id == input_id,
                ManagedSample.sample_run_id == ordered_run).order_by(ManagedSample.ordinal)))
            if ([(row.ordinal, row.log) for row in rows] !=
                    [(0, "ok installed HTTPS Tail"), (1, "probe second ordinal")]):
                raise RuntimeError("Installed agent lost sample ordinals or record order")
        print("Installed Tail sample preserved ordinals 0 and 1", flush=True)
        _run("docker", "exec", name, "sh", "-c",
             (": > /tmp/managed-agent.log" if merged_path or pipeline else
              "printf 'ok installed HTTPS Tail\\n' > /tmp/managed-agent.log"))
        with database.session_factory() as session:
            source = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).activate(
                input_id, "installed HTTPS source", normalizer_id)
            source_id = source.id
        _wait("work topic", lambda: topic_ready(source_id))
        if pipeline:
            from pipeline_performance import run_pipeline
            return run_pipeline(database, env, run, compose, command, name, agent_id, input_id,
                                source_id, pipeline, pipeline_rate)
        if merged_path:
            from stage2_merged_path_scenarios import run_stage2_merged_path
            run_stage2_merged_path(database, env, run, compose, command,
                                   name, agent_id, input_id, source_id)
            return

        def durable() -> bool:
            with database.session_factory() as session:
                item = session.get(ManagedInput, input_id)
                agent = session.get(ManagedAgent, agent_id)
                for observed in agent.observations.get("sources", []):
                    if (observed.get("source_id") == str(input_id)
                            and observed.get("status") == "faulted"):
                        raise RuntimeError("installed Tail faulted: "
                                           + str(observed.get("read_state", {})))
                logs = list(session.scalars(select(ParsedLog).where(
                    ParsedLog.source_id == source_id)))
                return (item.state == "active" and item.first_started_at is not None
                        and any(log.ecs_data.get("message") == "ok installed HTTPS Tail"
                                for log in logs))

        _wait("installed package HTTPS to ECS", durable, seconds=180)
        with database.session_factory() as session:
            logs = list(session.scalars(select(ParsedLog).where(
                ParsedLog.source_id == source_id)))
            if len(logs) != 1 or logs[0].raw != "ok installed HTTPS Tail":
                raise RuntimeError("Installed ECS cohort is not exactly one durable event")
            event = logs[0]
            event_id = event.id
            if (not isinstance(event_id, UUID) or event.source_id != source_id
                    or event.normalizer_id != normalizer_id
                    or event.connection_id is None or event.processed_record_id is None
                    or event.kafka_partition < 0 or event.kafka_offset < 0):
                raise RuntimeError("Installed ECS event lost UUID or Kafka provenance")
            expected_metadata = {
                "connection_id": str(event.connection_id),
                "normalizer_id": str(event.normalizer_id),
                "source_name": event.source_name,
                "connection_name": event.connection_name,
                "normalizer_name": event.normalizer_name,
                "normalizer_version": event.normalizer_version,
                "normalization_status": event.normalization_status,
                "kafka_topic": event.kafka_topic,
                "kafka_partition": event.kafka_partition,
                "kafka_offset": event.kafka_offset,
            }
            agent = session.get(ManagedAgent, agent_id)
            if not agent.last_seen_at or not agent.observations:
                raise RuntimeError("installed agent did not report observations")
        _read_installed_event(
            database, env, run, source_id, event_id,
            "ok installed HTTPS Tail", expected_metadata)
        cursor_before_sample = _cursor(name, input_id)
        if not cursor_before_sample:
            raise RuntimeError("Installed work Tail cursor was not persisted")
        with database.session_factory() as session:
            active_sample = ManagedAgentService(
                SqlAlchemyManagedAgentRepository(session)).sample(input_id)

        def active_sampled() -> bool:
            with database.session_factory() as session:
                entry = session.get(ManagedInput, input_id)
                return entry.sample_ready and entry.sample_run_id == active_sample

        _wait("active installed Tail sample", active_sampled)
        if _cursor(name, input_id) != cursor_before_sample:
            raise RuntimeError("Active sample advanced the work Tail cursor")
        with database.session_factory() as session:
            if session.scalar(select(func.count()).select_from(ParsedLog).where(
                    ParsedLog.source_id == source_id)) != 1:
                raise RuntimeError("Active sample created a duplicate work ECS event")
        with database.session_factory() as session:
            ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).stop_input(input_id)

        def paused() -> bool:
            with database.session_factory() as session:
                return session.get(ManagedInput, input_id).state == "paused"

        _wait("installed package stop and Kafka drain", paused)
        if archive:
            _archive_and_read_same_event(
                database, env, run, compose, command, source_id, event_id,
                "ok installed HTTPS Tail", expected_metadata)
        _run("docker", "exec", name, "sh", "-c",
             "printf 'ok installed HTTPS Tail resumed\\n' >> /tmp/managed-agent.log")
        cursor_before_paused_sample = _cursor(name, input_id)
        with database.session_factory() as session:
            paused_sample = ManagedAgentService(
                SqlAlchemyManagedAgentRepository(session)).sample(input_id)

        def paused_sampled() -> bool:
            with database.session_factory() as session:
                entry = session.get(ManagedInput, input_id)
                return entry.sample_ready and entry.sample_run_id == paused_sample

        _wait("paused installed Tail sample", paused_sampled)
        if _cursor(name, input_id) != cursor_before_paused_sample:
            raise RuntimeError("Paused sample advanced the work Tail cursor")
        with database.session_factory() as session:
            if session.scalar(select(func.count()).select_from(ParsedLog).where(
                    ParsedLog.source_id == source_id)) != (0 if archive else 1):
                raise RuntimeError("Paused sample created a work ECS event")
            ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).resume_input(input_id)

        def resumed() -> bool:
            with database.session_factory() as session:
                entry = session.get(ManagedInput, input_id)
                logs = list(session.scalars(select(ParsedLog).where(
                    ParsedLog.source_id == source_id)))
                return (entry.state == "active"
                        and len(logs) == (1 if archive else 2)
                        and sum(log.raw == "ok installed HTTPS Tail resumed" for log in logs) == 1)

        _wait("installed Tail resume without duplicate", resumed, seconds=180)
        print(f"Installed {release} DEB: setup, HTTPS, Tail, ECS, API card, active/paused samples and resume passed",
              flush=True)
    except Exception:
        if container_started:
            diagnostic = ("for file in /tmp/apt.log /tmp/dpkg.log "
                          "/tmp/relay.log /tmp/agent-service.log; do "
                          "if test -f \"$file\"; then "
                          "printf '%s\\n' \"$file\"; tail -n 8 \"$file\"; fi; done")
            result = subprocess.run(["docker", "exec", name, "sh", "-c", diagnostic],
                                    capture_output=True,
                                    text=True, check=False, timeout=15)
            if result.returncode == 0:
                print("Installed agent diagnostic: " + result.stdout[-1500:], flush=True)
            if "input_id" in locals():
                child_log = f"/probe/state/fluent/{input_id.hex}/fluent-bit.log"
                child = subprocess.run(["docker", "exec", name, "tail", "-n", "24",
                                        child_log], capture_output=True, text=True,
                                       check=False, timeout=15)
                if child.returncode == 0:
                    print("Installed Tail diagnostic: " + child.stdout[-2000:], flush=True)
        raise
    finally:
        database.dispose()
        if container_started:
            if pipeline and _run("docker", "inspect", "--format",
                    '{{index .Config.Labels "diploma.prototype.project"}}', name) != project:
                raise RuntimeError("Unexpected installed pipeline container owner")
            _run("docker", "rm", "-f", name, timeout=60)
