"""Compare one installed 0.1.10 journald record across sample, preview and work."""

from __future__ import annotations

import hashlib
import json
import secrets
import shlex
import subprocess
import time
from datetime import datetime
from pathlib import Path
from uuid import UUID, uuid4

import httpx
from app.cli import ADMIN_ROLE_ID
from app.core.security import hash_password
from app.db import Database
from app.models import (
    ManagedAgent,
    ManagedInput,
    ManagedSample,
    ManagedTopic,
    Normalizer,
    ParsedLog,
)
from app.repositories.sqlalchemy import SqlAlchemyUserRepository
from app.repositories.sqlalchemy.managed_agents import SqlAlchemyManagedAgentRepository
from app.services.implementations.managed_agents import ManagedAgentService
from confluent_kafka import Consumer, TopicPartition
from managed_installed_https_scenarios import (
    _https_origin,
    _package,
    _run,
    _setup,
    _wait,
)
from sqlalchemy import func, select

MARKER = "task62-synthetic-4799"
UNIT = "task62-probe.service"
JOURNAL_EXPORT = (
    "__CURSOR=s=0123456789abcdef0123456789abcdef;i=1;"
    "b=0123456789abcdef0123456789abcdef;m=1;t=1;x=1\n"
    "__REALTIME_TIMESTAMP=1796960000000000\n"
    "__MONOTONIC_TIMESTAMP=1000000\n"
    "_BOOT_ID=0123456789abcdef0123456789abcdef\n"
    f"_SYSTEMD_UNIT={UNIT}\n"
    f"MESSAGE={MARKER}\n"
    "PRIORITY=5\n\n"
)


def _rule() -> dict:
    # Keep a representative large rule on the installed work path as well as
    # in the compiler/HTTP tests. Every individual string remains below 2048.
    candidates = [{"extract": {"message": "MESSAGE"},
                   "set": {f"padding_{index:02}": "x" * 480 for index in range(32)}}
                  for _ in range(8)]
    return {"format_version": 1, "variants": [{
        "key": "journal", "priority": 1,
        "when": {"kind": "contains", "value": MARKER},
        "blocks": [
            {"key": "event", "kind": "json", "candidates": candidates},
            {"key": "message", "kind": "map_ecs", "target": "message",
             "source": {"ref": "event.message"}, "required": True},
            {"key": "event_time", "kind": "map_ecs", "target": "@timestamp",
             "source": {"literal": "2026-12-11T00:00:00Z"}, "required": True},
        ],
    }]}


def _file_rule() -> dict:
    return {"format_version": 1, "variants": [{
        "key": "files", "priority": 1,
        "when": {"kind": "prefix", "value": MARKER},
        "blocks": [
            {"key": "message", "kind": "map_ecs", "target": "message",
             "source": {"ref": "log"}, "required": True},
            {"key": "event_time", "kind": "map_ecs", "target": "@timestamp",
             "source": {"literal": "2026-12-11T00:00:00Z"}, "required": True},
        ],
    }]}


def _cursor(name: str, input_id: UUID) -> str:
    path = f"/probe/state/fluent/{input_id.hex}/cursor.db"
    # Fluent Bit updates the unrelated `updated` timestamp on every poll.
    # Its short write transactions can race a standalone sqlite3 reader.
    for attempt in range(10):
        try:
            output = _run("docker", "exec", name, "sqlite3", "-readonly",
                          "-cmd", ".timeout 3000", path,
                          "SELECT cursor FROM in_systemd_cursor ORDER BY cursor;")
            return output.splitlines()[-1]
        except RuntimeError as error:
            if "database is locked" not in str(error) or attempt == 9:
                raise
            time.sleep(0.2)
    raise AssertionError("unreachable")


def _work_envelope(env: dict[str, str], topic: str, partition: int, offset: int) -> dict:
    options = {
        "bootstrap.servers": env["KAFKA_TEST_BOOTSTRAP_SERVERS"],
        "security.protocol": env["KAFKA_TEST_SECURITY_PROTOCOL"],
        "sasl.mechanisms": "SCRAM-SHA-512",
        "sasl.username": "diploma-kafka-admin",
        "sasl.password": Path(env["KAFKA_TEST_ADMIN_PASSWORD_FILE"]).read_text(
            encoding="utf-8").strip(),
        "group.id": "task62-journal-" + uuid4().hex,
        "enable.auto.commit": False,
    }
    if env.get("KAFKA_TEST_CA_FILE"):
        options["ssl.ca.location"] = env["KAFKA_TEST_CA_FILE"]
    consumer = Consumer(options)
    try:
        consumer.assign([TopicPartition(topic, partition, offset)])
        message = consumer.poll(20)
        if message is None or message.error() or message.offset() != offset:
            raise RuntimeError("Installed work Kafka coordinate could not be read")
        return json.loads(message.value())
    finally:
        consumer.close()


def _owned_remove(name: str, project: str) -> None:
    if not name.startswith(project + "-"):
        raise RuntimeError("Installed journal container name escaped test project")
    result = subprocess.run(
        ["docker", "inspect", name, "--format", "{{json .Config.Labels}}"],
        capture_output=True, text=True, check=False, timeout=15,
    )
    if result.returncode:
        return
    labels = json.loads(result.stdout)
    if labels.get("diploma.prototype.project") != project:
        raise RuntimeError("Installed journal container ownership changed")
    _run("docker", "rm", "-f", name, timeout=30)


def _check_file_and_glob(database: Database, env: dict[str, str], name: str,
                         agent_id: UUID, topic_ready) -> None:
    directory = "/tmp/task62 logs"
    lines = (
        (directory + "/alpha one.log", MARKER + ' file one value="two words"'),
        (directory + "/beta two.log", MARKER + r" file two slash=C:\\temp"),
    )
    _run("docker", "exec", name, "mkdir", "-p", directory)
    for path, line in lines:
        _run("docker", "exec", name, "sh", "-c",
             "printf '%s\\n' " + shlex.quote(line) + " > " + shlex.quote(path))
    for kind, selector, expected in (
        ("file", lines[0][0], [lines[0][1]]),
        ("glob", directory + "/*.log", [line for _, line in lines]),
    ):
        with database.session_factory() as session:
            entry = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).create_input(
                agent_id, {"kind": kind, "selector": selector, "read_from_head": True})
            input_id = entry.id

        def prepared(input_id: UUID = input_id) -> bool:
            with database.session_factory() as session:
                item = session.get(ManagedInput, input_id)
                return item.state == "prepared" and item.applied_revision == 1

        _wait(f"installed {kind} preparation", prepared)
        with database.session_factory() as session:
            sample_run = ManagedAgentService(
                SqlAlchemyManagedAgentRepository(session)).sample(input_id)

        def sampled(input_id: UUID = input_id, sample_run: UUID = sample_run) -> bool:
            with database.session_factory() as session:
                item = session.get(ManagedInput, input_id)
                return item.sample_ready and item.sample_run_id == sample_run

        _wait(f"installed {kind} server sample", sampled, seconds=90)
        with database.session_factory() as session:
            rows = list(session.scalars(select(ManagedSample).where(
                ManagedSample.input_id == input_id,
                ManagedSample.sample_run_id == sample_run).order_by(ManagedSample.ordinal)))
            if ([row.ordinal for row in rows] != list(range(len(expected)))
                    or sorted(row.log for row in rows) != sorted(expected)):
                raise RuntimeError(f"Installed {kind} sample lost a path, ordinal or escaping")
            normalizer = Normalizer(name=f"task62-{kind}-{uuid4()}", rule=_file_rule())
            session.add(normalizer)
            session.commit()
            source = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).activate(
                input_id, f"installed {kind} source", normalizer.id)
            source_id = source.id
        _wait(f"installed {kind} work topic",
              lambda source_id=source_id: topic_ready(source_id))

        def durable(source_id: UUID = source_id,
                    expected_count: int = len(expected)) -> bool:
            with database.session_factory() as session:
                return session.scalar(select(func.count()).select_from(ParsedLog).where(
                    ParsedLog.source_id == source_id)) == expected_count

        _wait(f"installed {kind} HTTPS to ECS", durable, seconds=180)
        with database.session_factory() as session:
            events = list(session.scalars(select(ParsedLog).where(
                ParsedLog.source_id == source_id).order_by(ParsedLog.kafka_offset)))
            if sorted(event.raw for event in events) != sorted(expected):
                raise RuntimeError(f"Installed {kind} work raw differs from sample")
            for event in events:
                if (event.ecs_data.get("message") != event.raw
                        or event.ecs_data.get("event", {}).get("original") != event.raw):
                    raise RuntimeError(f"Installed {kind} ECS message/original differs from raw")
                work = _work_envelope(
                    env, event.kafka_topic, event.kafka_partition, event.kafka_offset)
                if set(work) != {"timestamp", "log"} or work["log"] != event.raw:
                    raise RuntimeError(f"Installed {kind} Kafka log differs from raw")
        print(f"Installed 0.1.10 {kind}: sample and work matched "
              f"{len(expected)} escaped/path-space records", flush=True)


def run_installed_journald_probe(env: dict[str, str], project: str, run: Path) -> None:
    staged = _package(run, version="0.1.10")
    rule = _rule()
    rule_bytes = len(json.dumps(rule, ensure_ascii=False, allow_nan=False).encode("utf-8"))
    if not 120_000 <= rule_bytes <= 140_000:
        raise RuntimeError("Installed journald rule is outside the representative size")
    name = f"{project}-installed-journald"
    database = Database(env["TEST_DATABASE_URL"])
    started = False
    try:
        _run("docker", "run", "-d", "--name", name,
             "--label", f"diploma.prototype.project={project}",
             "--network", f"{project}_internal", "--memory", "1024m", "--cpus", "1",
             "--mount", f"type=bind,source={staged.resolve()},target=/probe/packages,readonly",
             "--mount", f"type=bind,source={(run / 'ca.pem').resolve()},target=/probe/ca.pem,readonly",
             "ubuntu:24.04", "sleep", "infinity", timeout=90)
        started = True
        _run("docker", "exec", name, "sh", "-c",
             "apt-get update -qq >/tmp/apt.log 2>&1 && "
             "DEBIAN_FRONTEND=noninteractive apt-get install -y -qq "
             "--no-install-recommends passwd socat systemd systemd-journal-remote "
             "util-linux sqlite3 >/tmp/apt.log 2>&1 && "
             "install -d /probe/bin && install -d -m 700 /probe/state && "
             "install -m 755 /probe/packages/systemctl /probe/bin/systemctl && "
             "PATH=/probe/bin:$PATH dpkg -i "
             "/probe/packages/diploma-managed-agent_0.1.10+ubuntu2404_amd64.deb "
             ">/tmp/dpkg.log 2>&1",
             timeout=300)
        version = _run("docker", "exec", name,
                       "/opt/diploma-managed-agent/managed-agent", "version")
        if "0.1.10" not in version:
            raise RuntimeError("Installed journald package version mismatch")
        _run("docker", "exec", name, "sh", "-c",
             "mkdir -p /var/log/journal && "
             "printf '%s' '" + JOURNAL_EXPORT + "' | "
             "/usr/lib/systemd/systemd-journal-remote "
             "--output=/var/log/journal/task62.journal - >/tmp/journal-import.log 2>&1")
        journal = _run("docker", "exec", name, "journalctl", "--no-pager",
                       "-o", "json", "-u", UNIT)
        if [json.loads(line).get("MESSAGE") for line in journal.splitlines()] != [MARKER]:
            raise RuntimeError("Synthetic system journal was not imported exactly once")
        _run("docker", "exec", "-d", name, "sh", "-c",
             "socat TCP-LISTEN:443,bind=127.0.0.1,fork,reuseaddr "
             "TCP:proxy:8443 >/tmp/relay.log 2>&1")
        def relay_ready() -> bool:
            check = subprocess.run(
                ["docker", "exec", name, "sh", "-c",
                 "printf x | socat - TCP4:127.0.0.1:443,connect-timeout=2 >/dev/null 2>&1"],
                capture_output=True, check=False, timeout=8,
            )
            return check.returncode == 0

        _wait("installed journald HTTPS relay", relay_ready, seconds=15)

        with database.session_factory() as session:
            created = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).create_agent(
                "installed 0.1.10 journald", "linux")
            agent_id = UUID(created["agent_id"])
            normalizer = Normalizer(name=f"task62-journal-{uuid4()}", rule=rule)
            session.add(normalizer)
            username = f"task62-{uuid4().hex[:12]}"
            password = secrets.token_urlsafe(24)
            SqlAlchemyUserRepository(session).create_local(
                username, hash_password(password), "TASK-62 journal reader", ADMIN_ROLE_ID)
            session.commit()
            normalizer_id = normalizer.id
            rule_version = normalizer.version
        enrolled_code, enrolled = _setup(
            name, "https://localhost", created["registration_code"], "/probe/ca.pem")
        if enrolled_code or str(agent_id) not in enrolled:
            raise RuntimeError("Installed journald setup over HTTPS failed")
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

        _wait("installed journald sample topic", lambda: topic_ready(None))
        with database.session_factory() as session:
            entry = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).create_input(
                agent_id, {"kind": "journald", "selector": UNIT, "read_from_head": True})
            input_id = entry.id

        def prepared() -> bool:
            with database.session_factory() as session:
                item = session.get(ManagedInput, input_id)
                return item.state == "prepared" and item.applied_revision == 1

        _wait("installed journald preparation", prepared)
        with database.session_factory() as session:
            sample_run = ManagedAgentService(
                SqlAlchemyManagedAgentRepository(session)).sample(input_id)

        def sampled() -> bool:
            with database.session_factory() as session:
                item = session.get(ManagedInput, input_id)
                return item.sample_ready and item.sample_run_id == sample_run

        _wait("installed journald server sample", sampled, seconds=90)
        with database.session_factory() as session:
            rows = list(session.scalars(select(ManagedSample).where(
                ManagedSample.input_id == input_id,
                ManagedSample.sample_run_id == sample_run).order_by(ManagedSample.ordinal)))
            if len(rows) != 1 or rows[0].ordinal != 0:
                raise RuntimeError("Installed journald sample was not exactly one record")
            sample_log, sample_time = rows[0].log, rows[0].timestamp
            if json.loads(sample_log).get("MESSAGE") != MARKER:
                raise RuntimeError("Installed journald sample lost the synthetic marker")
            if session.scalar(select(func.count()).select_from(ParsedLog)) != 0:
                raise RuntimeError("Probe created a work ECS event before activation")
        print("Installed 0.1.10 journald server sample persisted; no work ECS event", flush=True)
        origin = _https_origin(env)
        with httpx.Client(base_url=origin, verify=str(run / "ca.pem"),
                          trust_env=False, timeout=20) as client:
            login = client.post("/api/v1/auth/local/login", json={
                "username": username, "password": password})
            login.raise_for_status()
            preview = client.post("/api/v1/normalizers/preview", json={
                "rule": rule, "sample": {"timestamp": sample_time, "log": sample_log}},
                headers={"X-CSRF-Token": login.json()["csrf_token"]})
            preview.raise_for_status()
            result = preview.json()
            if result["status"] not in {"complete", "partial"} or result["ecs_data"]["message"] != MARKER:
                raise RuntimeError("Fixed rule preview did not preserve the sample log")
        print("Fixed RuleV1 preview matched the saved sample.log", flush=True)
        with database.session_factory() as session:
            source = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).activate(
                input_id, "installed journald source", normalizer_id)
            source_id = source.id
        _wait("installed journald work topic", lambda: topic_ready(source_id))

        def durable() -> bool:
            with database.session_factory() as session:
                agent = session.get(ManagedAgent, agent_id)
                if any(row.get("source_id") == str(input_id) and row.get("status") == "faulted"
                       for row in agent.observations.get("sources", [])):
                    raise RuntimeError("Installed journald work input faulted")
                return session.scalar(select(func.count()).select_from(ParsedLog).where(
                    ParsedLog.source_id == source_id)) == 1

        _wait("installed journald HTTPS to ECS", durable, seconds=180)
        with database.session_factory() as session:
            event = session.scalar(select(ParsedLog).where(ParsedLog.source_id == source_id))
            if (event.raw != sample_log or event.ecs_data.get("message") != MARKER
                    or event.ecs_data.get("event", {}).get("original") != sample_log
                    or event.normalizer_id != normalizer_id
                    or event.normalizer_version != rule_version
                    or event.processed_record_id is None):
                raise RuntimeError("Sample log, work log and durable raw differ")
            if datetime.fromisoformat(sample_time.replace("Z", "+00:00")) != event.fluent_bit_collected_at:
                raise RuntimeError("Sample and work event timestamps differ")
            event_id = event.id
            work_coordinate = (event.kafka_topic, event.kafka_partition, event.kafka_offset)
        work = _work_envelope(env, *work_coordinate)
        if (set(work) != {"timestamp", "log"} or work["log"] != sample_log
                or work["timestamp"] != sample_time):
            raise RuntimeError("Kafka work envelope differs from the saved server sample")
        print("Kafka work log and ParsedLog.raw matched the sample", flush=True)
        cursor_before = _cursor(name, input_id)
        if not cursor_before.startswith("s="):
            raise RuntimeError("Installed journald work cursor was not persisted")
        with database.session_factory() as session:
            active_run = ManagedAgentService(
                SqlAlchemyManagedAgentRepository(session)).sample(input_id)

        def active_sampled() -> bool:
            with database.session_factory() as session:
                item = session.get(ManagedInput, input_id)
                return item.sample_ready and item.sample_run_id == active_run

        _wait("installed active journald sample", active_sampled, seconds=90)
        cursor_after = _cursor(name, input_id)
        if cursor_after != cursor_before:
            raise RuntimeError(f"Active journald sample advanced the work cursor: "
                               f"{cursor_before!r} -> {cursor_after!r}")
        with database.session_factory() as session:
            if session.scalar(select(func.count()).select_from(ParsedLog).where(
                    ParsedLog.source_id == source_id)) != 1:
                raise RuntimeError("Active journald sample created a work ECS event")
        _check_file_and_glob(database, env, name, agent_id, topic_ready)
        print(f"Installed journald 0.1.10: marker={MARKER} input={input_id} "
              f"event={event_id} timestamp={sample_time} "
              f"normalizer={normalizer_id}@{rule_version} rule_bytes={rule_bytes} "
              f"sample/work/raw SHA-256={hashlib.sha256(sample_log.encode()).hexdigest()} "
              "preview matched; cursor and ECS count unchanged by active sample", flush=True)
    except Exception:
        if started:
            diagnostic = ("for file in /tmp/apt.log /tmp/dpkg.log /tmp/journal-import.log "
                          "/tmp/relay.log /tmp/agent-service.log; do "
                          "if test -f \"$file\"; then "
                          "printf '%s\\n' \"$file\"; tail -n 8 \"$file\"; fi; done")
            result = subprocess.run(["docker", "exec", name, "sh", "-c", diagnostic],
                                    capture_output=True, text=True, check=False, timeout=15)
            if result.returncode == 0:
                print("Installed journald diagnostic: " + result.stdout[-2000:], flush=True)
        raise
    finally:
        if started:
            _owned_remove(name, project)
