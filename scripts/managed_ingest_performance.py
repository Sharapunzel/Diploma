"""TASK-53 installed-agent throughput on the isolated managed-development stack.

The caller owns Compose and its inventory. This module owns only its labelled
package image, agent containers and state volumes. Each matrix case gets fresh
Compose volumes and a fresh installed-agent state.
"""

from __future__ import annotations

import hashlib
import json
import math
import shutil
import statistics
import subprocess
import sys
import time
from collections import Counter
from datetime import UTC, datetime
from itertools import pairwise
from pathlib import Path
from threading import Event, Thread
from uuid import UUID, uuid4

from ingest_baseline import (
    _Api,
    _ApiSample,
    _create_admin,
    _database_snapshot,
    _iis_rule,
    _Input,
    _interval_rates,
    _kafka_positions,
    _line_for,
    _percentiles,
    _planned_sample,
    _poll_samples,
    _rid,
    _samples_report,
    _storage_measurement,
    _volume_sizes,
)
from managed_installed_https_scenarios import _package, _run, _wait
from sqlalchemy import func, select
from sqlalchemy import text as sql

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))

from app.db import Database
from app.models import (
    ManagedInput,
    ManagedSample,
    ManagedTopic,
    Normalizer,
)
from app.repositories.sqlalchemy.managed_agents import SqlAlchemyManagedAgentRepository
from app.services.implementations.managed_agents import ManagedAgentService

CASES = (("single", False), ("single", True), ("triple", False),
         ("triple", True), ("mixed", False), ("mixed", True),
         ("single", False), ("single", True))
SERVICES = ("api", "agent-ingest", "kafka", "postgres", "archive-worker",
            "ingest-telemetry-worker")
BULK_ROWS = 100_000


def _docker(env: dict[str, str], *args: str, timeout: int = 180) -> str:
    result = subprocess.run(["docker", *args], env=env, capture_output=True,
                            text=True, check=False, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"docker {args[0]} failed: {result.stderr[-800:]}")
    return result.stdout.strip()


def _installed_image(env: dict[str, str], project: str, run: Path) -> tuple[str, str]:
    staged = _package(run)
    installer = f"{project}-agent-installer"
    image = f"{project}-installed-agent:task53"
    package = staged / "diploma-managed-agent_0.1.6+ubuntu2404_amd64.deb"
    digest = hashlib.sha256(package.read_bytes()).hexdigest()
    if _docker(env, "ps", "-aq", "--filter", f"name=^{installer}$"):
        raise RuntimeError("installer container already exists")
    try:
        _docker(env, "run", "-d", "--name", installer,
                "--label", f"task53.project={project}", "--memory", "1024m",
                "--cpus", "1", "--mount",
                f"type=bind,source={staged.resolve()},target=/probe/packages,readonly",
                "ubuntu:24.04", "sleep", "infinity", timeout=90)
        _docker(env, "exec", installer, "sh", "-c",
                "apt-get update -qq >/tmp/apt.log 2>&1 && "
                "DEBIAN_FRONTEND=noninteractive apt-get install -y -qq "
                "--no-install-recommends passwd socat systemd python3 >/tmp/apt.log 2>&1 && "
                "install -d /probe/bin && install -m 755 "
                "/probe/packages/systemctl /probe/bin/systemctl && "
                "PATH=/probe/bin:$PATH dpkg -i "
                "/probe/packages/diploma-managed-agent_0.1.6+ubuntu2404_amd64.deb "
                ">/tmp/dpkg.log 2>&1", timeout=360)
        version = _docker(env, "exec", installer,
                          "/opt/diploma-managed-agent/managed-agent", "version")
        if "0.1.6" not in version:
            raise RuntimeError("installed package version mismatch")
        _docker(env, "commit", "--change",
                f"LABEL task53.project={project}", installer, image, timeout=120)
    finally:
        if _docker(env, "ps", "-aq", "--filter", f"name=^{installer}$"):
            _docker(env, "rm", "-f", installer)
    return image, digest


def _agent_start(env: dict[str, str], project: str, image: str, case_run: Path,
                 database: Database) -> tuple[str, str, UUID]:
    name = f"{project}-task53-agent"
    volume = f"{project}_task53_agent_state"
    _docker(env, "volume", "create", "--label", f"task53.project={project}", volume)
    try:
        _docker(env, "run", "-d", "--name", name,
                "--label", f"task53.project={project}", "--network",
                f"{project}_internal", "--memory", "1024m", "--cpus", "1",
                "--mount", f"type=volume,source={volume},target=/probe/state",
                "--mount", f"type=bind,source={(case_run / 'logs').resolve()},target=/probe/logs",
                "--mount", f"type=bind,source={(case_run.parent / 'ca.pem').resolve()},target=/probe/ca.pem,readonly",
                image, "sleep", "infinity", timeout=90)
        _docker(env, "exec", name, "sh", "-c", "chmod 700 /probe/state")
        if _docker(env, "exec", name, "getconf", "CLK_TCK") != "100":
            raise RuntimeError("unexpected installed-agent USER_HZ")
        _docker(env, "exec", "-d", name, "sh", "-c",
                "socat TCP-LISTEN:443,bind=127.0.0.1,fork,reuseaddr "
                "TCP:proxy:8443 >/probe/state/relay.log 2>&1")
        _wait("HTTPS relay", lambda: subprocess.run(
            ["docker", "exec", name, "sh", "-c",
             "printf x | socat - TCP4:127.0.0.1:443,connect-timeout=2 >/dev/null 2>&1"],
            env=env, capture_output=True, check=False, timeout=8).returncode == 0,
            seconds=20)
        probe = (
            "import ssl,urllib.request,urllib.error\n"
            "try:\n"
            " urllib.request.urlopen('https://localhost/api/v1/agent-control/enroll',"
            " context=ssl.create_default_context(cafile='/probe/ca.pem'), timeout=5)\n"
            "except urllib.error.HTTPError as error:\n"
            " raise SystemExit(0 if error.code == 405 else 1)\n"
            "except Exception:\n"
            " raise SystemExit(1)\n"
            "raise SystemExit(1)\n"
        )
        def upstream_ready() -> bool:
            return subprocess.run(
                ["docker", "exec", name, "python3", "-c", probe],
                env=env, capture_output=True, check=False, timeout=10,
            ).returncode == 0
        _wait("HTTPS agent-control upstream", upstream_ready, seconds=60)
        with database.session_factory() as session:
            created = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).create_agent(
                "task53 installed edge", "linux")
            agent_id = UUID(created["agent_id"])
        for attempt in range(3):
            try:
                enrolled = _run("docker", "exec", "-i", name,
                                "/opt/diploma-managed-agent/managed-agent",
                                "--state-dir", "/probe/state", "enroll", "--server",
                                "https://localhost", "--ca", "/probe/ca.pem",
                                input_text=created["registration_code"] + "\n", timeout=45)
                break
            except RuntimeError as error:
                if "HTTP 502" not in str(error) or attempt == 2:
                    raise
                _wait("HTTPS agent-control upstream", upstream_ready, seconds=60)
        if str(agent_id) not in enrolled:
            raise RuntimeError("enrollment identity mismatch")
        _docker(env, "exec", "-d", name, "sh", "-c",
                "/opt/diploma-managed-agent/managed-agent --state-dir /probe/state "
                "run --fluent-bin /opt/diploma-managed-agent/fluent-bit-wrapper "
                "--fluent-user root --poll-interval 0.5 >/probe/state/agent.log 2>&1")
        return name, volume, agent_id
    except Exception:
        # Preserve a short, secret-free traceback across the runner's required
        # unconditional Compose cleanup when enrollment fails.
        diagnostics = subprocess.run(
            ["docker", "logs", "--tail", "160", f"{project}-api-1"],
            env=env, capture_output=True, text=True, check=False, timeout=15,
        )
        useful = [line.strip() for line in diagnostics.stderr.splitlines()
                  if ("Traceback" in line or "Exception" in line or "Error" in line
                      or line.lstrip().startswith("File "))]
        for line in useful[-12:]:
            print(f"TASK53_API_DIAGNOSTIC {line}", flush=True)
        _agent_stop(env, project)
        raise


def _agent_stop(env: dict[str, str], project: str) -> None:
    name = f"{project}-task53-agent"
    volume = f"{project}_task53_agent_state"
    if _docker(env, "ps", "-aq", "--filter", f"name=^{name}$"):
        details = json.loads(_docker(env, "inspect", name))[0]
        if details["Config"]["Labels"].get("task53.project") != project:
            raise RuntimeError("agent container ownership changed")
        _docker(env, "rm", "-f", name)
    if volume in _docker(env, "volume", "ls", "--format", "{{.Name}}").splitlines():
        details = json.loads(_docker(env, "volume", "inspect", volume))[0]
        if details["Labels"].get("task53.project") != project:
            raise RuntimeError("agent volume ownership changed")
        _docker(env, "volume", "rm", volume)


def _ready_topic(database: Database, agent_id: UUID, source_id: UUID | None) -> str | None:
    with database.session_factory() as session:
        return session.scalar(select(ManagedTopic.name).where(
            ManagedTopic.agent_id == agent_id,
            ManagedTopic.source_id == source_id if source_id is not None
            else ManagedTopic.source_id.is_(None),
            ManagedTopic.state == "ready").limit(1))


def _source(database: Database, agent_id: UUID, name: str, path: Path,
            rate: int, existing_file: bool) -> _Input:
    with database.session_factory() as session:
        normalizer = Normalizer(name=f"task53-{name}-{uuid4()}", rule=_iis_rule())
        session.add(normalizer)
        session.commit()
        normalizer_id = normalizer.id
        service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
        entry = service.create_input(agent_id, {
            "kind": "file", "selector": f"/probe/logs/{path.name}",
            "read_from_head": True,
        })
        input_id = entry.id
    def prepared() -> bool:
        with database.session_factory() as session:
            item = session.get(ManagedInput, input_id)
            return item.state == "prepared" and item.applied_revision == 1
    _wait(f"input {name} prepared", prepared, seconds=120)
    with database.session_factory() as session:
        sample_run = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).sample(input_id)
    def sampled() -> bool:
        with database.session_factory() as session:
            item = session.get(ManagedInput, input_id)
            return bool(item.sample_ready and item.sample_run_id == sample_run and
                        session.scalar(select(func.count()).select_from(ManagedSample).where(
                            ManagedSample.input_id == input_id)) >= 1)
    _wait(f"input {name} sample", sampled, seconds=120)
    with database.session_factory() as session:
        source = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).activate(
            input_id, f"task53 {name}", normalizer_id)
        source_id = source.id
    _wait(f"source {name} topic", lambda: _ready_topic(database, agent_id, source_id),
          seconds=120)
    def active() -> bool:
        with database.session_factory() as session:
            item = session.get(ManagedInput, input_id)
            return item.state == "active" and item.first_started_at is not None
    _wait(f"source {name} active", active, seconds=120)
    return _Input(name=name, rate=rate, existing_file=existing_file,
                  topic=_ready_topic(database, agent_id, source_id),
                  source_id=str(source_id), agent_id=str(agent_id),
                  username="", password="", path=path, state_dir=path.parent,
                  config_path=Path(input_id.hex), submitted=0 if existing_file else 1,
                  expected_file_rows=BULK_ROWS + 1 if existing_file else 0)


def _feed_paced(inputs: list[_Input], started: float, stop: Event,
                samples: list[_ApiSample], errors: list[str],
                done_at: list[tuple[float, str]], *, until_stopped: bool = False) -> None:
    """Append due rows in short batches and time their actual file appearance."""
    active = [item for item in inputs if not item.existing_file]
    streams = [item.path.open("a", encoding="utf-8", newline="\n", buffering=1)
               for item in active]
    try:
        while not stop.is_set():
            elapsed = time.monotonic() - started
            if not until_stopped and elapsed >= 150 and all(
                    item.submitted >= 150 * item.rate for item in active):
                return
            if elapsed > 180:
                errors.append("input_generator_more_than_30s_behind")
                return
            for item, stream in zip(active, streams, strict=True):
                due = math.floor(elapsed * item.rate) + 1
                if not until_stopped:
                    due = min(150 * item.rate, due)
                if due <= item.submitted:
                    continue
                first = item.submitted
                lines = [_line_for(index) for index in range(first, due)]
                stream.write("".join(lines))
                stream.flush()
                appeared_mono = time.monotonic()
                appeared_at = datetime.now(UTC).isoformat()
                for index, line in enumerate(lines, start=first):
                    item.schedule_lag_ms.append(max(
                        0, (appeared_mono - started - index / item.rate) * 1000))
                    item.appearance_mono.append(appeared_mono)
                    if _planned_sample(index, item.rate):
                        samples.append(_ApiSample(item.source_id, item.name,
                                                  _rid(line), line.rstrip("\n"),
                                                  appeared_at, appeared_mono))
                item.submitted = due
            stop.wait(0.02)
    except Exception as error:  # noqa: BLE001 -- report worker failure to the caller.
        errors.append(f"feed_failed:{type(error).__name__}")
    finally:
        done_at.append((time.monotonic(), datetime.now(UTC).isoformat()))
        for stream in streams:
            stream.close()


def _processes(env: dict[str, str], container: str) -> dict:
    script = (
        "import json,os; out=[]; "
        "\nfor x in os.listdir('/proc'):\n"
        " if not x.isdigit(): continue\n"
        " try:\n"
        "  p='/proc/'+x+'/'; cmd=open(p+'cmdline','rb').read().replace(b'\\0',b' ').decode(errors='replace'); "
        "stat=open(p+'stat').read().split(); status=open(p+'status').read(); "
        "io=open(p+'io').read()\n"
        " except (OSError,ValueError): continue\n"
        " if not (cmd.startswith('/opt/diploma-managed-agent/managed-agent ') or cmd.startswith('/opt/diploma-managed-agent/fluent-libs/ld-linux-')): continue\n"
        " fields=dict(line.split(':',1) for line in status.splitlines() if ':' in line); "
        "disk=dict(line.split(':',1) for line in io.splitlines() if ':' in line); "
        "out.append({'pid':int(x),'role':'agent' if cmd.startswith('/opt/diploma-managed-agent/managed-agent ') else 'fluent-bit',"
        "'cpu_ticks':int(stat[13])+int(stat[14]),'rss_kib':int(fields.get('VmRSS','0 kB').split()[0]),"
        "'read_bytes':int(disk.get('read_bytes','0')),'write_bytes':int(disk.get('write_bytes','0')),'read_ops':int(disk.get('syscr','0')),'write_ops':int(disk.get('syscw','0'))})\n"
        "print(json.dumps(out))"
    )
    try:
        rows = json.loads(_docker(env, "exec", container, "python3", "-c", script, timeout=15))
        return {f"{row['role']}:{row['pid']}": row for row in rows}
    except (RuntimeError, ValueError):
        return {"error": "process_sample_unavailable"}


def _resource_sampler(env: dict[str, str], container: str, started: float,
                      stop: Event, points: list[dict]) -> None:
    while not stop.is_set():
        at = time.monotonic() - started
        processes = _processes(env, container)
        try:
            queue = int(_docker(env, "exec", container, "du", "-sb",
                                "/probe/state/fluent", timeout=15).split()[0])
        except (RuntimeError, ValueError, IndexError):
            queue = None
        points.append({"elapsed_seconds": at, "processes": processes,
                       "queue_bytes": queue})
        stop.wait(2)


def _api_sampler(api: _Api, samples: list[_ApiSample], durations_ms: list[float],
                 errors: Counter[str], stop: Event) -> None:
    while not stop.is_set():
        try:
            errors.update(_poll_samples(api, samples, durations_ms,
                                        max_checks=6, narrow_time=True))
        except Exception as error:  # noqa: BLE001 -- preserve the measurement failure.
            errors[f"api_sampler_failed:{type(error).__name__}"] += 1
            return
        stop.wait(2)


def _sample(database: Database, inputs: list[_Input], compose: list[str], env: dict,
            command, started: float, container: str) -> dict:
    tail_script = (
        "import json,sqlite3,sys; from pathlib import Path; out={}; "
        "\nfor key in sys.argv[1:]:\n"
        " p=Path('/probe/state/fluent')/key/'cursor.db'\n"
        " try:\n"
        "  db=sqlite3.connect('file:'+p.as_posix()+'?mode=ro',uri=True,timeout=1); "
        "out[key]=db.execute('SELECT max(offset) FROM in_tail_files').fetchone()[0]; db.close()\n"
        " except (sqlite3.Error,OSError): out[key]=None\n"
        "print(json.dumps(out))"
    )
    try:
        offsets = json.loads(_docker(env, "exec", container, "python3", "-c",
                                     tail_script, *(item.config_path.name for item in inputs),
                                     timeout=15))
    except (RuntimeError, ValueError):
        offsets = {}
    server_ids = {}
    for service in SERVICES:
        cid = command([*compose, "ps", "-q", service], env=env, capture=True).strip()
        if cid:
            server_ids[service] = cid
    server_stats = {}
    if server_ids:
        try:
            lines = _docker(env, "stats", "--no-stream", "--format", "{{json .}}",
                            *server_ids.values(), timeout=30).splitlines()
            rows = {row["ID"]: row for row in (json.loads(line) for line in lines)}
            server_stats = {service: rows.get(cid[:12], {})
                            for service, cid in server_ids.items()}
        except (RuntimeError, ValueError, KeyError):
            server_stats = {"error": "docker_stats_unavailable"}
    return {
        "elapsed_seconds": round(time.monotonic() - started, 3),
        "observed_at": datetime.now(UTC).isoformat(),
        "input_submitted": {item.name: item.submitted for item in inputs},
        "input_file_bytes": {item.name: item.path.stat().st_size for item in inputs},
        "kafka": _kafka_positions(inputs, env),
        "database": _database_snapshot(database.engine, inputs, archive_metrics=True),
        "agent_processes": _processes(env, container),
        "agent_queue_bytes": int(_docker(env, "exec", container, "du", "-sb",
                                         "/probe/state/fluent").split()[0]),
        "tail_cursor_bytes": {item.name: offsets.get(item.config_path.name)
                              for item in inputs},
        "server_stats": server_stats,
    }


def _tail_rows(path: Path, cursor_bytes: int | None) -> int | None:
    if cursor_bytes is None or cursor_bytes < 0:
        return None
    count = 0
    remaining = cursor_bytes
    with path.open("rb") as stream:
        while remaining:
            data = stream.read(min(1024 * 1024, remaining))
            if not data:
                return None
            count += data.count(b"\n")
            remaining -= len(data)
    return count


def _control_targets(started: float) -> tuple[float, ...]:
    """Four scheduled boundaries for three consecutive 40-second intervals."""
    return tuple(started + 30 + 40 * index for index in range(4))


_CONTROL_COMPLETE = sql(
    "SELECT "
    "(SELECT count(*) FROM logs.parsed_logs p "
    " WHERE p.source_identity = CAST(:source_id AS uuid) "
    " AND p.normalization_status = 'complete') + "
    "(SELECT count(*) FROM logs.event_archive_events a "
    " JOIN logs.event_archive_parts part ON part.id = a.part_id "
    " JOIN logs.processed_kafka_records r ON r.id = a.processed_record_id "
    " WHERE a.source_identity = CAST(:source_id AS uuid) "
    " AND part.retired_at IS NULL AND r.result_status = 'complete' "
    " AND NOT EXISTS (SELECT 1 FROM logs.parsed_logs p WHERE p.id = a.event_id) "
    " AND NOT EXISTS (SELECT 1 FROM logs.event_archive_tombstones t "
    "                 WHERE t.event_id = a.event_id))"
)


def _control_complete(database: Database, inputs: list[_Input]) -> dict[str, int]:
    with database.engine.connect() as connection:
        return {item.name: int(connection.execute(
            _CONTROL_COMPLETE, {"source_id": item.source_id}).scalar_one())
            for item in inputs}


def _control_boundary(database: Database, inputs: list[_Input], env: dict,
                      container: str, started: float, target: float) -> dict:
    """Time each probe on the same host clock; keep the writer active throughout."""
    entered = time.monotonic()
    if entered - target > 0.5:
        raise RuntimeError(f"control boundary started late by {entered - target:.3f}s")
    submitted = {item.name: item.submitted for item in inputs}
    file_bytes = {item.name: item.path.stat().st_size for item in inputs}
    input_at = time.monotonic()
    ecs_begin = time.monotonic()
    complete = _control_complete(database, inputs)
    ecs_end = time.monotonic()
    tail_begin = time.monotonic()
    tail_script = (
        "import json,sqlite3,sys; from pathlib import Path; out={}; "
        "\nfor key in sys.argv[1:]:\n"
        " p=Path('/probe/state/fluent')/key/'cursor.db'\n"
        " try:\n"
        "  db=sqlite3.connect('file:'+p.as_posix()+'?mode=ro',uri=True,timeout=1); "
        "out[key]=db.execute('SELECT max(offset) FROM in_tail_files').fetchone()[0]; db.close()\n"
        " except (sqlite3.Error,OSError): out[key]=None\n"
        "print(json.dumps(out))"
    )
    offsets = json.loads(_docker(env, "exec", container, "python3", "-c",
                                 tail_script, *(item.config_path.name for item in inputs),
                                 timeout=15))
    tail_end = time.monotonic()
    kafka_begin = time.monotonic()
    kafka = _kafka_positions(inputs, env)
    kafka_end = time.monotonic()
    return {
        "scheduled_seconds": round(target - started, 6),
        "entered_seconds": round(entered - started, 6),
        "completed_seconds": round(kafka_end - started, 6),
        "input_seconds": round(input_at - started, 6),
        "ecs_seconds": round((ecs_begin + ecs_end) / 2 - started, 6),
        "ecs_query_seconds": round(ecs_end - ecs_begin, 6),
        "tail_seconds": round((tail_begin + tail_end) / 2 - started, 6),
        "tail_query_seconds": round(tail_end - tail_begin, 6),
        "kafka_seconds": round((kafka_begin + kafka_end) / 2 - started, 6),
        "kafka_query_seconds": round(kafka_end - kafka_begin, 6),
        "input_submitted": submitted,
        "input_file_bytes": file_bytes,
        "tail_cursor_bytes": {item.name: offsets.get(item.config_path.name)
                              for item in inputs},
        "complete": complete,
        "kafka": kafka,
    }


def _control_segment(first: dict, last: dict, item: _Input) -> dict:
    """Calculate rates using each counter's own acquisition clock."""
    durations = {key: last[f"{key}_seconds"] - first[f"{key}_seconds"]
                 for key in ("input", "ecs", "tail", "kafka")}
    if any(not 39 <= seconds <= 41 for seconds in durations.values()):
        raise RuntimeError(f"control interval was not 40 seconds: {durations}")
    input_delta = last["input_submitted"][item.name] - first["input_submitted"][item.name]
    ecs_delta = last["complete"][item.name] - first["complete"][item.name]
    tail_first = _tail_rows(item.path, first["tail_cursor_bytes"][item.name])
    tail_last = _tail_rows(item.path, last["tail_cursor_bytes"][item.name])
    if tail_first is None or tail_last is None:
        raise RuntimeError("Tail cursor was unavailable at a control boundary")
    if min(input_delta, ecs_delta, tail_last - tail_first) < 0:
        raise RuntimeError("control counters regressed")
    def positions(boundary: dict) -> tuple[int, int]:
        parts = boundary["kafka"][item.name]["partitions"]
        return (sum(part["high"] - part["low"] for part in parts),
                sum(max(0, (part["committed_next"] or 0) - part["low"])
                    for part in parts))
    high_first, commit_first = positions(first)
    high_last, commit_last = positions(last)
    tail_rate = (tail_last - tail_first) / durations["tail"]
    complete_rate = ecs_delta / durations["ecs"]
    return {
        "seconds": {key: round(value, 6) for key, value in durations.items()},
        "input_delta": input_delta,
        "input_rate": round(input_delta / durations["input"], 3),
        "tail_delta": tail_last - tail_first,
        "tail_rate": round(tail_rate, 6),
        "tail_passes": tail_rate >= 350,
        "complete_delta": ecs_delta,
        "complete_rate": round(complete_rate, 6),
        "complete_passes": complete_rate >= 100,
        "kafka_high_delta": high_last - high_first,
        "kafka_committed_delta": commit_last - commit_first,
        "kafka_backlog_start": high_first - commit_first,
        "kafka_backlog_end": high_last - commit_last,
    }


def _delivery_integrity(database: Database, inputs: list[_Input]) -> dict:
    result = {}
    with database.engine.connect() as connection:
        for item in inputs:
            row = connection.execute(sql(
                "SELECT count(*), count(DISTINCT delivery_id) FROM logs.agent_deliveries "
                "WHERE source_id=:id"), {"id": item.source_id}).one()
            duplicates = connection.execute(sql(
                "SELECT count(*) FROM logs.processed_kafka_records "
                "WHERE source_id=:id AND duplicate_of_id IS NOT NULL"), {"id": item.source_id}).scalar_one()
            result[item.name] = {"delivery_rows": row[0], "unique_delivery_ids": row[1],
                                 "physical_kafka_duplicates": duplicates}
    return result


def _process_summary(points: list[dict], elapsed: list[float]) -> dict:
    result = {}
    for role in ("agent", "fluent-bit"):
        series = [{key: value for key, value in point.items()
                   if isinstance(value, dict) and value.get("role") == role}
                  for point in points]
        cpu = []
        for (first, last), (t0, t1) in zip(pairwise(series), pairwise(elapsed), strict=True):
            if t1 > t0:
                ticks = sum(max(0, last[pid]["cpu_ticks"] - row["cpu_ticks"])
                            for pid, row in first.items() if pid in last)
                # Linux USER_HZ is read from the installed container as 100.
                cpu.append(ticks / (t1 - t0))
        rss = [sum(row["rss_kib"] for row in point.values()) for point in series]
        first_by_pid = {}
        for point in series:
            for pid, row in point.items():
                first_by_pid.setdefault(pid, row)
        last_by_pid = {pid: row for point in series for pid, row in point.items()}
        result[role] = {
            "samples": len(series), "process_count_peak": max(map(len, series), default=0),
            "cpu_percent_of_one_core_mean": round(statistics.mean(cpu), 2) if cpu else None,
            "cpu_percent_of_one_core_peak": round(max(cpu), 2) if cpu else None,
            "rss_kib_start": rss[0] if rss else None,
            "rss_kib_end": rss[-1] if rss else None,
            "rss_kib_peak": max(rss) if rss else None,
            "read_bytes_delta": sum(max(0, row["read_bytes"] -
                                        first_by_pid.get(pid, row)["read_bytes"])
                                    for pid, row in last_by_pid.items()),
            "write_bytes_delta": sum(max(0, row["write_bytes"] -
                                         first_by_pid.get(pid, row)["write_bytes"])
                                     for pid, row in last_by_pid.items()),
            "read_ops_delta": sum(max(0, row["read_ops"] -
                                     first_by_pid.get(pid, row)["read_ops"])
                                  for pid, row in last_by_pid.items()),
            "write_ops_delta": sum(max(0, row["write_ops"] -
                                      first_by_pid.get(pid, row)["write_ops"])
                                   for pid, row in last_by_pid.items()),
        }
    return result


def _bytes(value: str) -> float | None:
    import re
    match = re.fullmatch(r"\s*([0-9.]+)\s*([KMGT]?i?B)\s*", value)
    if not match:
        return None
    unit = match.group(2)
    power = "BKMGT".index(unit[0]) if unit != "B" else 0
    return float(match.group(1)) * (1024 if "i" in unit else 1000) ** power


def _server_summary(points: list[dict]) -> dict:
    result = {}
    for service in SERVICES:
        rows = [point[service] for point in points if point.get(service)]
        if not rows:
            continue
        cpu = [float(row["CPUPerc"].rstrip("%")) for row in rows if row.get("CPUPerc")]
        memory = [_bytes(row["MemUsage"].split("/", 1)[0]) for row in rows
                  if row.get("MemUsage")]
        memory = [value for value in memory if value is not None]
        result[service] = {
            "cpu_percent_mean": round(statistics.mean(cpu), 2) if cpu else None,
            "cpu_percent_peak": round(max(cpu), 2) if cpu else None,
            "ram_bytes_start": memory[0] if memory else None,
            "ram_bytes_end": memory[-1] if memory else None,
            "ram_bytes_peak": max(memory) if memory else None,
            "block_io_start": rows[0].get("BlockIO"),
            "block_io_end": rows[-1].get("BlockIO"),
        }
    return result


def _https_summary(env: dict[str, str], project: str) -> dict:
    proxy = f"{project}-proxy-1"
    try:
        output = _docker(env, "exec", proxy, "cat",
                         "/var/log/nginx/task53_ingest.log", timeout=30)
    except RuntimeError:
        return {"error": "https_access_log_unavailable"}
    request_bytes, request_ms, upstream_ms, response_bytes = [], [], [], []
    statuses: Counter[str] = Counter()
    for line in output.splitlines():
        parts = line.split()
        if len(parts) != 5:
            continue
        try:
            request_bytes.append(int(parts[0]))
            request_ms.append(float(parts[1]) * 1000)
            if parts[2] != "-":
                upstream_ms.append(float(parts[2]) * 1000)
            statuses[parts[3]] += 1
            response_bytes.append(int(parts[4]))
        except ValueError:
            continue
    return {"batches": len(request_bytes), "status": dict(statuses),
            "request_bytes": _percentiles(request_bytes),
            "request_ms": _percentiles(request_ms),
            "upstream_ms": _percentiles(upstream_ms),
            "response_bytes": _percentiles(response_bytes)}


def _compact_result(result: dict) -> dict:
    segments = result["segments"]
    return {
        "case": result["case"], "archive_enabled": result["archive_enabled"],
        "package_sha256": result["package_sha256"],
        "host_background": result["host_background"],
        "agent_idle": result["agent_idle"],
        "drained": result["drained"],
        "input_rates": result["input_rates"], "input_written": result["input_written"],
        "feed_finished_seconds": result["feed_finished_seconds"],
        "generator_lag_ms": result["generator_lag_ms"],
        "agent_input_segments": result["agent_input_segments"],
        "segments": [{"actual_seconds": part["actual_seconds"],
                      "sources": part["sources"]} for part in segments],
        "main": result["main"],
        "measure_end": {"elapsed_seconds": result["measure_end"]["elapsed_seconds"],
                        "kafka": result["measure_end"]["kafka"],
                        "database": result["measure_end"]["database"]["sources"]},
        "after_drain": {"elapsed_seconds": result["after_drain"]["elapsed_seconds"],
                        "kafka": result["after_drain"]["kafka"],
                        "database": result["after_drain"]["database"]["sources"]},
        "drain_seconds": result["drain_seconds"],
        "storage_before": {key: result["storage_before"][key] for key in
                           ("postgres_volume_bytes", "archive_volume_bytes",
                            "combined_volume_bytes", "database_bytes", "wal",
                            "archive_catalog")},
        "storage_after": {key: result["storage_after"][key] for key in
                          ("postgres_volume_bytes", "archive_volume_bytes",
                           "combined_volume_bytes", "database_bytes", "wal",
                           "archive_catalog")},
        "api_latency": {key: {k: v for k, v in info.items() if k != "samples"}
                        for key, info in result["api_latency"].items()},
        "api_request_ms": result["api_request_ms"],
        "api_errors": result["api_errors"], "https": result["https"],
        "integrity": result["integrity"],
        "agent_process_summary": _process_summary(result["agent_process_samples"],
                                                  result["sample_elapsed_seconds"]),
        "agent_queue_bytes": {"start": result["agent_queue_bytes"][0]
                              if result["agent_queue_bytes"] else None,
                              "end": result["agent_queue_bytes"][-1]
                              if result["agent_queue_bytes"] else None,
                              "peak": max(result["agent_queue_bytes"])
                              if result["agent_queue_bytes"] else None},
        "tail_cursor_bytes": {"start": result["tail_cursor_bytes"][0],
                              "end": result["tail_cursor_bytes"][-1]},
        "server_summary": _server_summary(result["server_samples"]),
    }


def _report(results: list[dict], digest: str, image_id: str,
            server_images: dict[str, str], revision: str,
            fingerprint: str) -> str:
    def number(value, digits: int = 1) -> str:
        return "—" if value is None else f"{value:,.{digits}f}".replace(",", " ")

    def total(part: dict, key: str) -> float:
        return sum(row[key] for row in part["sources"].values())

    lines = [
        "# TASK-53 · Исходная производительность управляемого HTTPS-приёма",
        "",
        "## Условия и воспроизведение",
        "",
        "- Команда: `python -B scripts/agent_test_profiles.py managed-development --managed-ingest-performance matrix`.",
        "- Установленный DEB агента 0.1.6, Ubuntu 24.04 (контейнер), один агент на случай; ресурсные цифры контейнера не характеризуют все VM.",
        f"- SHA-256 DEB: `{digest}`; ID установленного образа: `{image_id}`.",
        f"- Git HEAD: `{revision}`; SHA-256 отпечатка исходных файлов: `{fingerprint}`.",
        "- Серверные образы (ID): " + ", ".join(
            f"{name} `{value}`" for name, value in sorted(server_images.items())) + ".",
        "- Изолированный Compose-проект, отдельные БД и тома; одинаковые серверные образы и пакет во всех случаях. В каждом случае свежие БД, топики и состояние агента.",
        f"- Синтетический IIS W3C; один поток 360 строк/с, три потока по 120 строк/с; смешанный случай добавляет файл {BULK_ROWS + 1:,} строку.",
        "- 30 секунд разгона, 120 секунд измерения, три последовательных участка приблизительно по 40 секунд; далее ожидание осушения.",
        "- Скорость ECS рассчитана только по уникальным долговечным `complete` в PostgreSQL, доступным через штатный API «Событий». Монотонные интервалы подачи и API-проб измерены на хосте; часы контейнера и хоста не вычитаются.",
        "",
        "## Скорость и отставание",
        "",
        "| Случай | Файл, строк/с по участкам | Tail, строк/с по участкам | Complete ECS/с по участкам | ECS/с за 120 с | Kafka backlog в конце | Осушение, с |",
        "| --- | --- | --- | --- | ---: | ---: | ---: |",
    ]
    def segment_values(key: str, current: list[str], result: dict) -> str:
        return " / ".join(number(sum(
            part["sources"][name][key] or 0 for name in current))
            for part in result["agent_input_segments"])

    for index, result in enumerate(results, 1):
        current = [name for name in result["agent_input_segments"][0]["sources"]
                   if not (result["case"] == "mixed" and name == "source-1")]
        ecs = " / ".join(number(total(part, "complete_ecs_rate_per_second"))
                         for part in result["segments"])
        backlog = sum(row["queue_positions_end"]
                      for row in result["main"]["sources"].values())
        label = f"{index}. {result['case']} {'архив' if result['archive_enabled'] else 'без архива'}"
        lines.append(
            f"| {label} | {segment_values('file_append_rows_per_second', current, result)} | "
            f"{segment_values('tail_read_rows_per_second', current, result)} | {ecs} | "
            f"{number(total(result['main'], 'complete_ecs_rate_per_second'))} | "
            f"{backlog} | {number(result['drain_seconds'])} |")
    lines += [
        "",
        "В смешанном случае столбцы файла и Tail относятся к текущему потоку; столбец ECS включает также большой файл. Позиции Kafka приведены как high минус committed по всем исходным разделам.",
        "",
        "## Задержки и доступность API",
        "",
        "| Случай | Источник | Подача→API p50/p95, с | Найдено/проверено ID | API запрос p50/p95, мс | Ошибки API |",
        "| --- | --- | --- | ---: | --- | ---: |",
    ]
    for index, result in enumerate(results, 1):
        for source, info in result["api_latency"].items():
            lag = info["latency_seconds"]
            request = result["api_request_ms"]
            lines.append(
                f"| {index} | {source} | {number(lag['p50'], 2)} / "
                f"{number(lag['p95'], 2)} | {info['observed']}/{info['sample_size']} | "
                f"{number(request['p50'], 1)} / {number(request['p95'], 1)} | "
                f"{sum(result['api_errors'].values())} |")
    lines += [
        "",
        "| Случай | HTTPS пакеты | HTTP статусы | Размер запроса p50/p95, байт | Время запроса p50/p95, мс | Upstream p50/p95, мс |",
        "| --- | ---: | --- | --- | --- | --- |",
    ]
    def percentiles(key: str, https: dict) -> str:
        pair = https[key]
        return f"{number(pair['p50'])}/{number(pair['p95'])}"

    for index, result in enumerate(results, 1):
        https = result["https"]
        if "error" in https:
            lines.append(f"| {index} | — | {https['error']} | — | — | — |")
            continue
        lines.append(
            f"| {index} | {https['batches']} | {https['status']} | "
            f"{percentiles('request_bytes', https)} | {percentiles('request_ms', https)} | "
            f"{percentiles('upstream_ms', https)} |")
    lines += [
        "",
        "Подача→API — верхняя оценка по моменту записи строки и первому положительному опросу, а для большого файла — только от начала копирования, не от фактического чтения Tail. HTTPS-метрики взяты из Nginx и отражают HTTP-байты и время запроса, включая ожидание upstream; TLS framing и отдельное ожидание Kafka callback сюда не выделены. Узкие API-пробы не включают сырой журнал; отсутствие ID и непройденные пробы указаны в таблице.",
        "",
        "## Ресурсы агента и сервера",
        "",
        "| Случай | Агент CPU сред./пик % ядра | Fluent Bit CPU сред./пик % ядра | Агент RAM начало/конец/пик MiB | Fluent Bit RAM начало/конец/пик MiB | Очередь конец/пик MiB | API CPU сред./пик % | Приёмник CPU сред./пик % | Kafka CPU сред./пик % | PostgreSQL CPU сред./пик % | Архив CPU сред./пик % | Телеметрия CPU сред./пик % |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    def cpu(summary: dict) -> str:
        return f"{number(summary.get('cpu_percent_of_one_core_mean'))}/{number(summary.get('cpu_percent_of_one_core_peak'))}"
    def server_cpu(summary: dict) -> str:
        return f"{number(summary.get('cpu_percent_mean'))}/{number(summary.get('cpu_percent_peak'))}"
    def ram(summary: dict) -> str:
        return "/".join(number(summary.get(key) / 1024 if summary.get(key) is not None else None)
                        for key in ("rss_kib_start", "rss_kib_end", "rss_kib_peak"))
    for index, result in enumerate(results, 1):
        process = _process_summary(result["agent_process_samples"],
                                   result["sample_elapsed_seconds"])
        server = _server_summary(result["server_samples"])
        queue = result["agent_queue_bytes"]
        lines.append(
            f"| {index} | {cpu(process['agent'])} | {cpu(process['fluent-bit'])} | "
            f"{ram(process['agent'])} | {ram(process['fluent-bit'])} | "
            f"{number(queue[-1]/2**20 if queue else None)}/"
            f"{number(max(queue)/2**20 if queue else None)} | "
            + " | ".join(server_cpu(server.get(service, {})) for service in
                         ("api", "agent-ingest", "kafka", "postgres", "archive-worker",
                          "ingest-telemetry-worker"))
            + " |")
    lines += [
        "",
        "| Случай | Фон хоста CPU/RAM % | Простой агента CPU сред./пик % ядра | Простой агента RAM начало/конец/пик MiB |",
        "| --- | --- | --- | --- |",
    ]
    for index, result in enumerate(results, 1):
        idle = result["agent_idle"]["agent"]
        background = result["host_background"]
        lines.append(
            f"| {index} | {number(background.get('cpu_percent_5s'))}/"
            f"{number(background.get('ram_percent'))} | {cpu(idle)} | {ram(idle)} |")
    lines += [
        "",
        "| Случай | Агент чтение/запись, операции | Агент чтение/запись, MiB | Fluent Bit чтение/запись, операции | Fluent Bit чтение/запись, MiB |",
        "| --- | --- | --- | --- | --- |",
    ]
    for index, result in enumerate(results, 1):
        process = _process_summary(result["agent_process_samples"],
                                   result["sample_elapsed_seconds"])
        agent, fluent = process["agent"], process["fluent-bit"]
        lines.append(
            f"| {index} | {agent['read_ops_delta']}/{agent['write_ops_delta']} | "
            f"{number(agent['read_bytes_delta']/2**20)}/{number(agent['write_bytes_delta']/2**20)} | "
            f"{fluent['read_ops_delta']}/{fluent['write_ops_delta']} | "
            f"{number(fluent['read_bytes_delta']/2**20)}/{number(fluent['write_bytes_delta']/2**20)} |")
    lines += [
        "",
        "CPU процесса вычислен из `/proc` с проверенным Linux USER_HZ=100, RAM из VmRSS; API, приёмник, Kafka, PostgreSQL и worker — отдельно по Docker stats. Диск процесса учитывает read_bytes/write_bytes и syscr/syscw из `/proc`; BlockIO сервера доступен в исходном результате измерителя. Фон — общая загрузка Windows-хоста перед запуском агента, включая прочие процессы, и не вычитается из PID агента.",
        "",
        "## Диск, архив и целостность",
        "",
        "| Случай | PostgreSQL до/после MiB | Архив до/после MiB | Всего до/после MiB | Complete в конце | Уникальных delivery ID | Физические Kafka-дубли | Released complete | Осушено |",
        "| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- |",
    ]
    def pair(key: str, before: dict, after: dict) -> str:
        return f"{number(before[key]/2**20)}/{number(after[key]/2**20)}"

    for index, result in enumerate(results, 1):
        before, after = result["storage_before"], result["storage_after"]
        sources = result["after_drain"]["database"]["sources"]
        complete = sum(item["events"].get("complete", 0) for item in sources.values())
        released = sum(item["archive"]["released_complete"] for item in sources.values())
        unique = sum(item["unique_delivery_ids"] for item in result["integrity"].values())
        duplicates = sum(item["physical_kafka_duplicates"] for item in result["integrity"].values())
        lines.append(
            f"| {index} | {pair('postgres_volume_bytes', before, after)} | {pair('archive_volume_bytes', before, after)} | "
            f"{pair('combined_volume_bytes', before, after)} | {complete} | {unique} | {duplicates} | {released} | "
            f"{'да' if result['drained'] else 'нет'} |")
    lines += [
        "",
        "Размеры томов — выделенные блоки `du -s -B1`, а не только размер сжатого архива. `database_bytes`, отношения и WAL собираются из PostgreSQL и доступны в машинном выводе каждого случая. Изменение физических объёмов зависит от autovacuum и не является численным порогом TASK-53.",
        "",
        "## Причинный вывод и ограничения",
        "",
        "Вывод об ограничивающем звене требует сопоставить строки, Tail, HTTPS, Kafka и ECS по всем восьми случаям. Автоматический отчёт фиксирует измеренные факты; после проверки таблиц следует указать влияние архива и порядок проверяемых улучшений до аналитического ревью.",
        "",
    ]
    return "\n".join(lines)


def _control_report(results: list[dict], digest: str, image_id: str,
                    server_images: dict[str, str], fingerprint: str,
                    selector: str = "single-archive-control") -> str:
    def positions(boundary: dict) -> tuple[int, int]:
        parts = boundary["kafka"]["source-0"]["partitions"]
        return (sum(part["high"] - part["low"] for part in parts),
                sum(max(0, (part["committed_next"] or 0) - part["low"])
                    for part in parts))

    lines = [
        "## Точные одиночные интервалы с архивом и телеметрией",
        "",
        ("Команда: `python -B scripts/agent_test_profiles.py managed-development "
         f"--managed-ingest-performance {selector}`."),
        (f"Установленный DEB 0.1.6 в Ubuntu 24.04, SHA-256 `{digest}`, образ `{image_id}`. "
        f"Отпечаток кода измерителя и сервера SHA-256 `{fingerprint}`. "
        "Один агент, один источник, 400 строк/с в генераторе, три раздела Kafka, "
        "те же серверные лимиты, сборщик телеметрии и архивный worker."),
        "Серверные образы (ID): " + ", ".join(
            f"{name} `{server_images[name]}`" for name in
            ("api", "agent-ingest", "kafka", "postgres", "archive-worker",
             "ingest-telemetry-worker", "proxy")) + ".",
        "",
        ("Границы запускаются отдельным потоком на 30, 70, 110 и 150 секундах "
        "монотонного времени хоста. Сначала читается счётчик уникальных "
        "долговечных `complete` в горячей таблице и освобождённом архиве, затем "
        "курсор Tail и позиции Kafka. Для каждого счётчика скорость делится на "
        "его собственную фактическую длительность. Генератор продолжает подавать "
        "строки до завершения последнего снимка; дополнительные строки после "
        "150-й секунды входят в проверку целостности, но не в измеренные участки."),
        "",
        ("| Прогон | Граница, с по плану | Начало/конец снимка, с | "
        "Вход/снимок ECS/Tail/Kafka, с | Подано | Прочитано Tail | "
        "Уникальных complete | Kafka high/committed/backlog | ECS-запрос, с |"),
        "| --- | ---: | --- | --- | ---: | ---: | ---: | --- | ---: |",
    ]
    for run_index, result in enumerate(results, 1):
        for boundary in result["control_boundaries"]:
            high, committed = positions(boundary)
            tail = _tail_rows(result["control_input_path"],
                              boundary["tail_cursor_bytes"]["source-0"])
            lines.append(
                f"| {run_index} | {boundary['scheduled_seconds']:.0f} | "
                f"{boundary['entered_seconds']:.3f}/{boundary['completed_seconds']:.3f} | "
                f"{boundary['input_seconds']:.3f}/{boundary['ecs_seconds']:.3f}/"
                f"{boundary['tail_seconds']:.3f}/{boundary['kafka_seconds']:.3f} | "
                f"{boundary['input_submitted']['source-0']} | {tail} | "
                f"{boundary['complete']['source-0']} | "
                f"{high}/{committed}/{high - committed} | "
                f"{boundary['ecs_query_seconds']:.3f} |")
    lines += [
        "",
        ("| Прогон | Участок | Длительность вход/ECS/Tail/Kafka, с | "
        "Подано, строк/с | Tail, строк/с | Complete ECS, событий/с | "
        "Порог 100 ECS/с | Вход Tail ≥350/с | Backlog начало→конец |"),
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for run_index, result in enumerate(results, 1):
        for index, part in enumerate(result["control_segments"], 1):
            seconds = part["seconds"]
            lines.append(
                f"| {run_index} | {30 + (index - 1) * 40}–{30 + index * 40} | "
                f"{seconds['input']:.3f}/{seconds['ecs']:.3f}/"
                f"{seconds['tail']:.3f}/{seconds['kafka']:.3f} | "
                f"{part['input_delta']} / {part['input_rate']:.3f} | "
                f"{part['tail_delta']} / {part['tail_rate']:.6f} | "
                f"{part['complete_delta']} / {part['complete_rate']:.6f} | "
                f"{'да' if part['complete_passes'] else '**нет**'} | "
                f"{'да' if part['tail_passes'] else '**нет**'} | "
                f"{part['kafka_backlog_start']}→{part['kafka_backlog_end']} |")
    lines += [
        "",
        ("| Прогон | Подача до остановки, с | Сохранено complete / подано | "
        "Released complete | Контрольные ID через API | Физические Kafka-дубли | "
        "Осушение, с |"),
        "| --- | ---: | --- | ---: | --- | ---: | ---: |",
    ]
    for run_index, result in enumerate(results, 1):
        expected = result["input_written"]["source-0"]
        source = result["after_drain"]["database"]["sources"]["source-0"]
        api = result["api_latency"]["source-0"]
        lines.append(
            f"| {run_index} | {result['feed_finished_seconds']:.3f} | "
            f"{source['events'].get('complete', 0)}/{expected} | "
            f"{source['archive']['released_complete']} | "
            f"{api['observed']}/{api['sample_size']} | "
            f"{result['integrity']['source-0']['physical_kafka_duplicates']} | "
            f"{result['drain_seconds']:.1f} |")
    passed = [part["complete_passes"] for result in results
             for part in result["control_segments"]]
    lines += [
        "",
        (f"**Итог порога:** все {len(passed)} корректно измеренных участка ≥100 ECS/с."
         if all(passed) else
         "**Итог порога:** минимум 100 ECS/с не подтверждён на всех участках; "
         "значения ниже порога приведены без округления в таблице."),
        ("Недостающие глубокие тайминги Kafka → ECS, смешанный вход, длительный "
        "ресурсный профиль и детальная разбивка хранилища остаются ограничениями "
        "для итоговой TASK-57. Этот контроль их не заменяет."),
    ]
    return "\n".join(lines) + "\n"


def _reset_stand(compose: list[str], project: str, env: dict, run: Path,
                 before: dict, command) -> None:
    """Reset only mounted, project-labelled data; frontend is unused here."""
    from agent_test_profiles import (
        ingest_matrix_volume_names,
        record_compose_volumes,
        remove_recorded_volumes,
    )
    declared = ingest_matrix_volume_names(compose, project, env)
    present = set(_docker(env, "volume", "ls", "--format", "{{.Name}}").splitlines())
    owned = set(_docker(env, "volume", "ls", "--filter",
                        f"label=com.docker.compose.project={project}",
                        "--format", "{{.Name}}").splitlines())
    required = {f"{project}_{name}" for name in ("postgres_data", "kafka_data", "archive_data")}
    if not required.issubset(owned) or not owned.issubset(declared) or owned & set(before["volumes"]):
        raise RuntimeError("managed matrix volumes are absent, foreign or pre-existing")
    containers = set(_docker(env, "ps", "-aq", "--no-trunc", "--filter",
                             f"label=com.docker.compose.project={project}").splitlines())
    for volume in owned:
        details = json.loads(_docker(env, "volume", "inspect", volume))[0]
        if (volume not in present or details.get("Name") != volume or
                (details.get("Labels") or {}).get("com.docker.compose.project") != project):
            raise RuntimeError(f"unproven managed matrix volume: {volume}")
        attached = set(_docker(env, "ps", "-aq", "--no-trunc", "--filter",
                               f"volume={volume}").splitlines())
        if not attached or not attached.issubset(containers):
            raise RuntimeError(f"foreign attachment to managed matrix volume: {volume}")
    record_compose_volumes(project, env, run)
    command([*compose, "down", "--volumes", "--remove-orphans"], env=env)
    remove_recorded_volumes(project, env, run, before)
    if (_docker(env, "ps", "-aq", "--filter", f"label=com.docker.compose.project={project}")
            or _docker(env, "volume", "ls", "--filter", f"label=com.docker.compose.project={project}",
                       "--format", "{{.Name}}")
            or _docker(env, "network", "ls", "--filter", f"label=com.docker.compose.project={project}",
                       "--format", "{{.Name}}")):
        raise RuntimeError("managed matrix reset left project resources")


def _case(compose: list[str], project: str, env: dict, run: Path, image: str,
          digest: str, name: str, archived: bool, command,
          *, precise_boundaries: bool = False) -> dict:
    case_run = run / f"task53-{name}-{'archive' if archived else 'control'}-{uuid4().hex[:6]}"
    logs = case_run / "logs"
    logs.mkdir(parents=True)
    database = Database(env["TEST_DATABASE_URL"])
    container = None
    volume = None
    writer = None
    stop = Event()
    resource_stop = Event()
    resource_thread = None
    resources: list[dict] = []
    api_stop = Event()
    api_thread = None
    boundary_stop = Event()
    boundary_thread = None
    try:
        rates = [400 if precise_boundaries else 360] if name != "triple" else [120, 120, 120]
        for index in range(len(rates) + (name == "mixed")):
            (logs / f"source-{index}.log").write_text(_line_for(0), encoding="utf-8", newline="\n")
        bulk = None
        if name == "mixed":
            bulk = case_run / "bulk.log"
            with bulk.open("w", encoding="utf-8", newline="\n") as stream:
                for index in range(1, BULK_ROWS + 1):
                    stream.write(_line_for(index))
        try:
            import psutil
            host_background = {"cpu_percent_5s": psutil.cpu_percent(interval=5),
                               "ram_percent": psutil.virtual_memory().percent}
        except ImportError:
            host_background = {"error": "psutil_unavailable"}
        container, volume, agent_id = _agent_start(env, project, image, case_run, database)
        _wait("sample topic", lambda: _ready_topic(database, agent_id, None), seconds=120)
        idle = []
        idle_started = time.monotonic()
        for _ in range(5):
            idle.append({"elapsed_seconds": time.monotonic() - idle_started,
                         "processes": _processes(env, container)})
            time.sleep(1)
        inputs = [_source(database, agent_id, f"source-{i}", logs / f"source-{i}.log",
                          rate, False) for i, rate in enumerate(rates)]
        if bulk is not None:
            inputs.append(_source(database, agent_id, f"source-{len(rates)}",
                                  logs / f"source-{len(rates)}.log", 0, True))
        api = _Api(env)
        admin = _create_admin(command, env)
        api.login(*admin)
        samples: list[_ApiSample] = []
        errors: list[str] = []
        done: list[tuple[float, str]] = []
        observed: list[dict] = []
        before_volume = _volume_sizes(compose, env, command, allocated=True)
        started = time.monotonic()
        before = _sample(database, inputs, compose, env, command, started, container)
        if precise_boundaries:
            started = time.monotonic()
        resource_thread = Thread(target=_resource_sampler,
                                 args=(env, container, started, resource_stop, resources),
                                 daemon=False)
        resource_thread.start()
        writer = Thread(target=_feed_paced,
                        args=(inputs, started, stop, samples, errors, done),
                        kwargs={"until_stopped": precise_boundaries},
                        daemon=False)
        boundaries = []
        api_ms = []
        api_errors: Counter[str] = Counter()
        api_thread = Thread(target=_api_sampler,
                            args=(api, samples, api_ms, api_errors, api_stop),
                            daemon=False)
        api_thread.start()
        writer.start()
        bulk_started = False
        if precise_boundaries:
            boundary_errors: list[str] = []
            def collect_boundaries() -> None:
                try:
                    for target in _control_targets(started):
                        if boundary_stop.wait(max(0, target - time.monotonic())):
                            return
                        boundaries.append(_control_boundary(
                            database, inputs, env, container, started, target))
                except Exception as error:  # noqa: BLE001 -- preserve failed probe.
                    boundary_errors.append(f"{type(error).__name__}: {error}")
            boundary_thread = Thread(target=collect_boundaries, daemon=False)
            boundary_thread.start()
            boundary_thread.join(timeout=180)
            stop.set()
            if boundary_thread.is_alive() or boundary_errors:
                raise RuntimeError(f"precise boundary capture failed: {boundary_errors}")
        else:
            next_sample = started + 10
            while time.monotonic() - started < 150 or writer.is_alive():
                elapsed = time.monotonic() - started
                if elapsed >= 30 and not boundaries:
                    boundaries.append(_sample(database, inputs, compose, env, command,
                                              started, container))
                    if bulk is not None:
                        with (logs / f"source-{len(rates)}.log").open("a", encoding="utf-8", newline="\n") as target, bulk.open("r", encoding="utf-8") as source:
                            shutil.copyfileobj(source, target, length=1024 * 1024)
                        bulk_started = True
                        bulk_item = inputs[-1]
                        appeared_mono = time.monotonic()
                        appeared_at = datetime.now(UTC).isoformat()
                        for index in range(0, BULK_ROWS + 1, BULK_ROWS // 20):
                            line = _line_for(index)
                            samples.append(_ApiSample(
                                bulk_item.source_id, bulk_item.name, _rid(line),
                                line.rstrip("\n"), appeared_at, appeared_mono))
                if boundaries and len(boundaries) < 3 and elapsed >= 30 + 40 * len(boundaries):
                    boundaries.append(_sample(database, inputs, compose, env, command,
                                              started, container))
                if elapsed >= next_sample:
                    observed.append(_sample(database, inputs, compose, env, command,
                                            started, container))
                    next_sample += 10
                time.sleep(0.05)
        writer.join(timeout=10)
        resource_stop.set()
        resource_thread.join(timeout=20)
        if writer.is_alive() or errors:
            raise RuntimeError(f"input generator did not sustain requested rate: {errors[:3]}")
        end = _sample(database, inputs, compose, env, command, started, container)
        if not precise_boundaries:
            boundaries.append(end)
        if len(boundaries) != 4:
            raise RuntimeError("three measured segments were not observed")
        control_segments = None
        if precise_boundaries:
            control_segments = [_control_segment(a, b, inputs[0])
                                for a, b in pairwise(boundaries)]
            segments = [{"actual_seconds": part["seconds"]["ecs"],
                         "sources": {inputs[0].name: {
                             "complete_ecs_rate_per_second": part["complete_rate"],
                             "complete_ecs_delta": part["complete_delta"]}}}
                        for part in control_segments]
            agent_input_segments = [{"seconds": part["seconds"]["input"],
                                     "sources": {inputs[0].name: {
                                         "file_append_rows_per_second": part["input_rate"],
                                         "tail_read_rows_per_second": part["tail_rate"]}}}
                                    for part in control_segments]
        else:
            segments = [_interval_rates(a, b, inputs) for a, b in pairwise(boundaries)]
            agent_input_segments = []
            for first, last in pairwise(boundaries):
                duration = last["elapsed_seconds"] - first["elapsed_seconds"]
                sources = {}
                for item in inputs:
                    before_rows = _tail_rows(item.path, first["tail_cursor_bytes"][item.name])
                    after_rows = _tail_rows(item.path, last["tail_cursor_bytes"][item.name])
                    sources[item.name] = {
                        "file_append_rows_per_second": round(
                            (last["input_submitted"][item.name] -
                             first["input_submitted"][item.name]) / duration, 3),
                        "tail_read_rows_per_second": round(
                            (after_rows - before_rows) / duration, 3)
                        if before_rows is not None and after_rows is not None else None,
                        "tail_behind_rows_at_end": (
                            last["input_submitted"][item.name] - after_rows
                            if after_rows is not None else None),
                    }
                agent_input_segments.append({"seconds": duration, "sources": sources})
        expected_total = sum(item.expected_file_rows if item.existing_file
                             else item.submitted for item in inputs)
        drain_deadline = time.monotonic() + max(600, expected_total / 90 + 60)
        drained = False
        while time.monotonic() < drain_deadline:
            latest = _sample(database, inputs, compose, env, command, started, container)
            observed.append(latest)
            if all(latest["database"]["sources"][item.name]["events"].get("complete", 0)
                   >= (item.expected_file_rows if item.existing_file else item.submitted)
                   for item in inputs) and (not archived or all(
                       latest["database"]["sources"][item.name]["archive"]["released_complete"]
                       >= (item.expected_file_rows if item.existing_file else item.submitted)
                       for item in inputs)):
                drained = True
                break
            time.sleep(5)
        after_volume = _volume_sizes(compose, env, command, allocated=True)
        api_stop.set()
        api_thread.join(timeout=30)
        for _ in range(3):
            api_errors.update(_poll_samples(api, samples, api_ms,
                                            max_checks=len(samples), narrow_time=True))
            if all(sample.first_seen_at for sample in samples):
                break
            time.sleep(2)
        integrity = _delivery_integrity(database, inputs)
        for item in inputs:
            expected = item.expected_file_rows if item.existing_file else item.submitted
            if integrity[item.name]["unique_delivery_ids"] > expected:
                raise RuntimeError("unexpected delivery identity count")
        if precise_boundaries:
            elapsed = boundaries[-1]["ecs_seconds"] - boundaries[0]["ecs_seconds"]
            rates_main = {"actual_seconds": round(elapsed, 6), "sources": {
                inputs[0].name: {"complete_ecs_rate_per_second": round(
                    (boundaries[-1]["complete"][inputs[0].name] -
                     boundaries[0]["complete"][inputs[0].name]) / elapsed, 3)}}}
        else:
            rates_main = _interval_rates(boundaries[0], boundaries[-1], inputs)
        result = {
            "case": name, "archive_enabled": archived,
            "package_sha256": digest, "package_version": "0.1.6",
            "agent_os": "Ubuntu 24.04 container", "input_rates": rates,
            "host_background": host_background,
            "agent_idle": _process_summary(
                [point["processes"] for point in idle],
                [point["elapsed_seconds"] for point in idle]),
            "input_written": {item.name: item.submitted for item in inputs},
            "feed_finished_seconds": round(done[0][0] - started, 3) if done else None,
            "generator_lag_ms": {item.name: _percentiles(item.schedule_lag_ms)
                                 for item in inputs if not item.existing_file},
            "bulk_started": bulk_started,
            "drained": drained,
            "segments": segments, "agent_input_segments": agent_input_segments,
            "control_boundaries": boundaries if precise_boundaries else None,
            "control_segments": control_segments,
            "control_input_path": inputs[0].path if precise_boundaries else None,
            "main": rates_main,
            "drain_seconds": round(latest["elapsed_seconds"] - end["elapsed_seconds"], 3),
            "before": before, "measure_end": end, "after_drain": latest,
            "storage_before": _storage_measurement(before, before_volume, "before"),
            "storage_after": _storage_measurement(latest, after_volume, "after"),
            "api_latency": _samples_report(samples, inputs),
            "api_request_ms": _percentiles(api_ms), "api_errors": dict(api_errors),
            "https": _https_summary(env, project),
            "integrity": integrity,
            "agent_process_samples": [x["processes"] for x in resources],
            "sample_elapsed_seconds": [x["elapsed_seconds"] for x in resources],
            "agent_queue_bytes": [x["queue_bytes"] for x in resources
                                  if x["queue_bytes"] is not None],
            "tail_cursor_bytes": [x["tail_cursor_bytes"] for x in observed],
            "server_samples": [x["server_stats"] for x in observed],
        }
        print("MANAGED_INGEST_RESULT " + json.dumps(_compact_result(result), default=str,
                                                    separators=(",", ":")),
              flush=True)
        return result
    finally:
        stop.set()
        resource_stop.set()
        api_stop.set()
        boundary_stop.set()
        if writer is not None:
            writer.join(timeout=10)
        if boundary_thread is not None:
            boundary_thread.join(timeout=180)
        if resource_thread is not None:
            resource_thread.join(timeout=20)
        if api_thread is not None:
            api_thread.join(timeout=30)
        database.dispose()
        if container is not None or volume is not None:
            _agent_stop(env, project)


def run_managed_performance(compose: list[str], project: str, env: dict, run: Path,
                            before: dict, services: list[str], selector: str, command) -> None:
    from agent_test_profiles import (
        check_config,
        verify_api_metadata,
        verify_kafka_metadata,
    )
    if env.get("COMPOSE_PROJECT_NAME") != project or project == "diploma":
        raise RuntimeError("performance profile requires isolated Compose project")
    image, digest = _installed_image(env, project, run)
    image_id = _docker(env, "image", "inspect", "--format", "{{.Id}}", image)
    tracked = [ROOT / "backend" / "pyproject.toml", ROOT / "docker-compose.yml",
               ROOT / "docker-compose.dev.yml", ROOT / "nginx" / "dev.conf"]
    for folder in ("backend/app", "managed_agent", "scripts"):
        tracked.extend(path for path in (ROOT / folder).rglob("*.py")
                       if path.name != "__pycache__")
    fingerprint_hasher = hashlib.sha256()
    for path in sorted(tracked):
        fingerprint_hasher.update(path.relative_to(ROOT).as_posix().encode())
        fingerprint_hasher.update(hashlib.sha256(path.read_bytes()).digest())
    fingerprint = fingerprint_hasher.hexdigest()
    revision = command(["git", "rev-parse", "HEAD"], env=env, capture=True).strip()
    server_images = {}
    for service in (*services, "archive-worker"):
        cid = command([*compose, "ps", "-a", "-q", service], env=env, capture=True).strip()
        if cid:
            server_images[service] = _docker(env, "inspect", "--format", "{{.Image}}", cid)
        elif service == "archive-worker":
            server_images[service] = _docker(
                env, "image", "inspect", "--format", "{{.Id}}",
                f"{project}-archive-worker")
    control_mode = selector in ("single-archive-control", "single-archive-telemetry")
    if selector == "matrix":
        cases = CASES
    elif selector == "single-archive-control":
        cases = (("single", True), ("single", True))
    elif selector == "single-archive-telemetry":
        cases = (("single", True),)
    else:
        cases = ((selector, False), (selector, True))
    results = []
    for index, (name, archived) in enumerate(cases):
        if index:
            _reset_stand(compose, project, env, run, before, command)
            check_config(compose, project, env, run)
            command([*compose, "up", "-d", "--no-build", "--wait", *services], env=env)
            verify_kafka_metadata(compose, env)
            verify_api_metadata(compose, env)
        if archived:
            command([*compose, "up", "-d", "--no-build", "--wait", "archive-worker"], env=env)
        current_image_id = _docker(env, "image", "inspect", "--format", "{{.Id}}", image)
        if current_image_id != image_id:
            raise RuntimeError("installed package image changed during matrix")
        if control_mode:
            for service in ("api", "agent-ingest", "kafka", "postgres",
                            "archive-worker", "ingest-telemetry-worker", "proxy"):
                cid = command([*compose, "ps", "-q", service], env=env,
                              capture=True).strip()
                if not cid or _docker(env, "inspect", "--format", "{{.Image}}",
                                      cid) != server_images[service]:
                    raise RuntimeError(f"server image changed for {service}")
        result = _case(compose, project, env, run, image, digest, name, archived,
                       command, precise_boundaries=control_mode)
        telemetry_log = subprocess.run(
            ["docker", "logs", "--tail", "200",
             f"{project}-ingest-telemetry-worker-1"], env=env,
            capture_output=True, text=True, check=False, timeout=15)
        profiles = [line.split("telemetry_pass_profile", 1)[1].strip()
                    for line in (telemetry_log.stdout + telemetry_log.stderr).splitlines()
                    if "telemetry_pass_profile" in line]
        print("TELEMETRY_WORKER_PROFILE " + json.dumps({
            "case": len(results) + 1, "samples": profiles[-20:]},
            separators=(",", ":")), flush=True)
        if control_mode:
            expected = result["input_written"]["source-0"]
            source = result["after_drain"]["database"]["sources"]["source-0"]
            api = result["api_latency"]["source-0"]
            integrity = result["integrity"]["source-0"]
            if (not result["drained"] or
                    source["events"].get("complete", 0) != expected or
                    source["archive"]["released_complete"] != expected or
                    integrity["unique_delivery_ids"] != expected or
                    integrity["physical_kafka_duplicates"] != 0 or
                    api["observed"] != api["sample_size"] or
                    result["api_errors"] or
                    set(result["https"].get("status", {})) != {"200"}):
                raise RuntimeError("archive control failed integrity or API verification")
        results.append(result)
    report_path = run / "managed-ingest-performance.md"
    if selector == "matrix":
        report_path.write_text(
            _report(results, digest, image_id, server_images, revision, fingerprint),
            encoding="utf-8", newline="\n")
    elif control_mode:
        report_path.write_text(
            _control_report(results, digest, image_id, server_images, fingerprint, selector),
            encoding="utf-8", newline="\n")
    print("MANAGED_INGEST_MATRIX " + json.dumps({"package_sha256": digest,
          "agent_image_id": image_id, "code_sha256": fingerprint,
          "cases": [{"case": value["case"], "archive_enabled": value["archive_enabled"],
                     "rates": [round(sum(v["complete_ecs_rate_per_second"]
                                         for v in segment["sources"].values()), 3)
                               for segment in value["segments"]],
                     "api_errors": sum(value["api_errors"].values())}
                    for value in results]}, separators=(",", ":")), flush=True)
