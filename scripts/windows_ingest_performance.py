"""Isolated Windows Tail → Secure Forward → HTTPS → Kafka → ECS measurements."""

from __future__ import annotations

import hashlib
import json
import os
import re
import socket
import ssl
import statistics
import subprocess
import sys
import threading
import time
import urllib.request
from bisect import bisect_right
from contextlib import ExitStack, closing, contextmanager
from datetime import UTC, datetime
from itertools import pairwise
from pathlib import Path
from uuid import UUID, uuid4

import httpx
import psutil

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "backend"))

from agent_test_profiles import check_config, free_port
from ingest_baseline import _Api, _create_admin, _timing_summary
from managed_ingest_performance import (
    Database,
    ManagedAgentService,
    ManagedInput,
    Normalizer,
    SqlAlchemyManagedAgentRepository,
    _https_summary,
    _ready_topic,
    _wait,
)
from windows_ingest_metrics import (
    BOUNDARIES,
    MIN_RATE,
    WindowsIngestMetrics,
    rates,
    speed_result,
    telemetry_summary,
    telemetry_windows,
)
from windows_ingest_storage import finish_storage, materialized, physical
from windows_ingest_telemetry import confirmation_budget
from windows_ingest_variants import checked_config

from managed_agent.control import ControlClient, enroll
from managed_agent.fluent_config import SourceSpec, render
from managed_agent.forward import ForwardReceiver
from managed_agent.history import MAX_INITIAL_SCAN_BYTES
from managed_agent.identity import ensure_local_identity
from managed_agent.ingest import IngestClient, IngestUnavailable
from managed_agent.packaging.build_msi import (
    FLUENT_DLL_SHA256,
    FLUENT_EXE_SHA256,
    sha256,
)
from managed_agent.runtime import _file_cursor, _queue_bytes
from managed_agent.state import State

BGL = ROOT / ".dev/bgl-003-full/input/BGL-full.jsonl"
RULE = ROOT / "harness/experiments/003-bgl/normalizer-full.json"
PREFIX_HASH = "b33468005adc20860d8c14777098e9b89461e3647da841f7a683a7b549dd40cb"
BASE_MSI = "e6408a8b4844e84798df7ea7a5b0ce48eff1357a19456d3a032a6a759fb58528"


# Short diagnostic only. Keep the same server image, real producer, persistence
# and response path. No timing hooks in either 60k comparison or failure test.
_PUBLISH_TIMING = """
import time, uvicorn
from app.agent_ingest_app import app
from app.agent_ingest_producer import ConfluentDeliveryProducer
from app.services.implementations.agent_ingest import ManagedIngestService

def observe(cls, stage):
    publish = cls.publish
    def measured(self, *args, **kwargs):
        started = time.monotonic_ns()
        result = publish(self, *args, **kwargs)
        print("PUBLISH_NS", stage, time.monotonic_ns() - started, flush=True)
        return result
    cls.publish = measured

observe(ConfluentDeliveryProducer, "kafka")
observe(ManagedIngestService, "service")
uvicorn.run(app, host="0.0.0.0", port=8001, workers=1)
"""


def trace_publications(compose, env, run, root, command):
    overlay = root / "timing.json"
    overlay.write_text(json.dumps({"services": {
        "agent-ingest": {"command": ["python", "-B", "-c", _PUBLISH_TIMING]},
        "api": {"environment": {"DIPLOMA_INGEST_TIMING": "1"}},
    }}), encoding="utf-8")
    traced = [*compose, "-f", str(overlay)]
    check_config(traced, env["COMPOSE_PROJECT_NAME"], env, run)
    command([*traced, "up", "-d", "--no-build", "--no-deps", "--wait", "agent-ingest", "api"],
            env=env, timeout=120)


def publication_times(compose, env, command, requests):
    # One sequential work input. The immediately preceding request was the probe.
    logs = command([*compose, "logs", "--no-color", "--no-log-prefix", "agent-ingest"],
                   env=env, capture=True, timeout=30)
    phases = {}
    for name in ("service", "kafka"):
        values = re.findall(rf"^PUBLISH_NS {name} ([0-9]+)", logs, re.MULTILINE)
        if not requests or len(values) < requests + 1:
            raise RuntimeError("Missing server publication timings")
        phases[name] = [int(value) / 1e6 for value in values[-requests:]]
    exclusive = [s - k for s, k in zip(phases["service"], phases["kafka"], strict=True)]
    if min(exclusive) < 0:
        raise RuntimeError("Inconsistent publish timings")
    return {"requests": requests, "service_ms": statistics.median(phases["service"]),
            "kafka_ms": statistics.median(phases["kafka"]), "other_ms": statistics.median(exclusive)}


def extract_fluent(directory: Path, version: str) -> Path:
    """Read the embedded CAB, never run MSI actions or access the installed service."""
    import ctypes
    from contextlib import ExitStack

    packages = ROOT / "dist/managed-agent"
    msi = packages / f"diploma-managed-agent_{version}_windows11_x64.msi"
    digest = sha256(msi)
    sums = (packages / f"SHA256SUMS-{version}.txt").read_text(encoding="utf-8")
    if (version == "0.1.10" and digest != BASE_MSI) or [digest, msi.name] not in [
        line.split() for line in sums.splitlines()
    ]:
        raise ValueError("unverified Windows package")
    directory.mkdir()
    cab = directory / "payload.cab"
    installer = ctypes.WinDLL("msi")
    with ExitStack() as stack:
        def check(code):
            if code:
                raise ctypes.WinError(code)

        def handle(function, *args):
            result = ctypes.c_uint()
            check(function(*args, ctypes.byref(result)))
            stack.callback(installer.MsiCloseHandle, result)
            return result

        def query(sql):
            view = handle(installer.MsiDatabaseOpenViewW, db, sql)
            check(installer.MsiViewExecute(view, 0))
            return view

        db = handle(installer.MsiOpenDatabaseW, str(msi), None)
        members = {}
        def field(index):
            value = ctypes.create_unicode_buffer(256)
            size = ctypes.c_uint(len(value))
            check(installer.MsiRecordGetStringW(record, index, value, ctypes.byref(size)))
            return value.value

        view = query("SELECT File, FileName FROM File")
        while True:
            record = ctypes.c_uint()
            status = installer.MsiViewFetch(view, ctypes.byref(record))
            if status == 259:  # ERROR_NO_MORE_ITEMS
                break
            check(status)
            stack.callback(installer.MsiCloseHandle, record)
            members[field(2).split("|")[-1]] = field(1)
        record = handle(installer.MsiViewFetch, query("SELECT Data FROM _Streams WHERE Name='cab1.cab'"))
        buffer = ctypes.create_string_buffer(1024 * 1024)
        with cab.open("xb") as stream:
            while True:
                size = ctypes.c_uint(len(buffer))
                check(installer.MsiRecordReadStream(record, 1, buffer, ctypes.byref(size)))
                if not size.value:
                    break
                stream.write(buffer.raw[:size.value])
    for name, expected in (("fluent-bit.exe", FLUENT_EXE_SHA256), ("fluent-bit.dll", FLUENT_DLL_SHA256)):
        member = members[name]
        if not member.replace("_", "").isalnum() or not member.isascii():
            raise ValueError("unexpected cabinet member")
        subprocess.run(
            [str(Path(os.environ["SystemRoot"]) / "System32/expand.exe"), str(cab),
             "-F:" + member, str(directory)], check=True, stdout=subprocess.DEVNULL,
            env={**os.environ, "TEMP": str(directory), "TMP": str(directory)},
        )
        output = directory / name
        (directory / member).rename(output)
        if sha256(output) != expected:
            raise RuntimeError("Fluent Bit checksum mismatch")
    print(f"Windows MSI {version} {digest}, Fluent Bit 5.2.1 EXE and DLL verified", flush=True)
    return directory / "fluent-bit.exe"


def copy_prefix(path: Path, rows: int) -> list[int]:
    ends = []
    digest = hashlib.sha256()
    with BGL.open("rb") as source, path.open("xb") as target:
        for index in range(max(rows, 60_000)):
            data = source.readline()
            if not data.endswith(b"\n"):
                raise ValueError("incomplete BGL prefix")
            digest.update(data)
            if index == 59_999 and (source.tell() != 9_092_656 or digest.hexdigest() != PREFIX_HASH):
                raise ValueError("unexpected BGL prefix")
            if index < rows:
                target.write(data)
                ends.append(target.tell())
    print(f"Rows={rows} bytes={ends[-1]} SHA256={sha256(path)}", flush=True)
    return ends


def prepare_source(database, state, env, run, path, *, glob, api=None):
    """Use a fresh enrollment and the normal control protocol without starting a service."""
    def service(session):
        return ManagedAgentService(SqlAlchemyManagedAgentRepository(session))

    with database.session_factory() as session:
        created = service(session).create_agent(f"Windows Tail {uuid4()}", "windows")
        normalizer = Normalizer(name=f"BGL {uuid4()}", rule=json.loads(RULE.read_bytes()))
        session.add(normalizer)
        session.commit()
        normalizer_id = normalizer.id

    origin = "https://localhost:" + env["DEV_HTTPS_BIND"].split(":")[1]
    secret = state.path.parent / "control.secret"
    agent_id = UUID(enroll(state, origin, run / "ca.pem", secret, created["registration_code"]))
    control = ControlClient(state, secret)
    ingest = IngestClient(state, secret.with_name("ingest.secret"))
    _wait("sample topic", lambda: _ready_topic(database, agent_id, None), seconds=120)
    kind = "glob" if glob else "file"
    selector = str(path.with_name("*.jsonl") if glob else path)
    with database.session_factory() as session:
        entry = service(session).create_input(agent_id, {
            "kind": kind, "selector": selector, "read_from_head": True,
        })
        input_id = entry.id

    probe = None

    def apply(expected, outcome=None):
        cmd = control.poll()
        # Stop and resume address the local source (the managed input UUID).
        field = "source_id" if expected in {"stop_source", "resume_source"} else "input_id"
        if not cmd or cmd["type"] != expected or cmd.get(field) != str(input_id):
            raise RuntimeError(f"Expected {expected}")
        state.set("revision", str(cmd["revision"]))
        observations = {}
        if api:
            if expected == "activate_source":
                # AgentRuntime acknowledges activation only after Tail starts.
                return cmd["command_id"]
            from windows_ingest_agent import control_observations
            observations = probe.observations() if probe else control_observations(state)
        state.queue_report({"command_id": cmd["command_id"], "revision": cmd["revision"],
                            "status": "applied", "observed_at": datetime.now(UTC).isoformat(),
                            "outcome": outcome or {}, "observations": observations})
        if not control.send_next_report():
            raise RuntimeError("Missing control acknowledgement")

    apply("prepare_source")
    with database.session_factory() as session:
        sample = service(session).sample(input_id)
        draft = session.get(ManagedInput, input_id).draft_id
    with path.open(encoding="utf-8") as stream:
        first = stream.readline().rstrip("\r\n")
    ingest.send(None, "sample", [{"delivery_id": str(uuid4()), "ordinal": 0,
                                  "timestamp": datetime.now(UTC).isoformat(), "log": first}],
                draft_id=str(draft), sample_run_id=str(sample), input_id=str(input_id))
    apply("sample_source", {"count": 1})
    with database.session_factory() as session:
        source_id = service(session).activate(input_id, f"BGL {uuid4()}", normalizer_id).id
    _wait("work topic", lambda: _ready_topic(database, agent_id, source_id), seconds=120)
    activation = apply("activate_source")
    spec = SourceSpec(str(input_id), kind, selector)
    state.put_source(spec, "active", int(state.get("revision")))
    state.bind_source(spec.source_id, str(source_id))
    if api:
        from windows_ingest_agent import AgentProbe
        probe = AgentProbe(state, spec, path, api, activation=activation)

    def switch(*, paused):
        with database.session_factory() as session:
            if paused:
                service(session).stop_input(input_id)
            else:
                service(session).resume_input(input_id)
        status = "paused" if paused else "active"
        state.set_source_status(spec.source_id, status)
        apply("stop_source" if paused else "resume_source")

        def reached():
            with database.session_factory() as session:
                return session.get(ManagedInput, input_id).state == status

        _wait(f"test input {status}", reached, seconds=120)

    return spec, source_id, _ready_topic(database, agent_id, source_id), switch, probe


class Delivery(IngestClient):
    """Observe requests and ACKs at their actual boundaries, without logging contents."""

    def __init__(self, state, *, reuse, lose_first=False):
        super().__init__(state, state.path.parent / "ingest.secret", windows=reuse)
        self.lose_first = lose_first
        self.lost = threading.Event()
        self.lost_count = 0
        self.deliveries = {}
        self.confirmed = set()
        self.groups = []
        self.elapsed = []
        self.http = []
        self.before_forward = []
        self.before_post = []
        self.tcp = []
        self.tls = []
        self.ack_at = []
        self.repeated = self.failed = 0
        self.error = None
        self.agent = None

    def _post(self, client, agent_id, batch_id, payload, count):
        start = time.perf_counter()
        if self.groups and len(self.groups) > len(self.before_post):
            self.before_post.append(start - self.groups[-1][0])

        def trace(event, info):
            nonlocal connecting
            if event in {"connection.connect_tcp.started", "connection.start_tls.started"}:
                connecting = time.perf_counter()
            elif event == "connection.connect_tcp.complete":
                self.tcp.append(time.perf_counter() - connecting)
            elif event == "connection.start_tls.complete":
                self.tls.append(time.perf_counter() - connecting)

        def observe(request):
            request.extensions["trace"] = trace

        def drop_reply(response):
            # At the response headers Kafka has accepted this part. Never
            # let the real client consume or validate the confirmation body.
            if response.status_code == 200 and not self.lost.is_set():
                self.lost_count = count
                response.close()
                self.lost.set()
                raise httpx.ReadError("injected response loss")

        connecting = start
        client.event_hooks["request"] = [observe]
        client.event_hooks["response"] = [drop_reply] if self.lose_first else []
        super()._post(client, agent_id, batch_id, payload, count)
        self.http.append(time.perf_counter() - start)

    def deliver(self, input_id, records):
        start = time.perf_counter()
        self.groups.append((start, len(records)))
        self.before_forward.append(time.time() - datetime.fromisoformat(records[0]["timestamp"]).timestamp())
        for item in records:
            offset = item.get("origin_offset")
            identity = item["delivery_id"]
            if offset in self.deliveries:
                self.repeated += 1
            if offset is None or self.deliveries.setdefault(offset, identity) != identity:
                self.error = "Missing offset or changed delivery ID"
                raise IngestUnavailable(self.error)
        try:
            return self.send(self.state.bound_source_id(input_id), "work", records, input_id=input_id)
        except IngestUnavailable:
            self.failed += 1
            raise
        finally:
            self.elapsed.append(time.perf_counter() - start)

    def ack(self, tag, records):
        if self.agent:
            self.agent.confirm(tag, records)
        self.confirmed.update(item["delivery_id"] for item in records)
        self.ack_at.append(time.perf_counter())


@contextmanager
def receiver_for(spec, directory, delivery, *, case, drain=False):
    port = free_port()
    certificate = directory / "ca.pem"
    local = directory / "receiver"
    shared = ensure_local_identity(local, certificate)
    receiver = ForwardReceiver(host="127.0.0.1", port=port, cert=local / "receiver.pem",
                               key=local / "receiver.key", shared_key=shared.encode("ascii"),
                               source_for_tag=lambda tag: spec.source_id if tag == spec.tag else None,
                               deliver=delivery.deliver, on_confirmed=delivery.ack)
    thread = threading.Thread(target=receiver.serve, daemon=True)
    thread.start()
    try:
        if not receiver.ready.wait(5) or receiver.startup_error:
            raise RuntimeError("Local Secure Forward startup failed")
        if getattr(delivery, "agent", None):
            delivery.agent.receiver = receiver
        params = {"state_dir": directory, "ca_file": certificate, "shared_key": shared,
                  "receiver_port": port, "drain": drain}
        yield checked_config(case, spec, delivery, **params)
    finally:
        try:
            receiver.stop()
        finally:
            thread.join(5)
            if getattr(delivery, "agent", None):
                delivery.agent.receiver = None
            delivery.close()


def evidence(log):
    pauses = []
    pending = None
    failures = set()
    retries = set()
    content = log.read_text(encoding="utf-8", errors="replace")
    for line in content.splitlines():
        if "tail.0 paused (" in line or "tail.0 resume (" in line:
            instant = datetime.strptime(line[1:24], "%Y/%m/%d %H:%M:%S.%f").astimezone()
            if "paused" in line:
                pending = instant
            elif pending is not None:
                pauses.append((instant - pending).total_seconds())
                pending = None
        match = re.search(r"flush chunk '([^']+)'(, retry| succeeded at retry)", line)
        if match:
            (failures if "failed to flush" in line else retries).add(match[1])
    return {"pauses": len(pauses), "paused_seconds": sum(pauses),
            "pause_open": pending is not None,
            "failed_chunks": len(failures), "recovered_chunks": len(failures & retries),
            "write_errors": content.count("could not write forward entries"),
            "retry_attempts": content.count("failed to flush chunk")}


def describe(delivery):
    def median(values):
        values = list(values)
        return statistics.median(values) if values else None
    return {"groups": len(delivery.groups), "group_rows": median(n for _, n in delivery.groups),
            "median_forward_interval": median(b[0] - a[0] for a, b in pairwise(delivery.groups))
            if len(delivery.groups) > 1 else None, "median_send": median(delivery.elapsed),
            "requests": len(delivery.http), "median_post": median(delivery.http),
            "median_to_forward": median(delivery.before_forward),
            "median_prepare": median(delivery.before_post),
            "connections": len(delivery.tcp), "tcp": median(delivery.tcp),
            "tls": median(delivery.tls),
            "median_ack": median(ack - group[0] for ack, group in zip(
                delivery.ack_at, delivery.groups, strict=False)) if not delivery.failed else None,
            "repeated_ids": delivery.repeated, "unconfirmed": delivery.failed}


def emit(label, value):
    print(label, json.dumps(value, default=str), flush=True)


@contextmanager
def tail(binary, directory, config, env, *, drain=False):
    conf = directory / ("drain.conf" if drain else "fluent-bit.conf")
    conf.write_text(config, encoding="utf-8")
    with (directory / "fluent-bit.log").open("ab") as output:
        start = time.perf_counter()
        proc = subprocess.Popen([str(binary), "-c", str(conf)], cwd=directory,
                                stdin=subprocess.DEVNULL, stdout=output, stderr=output, env=env)
        try:
            yield psutil.Process(proc.pid), start
        finally:
            if proc.poll() is None:
                proc.terminate()  # Same termination boundary as the Windows agent.
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)


def _confirm_drained(agent, fluent, metrics, samples, saved, *, timed, observer, high,
                     expected, start, read_end, read_before, initial):
    """Keep control reports, proof queries and retries outside the four speed windows."""
    began = time.perf_counter()
    budget = confirmation_budget(high)
    deadline = began + budget
    try:
        emit("AGENT", agent.report("drained", fluent, expected=expected, audit=metrics, samples=samples,
                                   deadline_at=deadline))
        if timed:
            before = physical(metrics, deadline_at=deadline)
    except TimeoutError:
        return {"passed": False, "reason": "insufficient_coverage", "deadline_s": budget,
                "wait_s": time.perf_counter() - began, "final_confirmed": False}
    audit = metrics.confirm_telemetry(
        samples, expected=expected, start=start, read_end=read_end, initial=initial,
        read_before=read_before, began=began)
    if timed and "expected" in audit:
        def read_cards(*, deadline_at):
            agent.audit_drained(metrics, samples, expected, deadline_at=deadline_at)

        captured = observer is not None and agent.path.stat().st_size <= MAX_INITIAL_SCAN_BYTES
        result = finish_storage(metrics, saved, samples, audit, before, read_cards, require_history=captured)
        emit("STORAGE_AUDIT", result)
        audit["reason"] = result["reason"]
        audit["total_wait_s"] = result["total_wait_s"]
    return audit


def measure(binary, directory, config, env, ends, metrics, delivery, *,
            timed, dense=False, observer=None):
    if observer is None and (metrics.kafka()["high"] or metrics.counters()["records"]):
        raise RuntimeError("Source must start empty")
    boundaries = []
    samples = []
    saved = []
    peaks = {}
    next_poll = 2
    next_agent = 10
    read_end = read_before = None
    next_report = 15
    next_kafka = 5
    lag = 0
    agent = psutil.Process()
    agent.cpu_percent()
    log = directory / "fluent-bit.log"
    targets = iter(BOUNDARIES if timed else ())
    target = next(targets, None)
    with ExitStack() as stack:
        if observer:
            from windows_tail_watch import watch_tail
            watch = stack.enter_context(watch_tail(binary, directory, observer.input_id))
        fluent, start = stack.enter_context(tail(binary, directory, config, env))
        if observer:
            emit("OBSERVER_START", observer.bind(fluent, watch.receive()))
            start = observer.start
        if delivery.agent:
            delivery.agent.started(fluent)
        started = datetime.fromtimestamp(time.time() - (time.perf_counter() - start), UTC)
        fluent.cpu_percent()
        while True:
            now = time.perf_counter() - start
            if delivery.error or not fluent.is_running() or now > max(7200, len(ends) / 8):
                raise RuntimeError(delivery.error or "Tail exited or timed out")
            cursor = _file_cursor(directory)
            offset = sum(row["offset"] for row in cursor.get("files", []))
            point = {"read": bisect_right(ends, offset) if offset else None,
                     "forward": len(delivery.deliveries), "acked": len(delivery.confirmed),
                     "queue": _queue_bytes(directory), "forward_retries": delivery.repeated,
                     "failed": delivery.failed, "agent_rss": agent.memory_info().rss,
                     "fluent_rss": fluent.memory_info().rss, "agent_cpu": agent.cpu_percent(),
                     "fluent_cpu": fluent.cpu_percent()}
            if read_end is None and point["read"] == len(ends):
                read_end = time.perf_counter()
            elif read_end is None and point["read"] is not None:
                # Only API replies obtained before this known non-EOF read
                # can demonstrate progress during the stream.
                read_before = start + now
            due = target is not None and now >= target
            drained = point["acked"] == len(ends) and point["queue"] == 0
            # Keep the regular sampling period while a substantial broker backlog
            # remains. Only accelerate the last few polls near an empty queue.
            if due or (drained and lag < 1000) or (
                    (target is None or target - now > 1) and now >= next_kafka):
                if due and observer:
                    emit("PASSIVE_POINT", observer.snapshot(target))
                counts = metrics.counters()
                point.update(counts)
                samples.append(counts["telemetry"])
                kafka = metrics.kafka()
                if timed and not drained:
                    saved.append(materialized(metrics))
                lag = kafka["lag"]
                point.update({k: v for k, v in kafka.items() if k != "partitions"})
                if dense or due:
                    archive = {}
                    if dense:
                        from windows_ingest_trace import archive_counts
                        archive = archive_counts(metrics)
                    emit("OFFSETS", {"seconds": counts["ecs_at"] - start,
                                     "complete": counts["complete"], "ack": point["acked"],
                                     "lag": lag, "partitions": kafka["partitions"], **archive})
                next_kafka = now + 5
                next_poll = now + 2
                if counts["errors"] or counts["complete"] > len(ends):
                    raise RuntimeError("Unexpected normalization result")
                if due:
                    if (abs(counts["ecs_at"] - start - target) > 0.5 or point["read"] is None
                            or not isinstance(point["queue"], int)):
                        raise RuntimeError("Late or incomplete measurement boundary")
                    boundaries.append({**counts, "read": point["read"]})
                    emit("BOUNDARY", {"target": target, "seconds": counts["ecs_at"] - start,
                                      **point, **evidence(log)})
                    target = next(targets, None)
                    if len(boundaries) == 4:
                        emit("RATES", rates(boundaries))
                if drained and not kafka["lag"] and counts["complete"] == len(ends):
                    elapsed = time.perf_counter() - start
                    added = len(ends) - (len(observer.history) if observer else 0)
                    emit("DRAINED", {"seconds": elapsed, "rate": added / elapsed,
                                     "last_ack_seconds": delivery.ack_at[-1] - start,
                                     "complete_seen_seconds": counts["ecs_at"] - start, **point})
                    if observer:
                        watch.finish()
                    if delivery.agent:
                        if read_end is None or read_before is None:
                            raise RuntimeError("Missing Tail EOF evidence")
                        audit = _confirm_drained(
                            delivery.agent, fluent, metrics, samples, saved, timed=timed,
                            observer=observer, high=kafka["high"], expected=len(ends), start=start,
                            read_end=read_end, read_before=read_before, initial=len(ends) - added)
                        emit("SERVER_TELEMETRY", audit)
                    break
            elif now >= next_poll and (target is None or target - now > 1):
                samples.append(metrics.telemetry())
                next_poll = now + 2
            # A control POST establishes a new TLS connection. Keep its blocking
            # round trip away from the four independent measurement boundaries.
            if delivery.agent and now >= next_agent and (
                    target is None or start + target - time.perf_counter() > 5):
                phase = "resumed" if observer and next_agent == 10 else "reading"
                emit("AGENT", delivery.agent.report(phase, fluent, audit=metrics, samples=samples))
                next_agent = now + 10
            for key in ("queue", "agent_rss", "fluent_rss", "agent_cpu", "fluent_cpu", "lag"):
                if isinstance(point.get(key), (int, float)):
                    peaks[key] = max(peaks.get(key, 0), point[key])
            if now >= next_report:
                emit("PROGRESS", {"seconds": now, **point, **describe(delivery), **evidence(log)})
                next_report = now + (60 if now > 150 else 30)
            delay = 0.25 if target is None else min(0.25, max(0, target - (time.perf_counter() - start)))
            time.sleep(delay)
    emit("DIAGNOSTICS", {**describe(delivery), **evidence(log), "peaks": peaks,
                         "telemetry": telemetry_summary(samples)})
    if timed and (len(boundaries) != 4 or boundaries[-1]["read"] >= len(ends)
                  or boundaries[-1]["complete"] >= len(ends)):
        raise RuntimeError("Input exhausted too early. Remeasure both with a longer prefix.")
    if timed:
        telemetry = telemetry_windows(samples, started)
        emit("TELEMETRY_WINDOWS", telemetry)
        return speed_result(boundaries, start), {**telemetry, "audit_passed": audit["passed"]}
    if delivery.agent and not audit["passed"]:
        raise RuntimeError("Unconfirmed Windows pipeline telemetry")
    return {}, {}


def recover(compose, env, command, binary, spec, directory, path, ends, metrics, delivery):
    """Stop only this profile's ingest container after losing a partial result."""
    if metrics.kafka()["high"] or metrics.counters()["records"]:
        raise RuntimeError("Expected a fresh glob input")
    case = "windows-recovery"
    samples = []

    def confirm(fluent, start, count):
        emit("AGENT", delivery.agent.report("drained", fluent, expected=count,
                                            audit=metrics, samples=samples))
        audit = metrics.confirm_telemetry(samples, expected=count, start=start)
        emit("SERVER_TELEMETRY", audit)
        if not audit["passed"]:
            raise RuntimeError("Repeat or control record missing in pipeline telemetry")

    with receiver_for(spec, directory, delivery, case=case) as config, tail(
            binary, directory, config, env) as (fluent, start):
        delivery.agent.started(fluent)
        if not delivery.lost.wait(45):
            raise RuntimeError("No lost confirmation observed")
        if not 0 < delivery.lost_count < delivery.groups[0][1]:
            raise RuntimeError("Expected a multi-request group")
        try:
            command([*compose, "stop", "-t", "2", "agent-ingest"], env=env, timeout=30)
            failures = max(1, delivery.failed)
            _wait("Forward retry during outage", lambda: delivery.failed > failures, seconds=60)
            before = metrics.kafka()
            queue = _queue_bytes(directory)
            if (delivery.confirmed or not isinstance(queue, int) or queue <= 0
                    or before["high"] != delivery.lost_count or delivery.error):
                raise RuntimeError("Premature ACK, lost queue or unexpected Kafka result")
            emit("OFFLINE", {"acked": 0, "queue": queue, "accepted_part": before["high"],
                             "attempts": len(delivery.groups), "repeated_ids": delivery.repeated,
                             "cursor": _file_cursor(directory)["files"][0]["offset"]})
            emit("AGENT", delivery.agent.report("retry", fluent, expected=0,
                                                audit=metrics, samples=samples))
            samples.append(metrics.telemetry())
        finally:
            command([*compose, "start", "agent-ingest"], env=env, timeout=60)
        _wait("automatic recovery", lambda: len(delivery.confirmed) == len(ends)
              and _queue_bytes(directory) == 0, seconds=180)
        if delivery.error or delivery.repeated < 2 * delivery.groups[0][1]:
            raise RuntimeError("Forward retry did not retain the original delivery IDs")
        _wait("recovered consumer", lambda: metrics.kafka()["lag"] == 0)
        confirm(fluent, start, len(ends))
    emit("RECOVERED", {**describe(delivery), **metrics.verify(path, delivery.deliveries)})

    def cursor():
        return _file_cursor(directory)["files"][0]["offset"]

    if cursor() != ends[-1]:
        raise RuntimeError("Committed cursor is not at EOF")
    # A drain must ignore new lines. Use a copy of the exact first line
    # as a new control record at a different byte offset.
    groups = len(delivery.groups)
    with receiver_for(spec, directory, delivery, case=case, drain=True) as config, tail(
            binary, directory, config, env, drain=True) as (proc, _):
        with path.open("rb") as stream:
            first = stream.readline()
        with path.open("ab") as stream:
            stream.write(first)
            stream.flush()
            os.fsync(stream.fileno())
        for _ in range(3):
            time.sleep(0.5)
            if not proc.is_running() or _queue_bytes(directory) != 0:
                raise RuntimeError("Drain did not reach a stable empty queue")
    if len(delivery.groups) != groups or cursor() != ends[-1]:
        raise RuntimeError("Drain moved the live cursor or read new data")
    with receiver_for(spec, directory, delivery, case=case) as config, tail(
            binary, directory, config, env) as (fluent, start):
        delivery.agent.started(fluent)
        _wait("control record ACK", lambda: len(delivery.confirmed) == len(ends) + 1
              and _queue_bytes(directory) == 0, seconds=60)
        _wait("control record saved", lambda: metrics.kafka()["lag"] == 0)
        confirm(fluent, start, len(ends) + 1)
    if (len(delivery.groups) != groups + 1 or delivery.groups[-1][1] != 1
            or cursor() != ends[-1] + len(first)):
        raise RuntimeError("Unexpected group after restart")
    emit("RESTART", {"cursor": cursor(), "queue": _queue_bytes(directory),
                     **metrics.verify(path, delivery.deliveries)})


def observe_resume(binary, spec, directory, path, ends, metrics, delivery, switch, run):
    """Pause a real test source after its initial prefix, then resume the same file."""
    from windows_ingest_observer import PassiveObserver, check_controls

    case = "windows-observer"
    original = sha256(path)
    with receiver_for(spec, directory, delivery, case=case) as config, tail(
            binary, directory, config, metrics.env) as (fluent, _):
        delivery.agent.started(fluent)
        deadline = time.monotonic() + 120
        while len(delivery.confirmed) < 1200:
            if time.monotonic() > deadline or not fluent.is_running() or delivery.error:
                raise RuntimeError("Could not establish a partial file position")
            time.sleep(0.02)
    # A queued chunk may be ahead of the last ACK. Flush it without reading the suffix.
    with receiver_for(spec, directory, delivery, case=case, drain=True) as config, tail(
            binary, directory, config, metrics.env, drain=True) as (drain, _):
        _wait("queued prefix", lambda: _queue_bytes(directory) == 0, seconds=120)
        for _ in range(3):
            time.sleep(0.5)
            if not drain.is_running() or _queue_bytes(directory) != 0:
                raise RuntimeError("Unstable prefix drain")
    _wait("prefix consumer", lambda: metrics.kafka()["lag"] == 0)
    switch(paused=True)
    cursor = _file_cursor(directory)["files"][0]["offset"]
    if _queue_bytes(directory) != 0 or not 0 < cursor < ends[-1] or sha256(path) != original:
        raise RuntimeError("Test pause did not retain the drained cursor")
    emit("AGENT", delivery.agent.report("paused", expected=len(delivery.confirmed)))
    emit("PAUSED_HISTORY", delivery.agent.paused_history(len(delivery.confirmed)))
    observer = PassiveObserver(metrics, path, delivery.deliveries, cursor)
    repeats = delivery.repeated
    switch(paused=False)
    with receiver_for(spec, directory, delivery, case=case) as config:
        speed, telemetry = measure(binary, directory, config, metrics.env, ends, metrics, delivery,
                                   timed=True, observer=observer)
    if sha256(path) != original:
        raise RuntimeError("File changed during continuation")
    emit("SPEED_RESULT", {"case": case, **speed})
    emit("VERIFIED", metrics.verify(path, delivery.deliveries))
    result = observer.result(check_controls(metrics, run), telemetry,
                             delivery.deliveries, delivery.repeated - repeats)
    emit("OBSERVATION", result)
    if not telemetry["audit_passed"] or not result["passed"] or not speed["passed"]:
        raise RuntimeError("Passive observation, API telemetry or speed not confirmed")


def blocked_queue(binary, root, env, limit):
    """Same full prefix, no listening socket and no possible ACK on this loopback port."""
    directory = root / f"blocked-{limit}"
    directory.mkdir()
    path = directory / "input.jsonl"
    ends = copy_prefix(path, 60_000)
    spec = SourceSpec(str(uuid4()), "file", str(path))
    ca = directory / "ca.pem"
    shared = ensure_local_identity(directory / "receiver", ca)
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        config = render(spec, state_dir=directory, ca_file=ca, shared_key=shared,
                        receiver_port=reserved.getsockname()[1], windows=True)
        config = config.replace("Max_Chunks_Up 1", f"Max_Chunks_Up {limit}")
        points = []
        with tail(binary, directory, config, env) as (proc, start):
            for second in (1, 3, 6, 12):
                time.sleep(max(0, second - (time.perf_counter() - start)))
                offset = _file_cursor(directory)["files"][0]["offset"]
                points.append({"t": time.perf_counter() - start, "read": bisect_right(ends, offset),
                               "queue": _queue_bytes(directory), "rss": proc.memory_info().rss,
                               "cpu_seconds": sum(proc.cpu_times()[:2])})
            evidence_now = evidence(directory / "fluent-bit.log")
    emit("BLOCKED", {"limit": limit, "samples": points, **evidence_now})
    if (not evidence_now["pause_open"] or not 0 < points[-1]["read"] < len(ends)
            or any(not isinstance(p["queue"], int) or p["queue"] <= 0 for p in points)
            or points[-1]["read"] != points[-2]["read"]):
        raise RuntimeError("No sustained Tail backpressure with the receiver offline")


def run_windows_performance(compose, env, run, selector, command, *, rows=60_000):
    database = Database(env["TEST_DATABASE_URL"])
    if (database.engine.url.database != "diploma_test" or database.engine.url.host != "127.0.0.1"
            or not env["COMPOSE_PROJECT_NAME"].startswith("diploma_t21_")
            or env["COMPOSE_PROJECT_NAME"] != compose[compose.index("-p") + 1]):
        raise RuntimeError("Expected disposable managed-development profile")
    root = run / f"windows-{uuid4().hex[:6]}"
    root.mkdir()
    print(f"Test HTTPS={env['DEV_HTTPS_BIND']}, Windows Tail, archive enabled", flush=True)
    original = selector in ("windows-baseline", "windows-diagnose")
    binary = extract_fluent(root / "bin", "0.1.10" if original else "0.1.11")
    api = _Api(env)
    api.origin = "https://127.0.0.1:" + env["DEV_HTTPS_BIND"].split(":")[1]
    api.opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({}),
        urllib.request.HTTPSHandler(context=ssl.create_default_context(cafile=str(run / "ca.pem"))),
        urllib.request.HTTPCookieProcessor(api.cookies),
    )
    try:
        def ready():
            try:
                return api.request("GET", "/health/ready").get("status") == "ok"
            except (OSError, RuntimeError):
                return False

        if selector == "windows-diagnose":
            trace_publications(compose, env, run, root, command)
        _wait("API ready", ready)
        api.login(*_create_admin(command, env))
        cases = (["base", "off", "buffer", "two", "reuse"]
                 if selector == "windows-diagnose" else [selector])
        for case in cases:
            directory = root / case
            directory.mkdir()
            path = directory / "input.jsonl"
            emit("CASE", case)
            timed = selector in ("windows-baseline", "windows-final")
            dense = selector in ("windows-dense", "windows-paced", "windows-faster",
                                 "windows-load", "windows-load-peer", "windows-six",
                                 "windows-six-peer", "windows-trial")
            observe = case == "windows-observer"
            ends = copy_prefix(path, rows if timed or observe else 6000 if dense else 1200)
            with closing(State(directory / "control.db")) as state:
                recovery = case == "windows-recovery"
                spec, source, topic, switch, probe = prepare_source(
                    database, state, env, run, path, glob=recovery,
                    api=api if timed or recovery or observe or case == "windows-trial" else None)
                if probe:
                    directory = directory / "fluent" / UUID(spec.source_id).hex
                    directory.mkdir(parents=True)
                metrics = WindowsIngestMetrics(database, source, topic, env, api, compose)
                expected_parts = 6 if case.startswith("windows-six") else 3
                if len(metrics.kafka()["partitions"]) != expected_parts:
                    raise RuntimeError("Unexpected partition count")
                delivery = Delivery(state, reuse=not original or case == "reuse", lose_first=recovery)
                delivery.agent = probe
                if recovery:
                    recover(compose, env, command, binary, spec, directory, path, ends, metrics, delivery)
                    continue
                if case == "windows-observer":
                    observe_resume(binary, spec, directory, path, ends, metrics, delivery, switch, run)
                    continue
                with receiver_for(spec, directory, delivery, case=case) as config:
                    if dense:
                        from windows_ingest_trace import (
                            concurrent_source,
                            observe_server,
                            report_server,
                        )
                        peer = None
                        with ExitStack() as stack:
                            if case.endswith("-peer"):
                                other = root / "peer"
                                other.mkdir()
                                peer_path = other / "second.jsonl"
                                copy_prefix(peer_path, 1536)
                                peer_state = stack.enter_context(closing(State(other / "control.db")))
                                other_spec, other_id, other_topic, _, _ = prepare_source(
                                    database, peer_state, env, run, peer_path, glob=False)
                                peer = WindowsIngestMetrics(database, other_id, other_topic,
                                                            env, api, compose)
                                client = stack.enter_context(closing(Delivery(peer_state, reuse=True)))
                            stack.enter_context(observe_server(metrics, command))
                            if peer:
                                stack.enter_context(concurrent_source(
                                    delivery, client, peer, peer_path, other_spec.source_id))
                            measure(binary, directory, config, env, ends, metrics, delivery,
                                    timed=False, dense=True)
                        report_server(metrics, command, peer)
                    else:
                        speed, telemetry = measure(binary, directory, config, env, ends, metrics,
                                                   delivery, timed=timed)
                verified = metrics.verify(path, delivery.deliveries)
                if len(ends) == 60_000 and verified["distinct_texts"] != 55_879:
                    raise RuntimeError("Unexpected BGL text multiplicity")
                emit("VERIFIED", verified)
                emit("PROXY_CUMULATIVE", _https_summary(env, env["COMPOSE_PROJECT_NAME"]))
                if case == "windows-faster":
                    from windows_ingest_observer import check_controls
                    emit("ARCHIVE_CONTROLS", check_controls(metrics, run))
                if selector == "windows-diagnose":
                    emit("PUBLISH_MEDIANS", publication_times(compose, env, command, len(delivery.http)))
                    timing = _timing_summary(compose, env, command, [metrics.item])
                    stages = timing["sources"][metrics.item.name]["stages"]
                    if not stages:
                        raise RuntimeError("Missing consumer timing windows")
                    emit("CONSUMER_MEANS_MS", {key: value["weighted_mean_ms"]
                                               for key, value in stages.items()})
                if timed:
                    emit("SPEED_RESULT", {"case": case, **speed,
                                          "api_confirmed": "rates" in telemetry and telemetry["audit_passed"],
                                          "telemetry_consistent": telemetry["audit_passed"]})
                    if not telemetry["audit_passed"]:
                        raise RuntimeError("Unconfirmed Windows pipeline telemetry")
                    if not speed["passed"] and (case == "windows-final"
                                                or speed["reason"] != "speed_not_confirmed"):
                        raise RuntimeError(f"Windows throughput of {MIN_RATE} complete ECS/s not confirmed")
        if selector == "windows-diagnose":
            for limit in (1, 2):
                blocked_queue(binary, root, env, limit)
    finally:
        database.engine.dispose()
