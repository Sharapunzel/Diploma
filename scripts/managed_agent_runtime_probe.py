"""Exercise the installed Linux agent and control protocol on isolated Kafka.

Run only inside the disposable package-probe container. The outer profile owns
the container, state volume, topics and cleanup.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import select
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

from confluent_kafka import Consumer

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from managed_agent.fluent_config import TAIL_BUFFER_MAX_SIZE_BYTES
from managed_agent.state import State
from scripts.managed_agent_control_server import ControlTestServer
from scripts.managed_agent_forward_https_client import send_packet

BIN = Path("/opt/diploma-managed-agent/managed-agent")
FLUENT = Path("/opt/diploma-managed-agent/fluent-bit-wrapper")
STATE = Path("/probe/state/agent")
PASSWORD = Path("/probe/password")


def wait_for(predicate, *, timeout: float = 35, name: str = "condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.2)
    raise AssertionError(f"timed out waiting for {name}")


def consume(topic: str, password: str, *, seconds: float = 2) -> list[dict]:
    consumer = Consumer({
        "bootstrap.servers": "kafka:9092", "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanisms": "SCRAM-SHA-512", "sasl.username": "diploma-kafka-admin",
        "sasl.password": password, "group.id": f"task51-runtime-{uuid4().hex}",
        "auto.offset.reset": "earliest", "enable.auto.commit": False,
    })
    records: list[dict] = []
    try:
        consumer.subscribe([topic])
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            message = consumer.poll(0.2)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            headers = dict(message.headers() or [])
            records.append({"value": json.loads(message.value()),
                            "delivery_id": headers.get("delivery_id", b"").decode(),
                            "payload_too_large": headers.get(
                                "payload_too_large", b"").decode(),
                            "draft_id": headers.get("draft_id", b"").decode(),
                            "sample_run_id": headers.get("sample_run_id", b"").decode()})
    finally:
        consumer.close()
    return records


def offsets(source_id: str) -> list[tuple[str, int, int]]:
    path = STATE / "fluent" / source_id.replace("-", "") / "cursor.db"
    if not path.exists():
        return []
    with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as db:
        return db.execute("SELECT name,inode,offset FROM in_tail_files").fetchall()


def children(service: subprocess.Popen) -> dict[str, int]:
    result: dict[str, int] = {}
    for pid in descendants(service.pid):
        try:
            command = Path(f"/proc/{pid}/cmdline").read_bytes().decode(
                errors="replace")
        except OSError:
            continue
        for source_id in source_ids:
            if source_id.replace("-", "") in command:
                result[source_id] = pid
    return result


def descendants(root: int) -> list[int]:
    result: list[int] = []
    pending = [root]
    while pending:
        parent = pending.pop()
        path = Path(f"/proc/{parent}/task/{parent}/children")
        if not path.exists():
            continue
        for value in path.read_text().split():
            pid = int(value)
            pending.append(pid)
            result.append(pid)
    return result


def resource_snapshot(root: int) -> dict:
    pids = [root, *descendants(root)]
    rss_kib = 0
    cpu_ticks = 0
    for pid in pids:
        try:
            status = Path(f"/proc/{pid}/status").read_text()
            rss_kib += int(next(line.split()[1] for line in status.splitlines()
                                if line.startswith("VmRSS:")))
            stat = Path(f"/proc/{pid}/stat").read_text().split()
            cpu_ticks += int(stat[13]) + int(stat[14])
        except (OSError, StopIteration):
            continue
    return {"process_count": len(pids), "rss_mib": round(rss_kib / 1024, 2),
            "cpu_ticks": cpu_ticks}


def kill_service_tree(service: subprocess.Popen) -> None:
    for pid in reversed(descendants(service.pid)):
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    service.kill()
    service.wait(timeout=10)


def start_service(log) -> subprocess.Popen:
    process = subprocess.Popen(["setpriv", "--bounding-set=-all,+dac_read_search",
                                "--inh-caps=+dac_read_search",
                                "--ambient-caps=+dac_read_search", "--nnp",
                                str(BIN), "--state-dir", str(STATE), "run",
                                "--fluent-bin", str(FLUENT),
                                "--poll-interval", "0.25"],
                               stdin=subprocess.DEVNULL, stdout=log,
                               stderr=subprocess.STDOUT)
    wait_for(lambda: process.poll() is None, name="service start")
    return process


def assert_service_identity(service: subprocess.Popen) -> None:
    """The installed supervisor and active children use the unit's Linux rights."""
    for pid in (service.pid, *descendants(service.pid)):
        status = Path(f"/proc/{pid}/status").read_text()
        fields = dict(line.split(":", 1) for line in status.splitlines()
                      if ":" in line)
        uid = [int(value) for value in fields["Uid"].split()]
        if (uid != [0, 0, 0, 0] or
                int(fields["CapEff"].strip(), 16) != 4 or
                int(fields["CapBnd"].strip(), 16) != 4 or
                fields["NoNewPrivs"].strip() != "1"):
            raise AssertionError(f"installed service rights mismatch for PID {pid}")


def setup_installed(server: ControlTestServer) -> None:
    """Drive the installed interactive setup through a real terminal."""
    process = subprocess.Popen([
        "script", "-q", "-e", "-c", f"{BIN} --state-dir {STATE} setup", "/dev/null"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        bufsize=0)
    assert process.stdin is not None and process.stdout is not None
    code = server.state.code
    transcript = bytearray()
    pending = b""
    prompts = ((b"HTTPS-", server.url), (b"CA PEM]:", "2"),
               (b"CA PEM:", str(server.ca)),
               (b"One-time registration code:", code))
    deadline = time.monotonic() + 30
    try:
        for marker, answer in prompts:
            while marker not in pending:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or process.poll() is not None:
                    raise AssertionError("installed setup did not reach expected prompt")
                ready, _, _ = select.select([process.stdout], [], [], remaining)
                if not ready:
                    raise AssertionError("installed setup prompt timed out")
                chunk = os.read(process.stdout.fileno(), 4096)
                if not chunk:
                    raise AssertionError("installed setup ended before registration")
                transcript.extend(chunk)
                pending += chunk
            pending = pending.split(marker, 1)[1]
            process.stdin.write((answer + "\n").encode("utf-8"))
            process.stdin.flush()
        while process.poll() is None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AssertionError("installed setup did not finish")
            ready, _, _ = select.select([process.stdout], [], [], remaining)
            if ready:
                transcript.extend(os.read(process.stdout.fileno(), 4096))
        transcript.extend(process.stdout.read())
        if process.wait(timeout=2) != 0:
            raise AssertionError("installed setup failed")
        if code.encode("utf-8") in transcript:
            raise AssertionError("registration code leaked in setup output")
        state = State(STATE / "control.db")
        try:
            if state.get("registration_status") != "complete" or not state.get("agent_id"):
                raise AssertionError("installed setup did not register the agent")
        finally:
            state.close()
        print("Managed installed interactive setup=" + json.dumps({
            "registered": True, "code_in_terminal_output": False,
        }), flush=True)
    except Exception as exc:
        diagnostic = bytes(transcript).decode("utf-8", errors="replace")
        diagnostic = diagnostic.replace(code, "[redacted]")[-1500:]
        raise AssertionError(f"{exc}; setup output={diagnostic}") from exc
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)


def result(server: ControlTestServer, command: dict, *, timeout: float = 35,
           allow_failed: bool = False) -> dict:
    def done():
        with server.state.lock:
            for body in server.state.reports.values():
                if body.get("command_id") == command["command_id"] and body.get("status") in {
                        "applied", "failed"}:
                    return body
        return None

    try:
        body = wait_for(done, timeout=timeout, name=command["type"])
    except AssertionError as exc:
        with server.state.lock:
            statuses = [{"status": report.get("status"),
                         "reason": report.get("outcome", {}).get("reason"),
                         "queue_bytes": report.get("outcome", {}).get("queue_bytes")}
                        for report in server.state.reports.values()
                        if report.get("command_id") == command["command_id"]]
            still_pending = (server.state.command is not None and
                             server.state.command.get("command_id") ==
                             command["command_id"])
        log_path = STATE / "service.log"
        log_text = log_path.read_text(errors="replace") if log_path.is_file() else ""
        control_errors = [line.split("Control channel unavailable: ", 1)[1]
                          for line in log_text.splitlines()
                          if "Control channel unavailable: " in line]
        raise AssertionError(
            f"{exc}; reports={statuses[-5:]}, pending={still_pending}, "
            f"control_error_types={control_errors[-5:]}") from exc
    if body["status"] != "applied" and not allow_failed:
        raise AssertionError(f"{command['type']} failed: {body['outcome']}")
    return body


def command(server: ControlTestServer, action: str, *, source_id: str | None = None,
            settings: dict | None = None, credentials: dict | None = None,
            allow_failed: bool = False) -> dict:
    created = server.state.enqueue(action, source_id=source_id,
                                   settings=settings, credentials=credentials)
    return result(server, created, allow_failed=allow_failed)


def run(topic_a: str, topic_b: str, test_topic: str, fault_topic: str) -> None:
    global source_ids
    source_ids = [str(uuid4()), str(uuid4())]
    fault_source_id = str(uuid4())
    STATE.mkdir(parents=True, exist_ok=True, mode=0o700)
    STATE.chmod(0o700)
    password = PASSWORD.read_text(encoding="utf-8").strip()
    broker = {"bootstrap.servers": "kafka:9092",
              "security.protocol": "SASL_PLAINTEXT",
              "sasl.mechanisms": "SCRAM-SHA-512",
              "sasl.username": "diploma-kafka-admin",
              "sasl.password": password}
    with ControlTestServer(STATE / "test-server", producer_config=broker,
                           source_topics={**dict(zip(source_ids, (topic_a, topic_b),
                                                      strict=True)),
                                          fault_source_id: fault_topic},
                           test_topic=test_topic) as server:
        setup_installed(server)
        input_dir = STATE.parent / "input"
        input_dir.mkdir(mode=0o755)
        private_dir = input_dir / "closed"
        private_dir.mkdir(mode=0o700)
        files = [private_dir / "source-a.log", input_dir / "source-b.log"]
        for letter, file in zip("ab", files, strict=True):
            count = 50 if letter == "a" else 25
            file.write_text("".join(f"{letter}-{i:03d}\n" for i in range(count)),
                            encoding="utf-8")
            file.chmod(0o600 if letter == "a" else 0o644)
        os.chown(private_dir, 65534, 65534)
        os.chown(files[0], 65534, 65534)
        private_dir.chmod(0o700)
        if (private_dir.stat().st_mode & 0o777 != 0o700 or
                files[0].stat().st_mode & 0o777 != 0o600 or
                files[0].stat().st_uid != 65534):
            raise AssertionError("synthetic source is not protected")
        ordinary_user = subprocess.run([
            "setpriv", "--reuid=10001", "--regid=10001", "--clear-groups",
            "sh", "-c", 'test -r "$1"', "sh", str(files[0])], check=False)
        if ordinary_user.returncode == 0:
            raise AssertionError("ordinary user can read protected source")
        extra = input_dir / "source-b-extra.log"
        extra.write_text("".join(f"b-extra-{i:03d}\n" for i in range(25)),
                         encoding="utf-8")
        extra.chmod(0o644)
        log_path = STATE / "service.log"
        with log_path.open("ab") as log:
            service = start_service(log)
            try:
                for index, (source_id, file) in enumerate(zip(
                        source_ids, files, strict=True)):
                    kind = "file" if index == 0 else "glob"
                    selector = str(file) if index == 0 else str(
                        file.with_name("source-b*.log"))
                    command(server, "prepare_source", source_id=source_id,
                            settings={"kind": kind, "selector": selector})
                    delivery_started = time.monotonic()
                    delivery_before = resource_snapshot(service.pid)
                    command(server, "activate_source", source_id=source_id)
                    if index == 0:
                        wait_for(lambda: len(children(service)) == 1,
                                 name="one Fluent Bit child")
                        wait_for(lambda: len(consume(topic_a, password,
                                                     seconds=0.8)) >= 50,
                                 name="source A delivery before source B")
                        delivery_after = resource_snapshot(service.pid)
                        delivery_seconds = time.monotonic() - delivery_started
                        print("Managed installed HTTPS delivery one source=" + json.dumps({
                            "records": 50, "elapsed_s": round(delivery_seconds, 3),
                            "records_per_s": round(50 / delivery_seconds, 2),
                            "rss_mib_observed_max": max(delivery_before["rss_mib"],
                                                        delivery_after["rss_mib"]),
                            "cpu_core_percent": round(100 *
                                (delivery_after["cpu_ticks"] -
                                 delivery_before["cpu_ticks"]) /
                                os.sysconf("SC_CLK_TCK") / delivery_seconds, 2),
                        }), flush=True)
                        single_before = resource_snapshot(service.pid)
                        time.sleep(1)
                        single_after = resource_snapshot(service.pid)
                        print("Managed installed resources one source=" + json.dumps({
                            "process_count": single_after["process_count"],
                            "rss_mib": single_after["rss_mib"],
                            "cpu_core_percent_one_second": round(
                                100 * (single_after["cpu_ticks"] -
                                       single_before["cpu_ticks"]) /
                                os.sysconf("SC_CLK_TCK"), 2),
                            "queue_bytes": sum(path.stat().st_size
                                               for path in (STATE / "fluent").rglob("*.flb")),
                        }), flush=True)
                wait_for(lambda: len(children(service)) == 2, name="two Fluent Bit children")
                assert_service_identity(service)
                print("Managed installed protected source=" + json.dumps({
                    "parent_mode": "0700", "file_mode": "0600", "owner_uid": 65534,
                    "ordinary_user_readable": False, "service_uid": 0,
                    "service_and_children_cap_eff": "0x4",
                    "service_and_children_no_new_privileges": True,
                    "tail_delivered": True,
                }), flush=True)
                first_pids = children(service)
                wait_for(lambda: len(consume(topic_a, password, seconds=0.8)) >= 50,
                         name="source A delivery")
                wait_for(lambda: len(consume(topic_b, password, seconds=0.8)) >= 50,
                         name="source B delivery")
                delivery_after = resource_snapshot(service.pid)
                delivery_seconds = time.monotonic() - delivery_started
                print("Managed installed HTTPS delivery two sources=" + json.dumps({
                    "records": 50, "elapsed_s": round(delivery_seconds, 3),
                    "records_per_s": round(50 / delivery_seconds, 2),
                    "rss_mib_observed_max": max(delivery_before["rss_mib"],
                                                delivery_after["rss_mib"]),
                    "cpu_core_percent": round(100 *
                        (delivery_after["cpu_ticks"] - delivery_before["cpu_ticks"]) /
                        os.sysconf("SC_CLK_TCK") / delivery_seconds, 2),
                }), flush=True)
                resources_before = resource_snapshot(service.pid)
                time.sleep(1)
                resources_after = resource_snapshot(service.pid)
                print("Managed installed resources=" + json.dumps({
                    "process_count": resources_after["process_count"],
                    "rss_mib": resources_after["rss_mib"],
                    "cpu_core_percent_one_second": round(
                        100 * (resources_after["cpu_ticks"] -
                               resources_before["cpu_ticks"]) /
                        os.sysconf("SC_CLK_TCK"), 2),
                    "queue_bytes": sum(path.stat().st_size
                                       for path in (STATE / "fluent").rglob("*.flb")),
                }), flush=True)
                before_sample = offsets(source_ids[0])
                sample_cmd = server.state.enqueue("sample_source", source_id=source_ids[0])
                sample_cmd["draft_id"] = str(uuid4())
                sample_cmd["sample_run_id"] = str(uuid4())
                sample = result(server, sample_cmd)
                after_sample = offsets(source_ids[0])
                if before_sample != after_sample or sample["outcome"]["count"] != 50:
                    raise AssertionError("sample changed work cursor or record count")
                samples = consume(test_topic, password, seconds=1.5)
                if len(samples) != 50 or any(
                        item["draft_id"] != sample_cmd["draft_id"] or
                        item["sample_run_id"] != sample_cmd["sample_run_id"]
                        for item in samples):
                    raise AssertionError("sample tags or test topic mismatch")
                stopped = command(server, "stop_source", source_id=source_ids[0])
                if stopped["outcome"]["queue_bytes"] != 0:
                    raise AssertionError("stop acknowledged nonempty queue")
                stable_b = children(service).get(source_ids[1])
                if stable_b != first_pids[source_ids[1]]:
                    raise AssertionError("stopping A restarted B")
                with files[0].open("a", encoding="utf-8") as handle:
                    handle.write("a-after-stop\n")
                with files[1].open("a", encoding="utf-8") as handle:
                    handle.write("b-after-stop\n")
                wait_for(lambda: len(consume(topic_b, password, seconds=0.8)) >= 51,
                         name="B continues after A stop")
                if len(consume(topic_a, password, seconds=1)) != 50:
                    raise AssertionError("paused A continued reading")
                command(server, "resume_source", source_id=source_ids[0])
                wait_for(lambda: len(consume(topic_a, password, seconds=0.8)) >= 51,
                         name="A resumes")
                kill_service_tree(service)
                service = start_service(log)
                wait_for(lambda: len(children(service)) == 2,
                         name="children after abrupt service restart")
                with files[0].open("a", encoding="utf-8") as handle:
                    handle.write("a-after-restart\n")
                with files[1].open("a", encoding="utf-8") as handle:
                    handle.write("b-after-restart\n")
                wait_for(lambda: len(consume(topic_a, password, seconds=0.8)) >= 52,
                         name="A after restart")
                wait_for(lambda: len(consume(topic_b, password, seconds=0.8)) >= 52,
                         name="B after restart")
                rotated = files[0].with_name("source-a.log.1")
                files[0].rename(rotated)
                files[0].write_text("a-after-rotation\n", encoding="utf-8")
                files[0].chmod(0o600)
                os.chown(files[0], 65534, 65534)
                next_glob_file = input_dir / "source-b-more.log"
                next_glob_file.write_text("b-new-match\n", encoding="utf-8")
                next_glob_file.chmod(0o644)
                wait_for(lambda: len(consume(topic_a, password, seconds=0.8)) >= 53,
                         name="A after file rotation")
                wait_for(lambda: len(consume(topic_b, password, seconds=0.8)) >= 53,
                         name="B after new glob match")
                command(server, "stop_all_sources")
                if children(service):
                    raise AssertionError("stop_all left Fluent Bit child")
                check_state = State(STATE / "control.db")
                try:
                    if not (STATE / "ingest.secret").is_file():
                        raise AssertionError("HTTPS ingest secret disappeared")
                finally:
                    check_state.close()
                new_ingest_secret = secrets.token_urlsafe(40)
                with server.state.lock:
                    server.state.ingest_secret = new_ingest_secret
                replaced = command(server, "replace_credentials",
                                   credentials={"ingest_secret": new_ingest_secret})
                if replaced["outcome"]["status"] != "applied":
                    raise AssertionError("valid HTTPS credential replacement failed")
                unsafe = {"kafka": "not-permitted"}
                rejected = command(server, "replace_credentials", credentials=unsafe,
                                   allow_failed=True)
                if (rejected["outcome"]["status"] != "failed" or
                        (STATE / "ingest.secret").read_text(encoding="utf-8") !=
                        new_ingest_secret):
                    raise AssertionError("invalid HTTPS credential replacement changed state")
                if STATE.stat().st_mode & 0o777 != 0o700:
                    raise AssertionError("secret rotation changed protected state mode")
                # Exercise the actual Secure Forward ACK boundary on source A.
                resumed = command(server, "resume_source", source_id=source_ids[0],
                                  allow_failed=True)
                if resumed["outcome"]["status"] != "applied":
                    config = (STATE / "fluent" / source_ids[0].replace("-", "") /
                              "fluent-bit.conf")
                    permissions = []
                    for path in (STATE, STATE / "fluent", config.parent, config):
                        info = path.stat()
                        permissions.append((path.name, oct(info.st_mode & 0o777),
                                            info.st_uid, info.st_gid))
                    readable = os.access(config, os.R_OK)
                    raise AssertionError(f"resume failed: {resumed['outcome']}; "
                                         f"permissions={permissions}; readable={readable}")
                fault_tag = "managed." + source_ids[0].replace("-", "")
                records = [{"delivery_id": str(uuid4()), "log": f"fault-{i:03d}"}
                           for i in range(50)]
                record_ids = {record["delivery_id"] for record in records}
                def delivered_fault_ids() -> list[str]:
                    return [message["delivery_id"] for message in
                            consume(topic_a, password, seconds=0.8)
                            if message["delivery_id"] in record_ids]
                forward_ca = STATE / "fluent" / "receiver-ca.pem"
                shared_key = (STATE / "receiver" / "shared.key").read_text().strip()
                with server.state.lock:
                    server.state.ingest_mode = "partial10"
                if send_packet(forward_ca, shared_key, fault_tag, records):
                    raise AssertionError("Forward ACK after partial Kafka delivery")
                wait_for(lambda: len(delivered_fault_ids()) == 10,
                         name="partial Kafka delivery")
                with server.state.lock:
                    server.state.ingest_mode = "lost_response"
                if send_packet(forward_ca, shared_key, fault_tag, records):
                    raise AssertionError("Forward ACK after lost HTTPS response")
                wait_for(lambda: len(delivered_fault_ids()) == 60,
                         name="Kafka delivery with lost HTTPS response")
                kill_service_tree(service)
                service = start_service(log)
                wait_for(lambda: source_ids[0] in children(service),
                         name="source A after HTTPS fault restart")
                def receiver_listening() -> bool:
                    with socket.socket() as probe:
                        probe.settimeout(0.2)
                        return probe.connect_ex(("127.0.0.1", 24224)) == 0
                wait_for(receiver_listening, name="Forward receiver after restart")
                if not send_packet(forward_ca, shared_key, fault_tag, records):
                    raise AssertionError("Forward ACK missing after successful Kafka retry")
                fault_ids = delivered_fault_ids()
                if (len(fault_ids) != 110 or len(set(fault_ids)) != 50
                        or any(fault_ids.count(item["delivery_id"]) !=
                               (2 if index < 10 else 1) + 1
                               for index, item in enumerate(records))):
                    raise AssertionError("HTTPS retry duplicate accounting mismatch")
                print("Managed installed HTTPS faults=" + json.dumps({
                    "partial_confirmed": 10, "unknown_ack_confirmed": 50,
                    "retry_confirmed": 50, "physical_records": len(fault_ids),
                    "unique_delivery_ids": len(set(fault_ids)),
                    "physical_duplicates": len(fault_ids) - len(set(fault_ids)),
                    "forward_ack_partial": False, "forward_ack_unknown": False,
                    "forward_ack_retry": True,
                }), flush=True)
                # The data endpoint now rejects the next Tail packet
                # persistently. Only an explicit resume after repair may read
                # the lines appended while faulted.
                with server.state.lock:
                    accepted_secret = server.state.ingest_secret
                    server.state.ingest_secret = secrets.token_urlsafe(40)
                with files[0].open("a", encoding="utf-8") as handle:
                    handle.write("a-permanent-401\n")

                def rejected_id() -> str | None:
                    with server.state.lock:
                        for rejected_source, ids in server.state.rejected_attempts:
                            if rejected_source == source_ids[0] and ids:
                                return ids[0]
                    return None

                denied_id = wait_for(rejected_id, name="Tail HTTPS 401")

                def faulted_and_stopped() -> bool:
                    state = State(STATE / "control.db")
                    try:
                        row = state.source(source_ids[0])
                        return bool(row and row[1] == "faulted" and
                                    source_ids[0] not in children(service))
                    finally:
                        state.close()

                wait_for(faulted_and_stopped, name="Tail child stopped on HTTPS 401")
                cursor_at_fault = offsets(source_ids[0])
                queue_storage = (STATE / "fluent" / source_ids[0].replace("-", "") /
                                 "storage")
                queued_at_fault = sum(path.stat().st_size for path in
                                      queue_storage.rglob("*.flb"))
                if queued_at_fault <= 0 or not cursor_at_fault:
                    raise AssertionError("401 stopped Tail without a retained chunk and cursor")
                with files[0].open("a", encoding="utf-8") as handle:
                    handle.write("a-while-faulted\n")
                time.sleep(1)
                if offsets(source_ids[0]) != cursor_at_fault or source_ids[0] in children(service):
                    raise AssertionError("faulted Tail kept reading the source")
                kill_service_tree(service)
                service = start_service(log)
                wait_for(receiver_listening, name="Forward receiver after queued restart")
                wait_for(faulted_and_stopped,
                         name="faulted Tail remains stopped after queued restart")
                queued_after_restart = sum(path.stat().st_size for path in
                                           queue_storage.rglob("*.flb"))
                if queued_after_restart <= 0 or offsets(source_ids[0]) != cursor_at_fault:
                    raise AssertionError("queued restart lost the chunk or moved the Tail cursor")
                with server.state.lock:
                    server.state.ingest_secret = accepted_secret
                command(server, "resume_source", source_id=source_ids[0])

                def resumed_lines() -> list[dict]:
                    return [item for item in consume(topic_a, password, seconds=0.8)
                            if item["value"]["log"] in
                            {"a-permanent-401", "a-while-faulted"}]

                resumed = wait_for(lambda: (rows if len(rows := resumed_lines()) >= 2 else False),
                                   name="Tail resume after repaired 401")
                if (len(resumed) != 2 or
                        {item["value"]["log"] for item in resumed} !=
                        {"a-permanent-401", "a-while-faulted"} or
                        next(item["delivery_id"] for item in resumed
                             if item["value"]["log"] == "a-permanent-401") != denied_id):
                    raise AssertionError("401 resume changed ID, lost or duplicated lines")
                print("Managed installed permanent rejection=" + json.dumps({
                    "http_status": 401, "child_stopped": True,
                    "queue_bytes_at_fault": queued_at_fault,
                    "queue_bytes_after_restart": queued_after_restart,
                    "cursor_stable_while_faulted": True,
                    "cursor_preserved_after_restart": True,
                    "resume_preserved_delivery_id": True,
                    "resume_preserved_delivery_id_after_restart": True,
                    "resumed_lines": len(resumed),
                }), flush=True)
                # The read Tail line is over the HTTPS record limit but still
                # under the physical Tail buffer. A lost HTTP response must
                # retry the bounded marker with the same delivery_id.
                with server.state.lock:
                    server.state.ingest_mode = "lost_response"
                with files[0].open("a", encoding="utf-8") as handle:
                    handle.write("Ж" * (1024 * 1024 // 2 + 1) + "\n")

                def marker_delivery() -> list[dict] | None:
                    rows = [item for item in consume(topic_a, password, seconds=0.8)
                            if item["payload_too_large"] == "true"]
                    return rows if len(rows) >= 2 else None

                markers = wait_for(marker_delivery, name="HTTPS oversized marker retry")
                marker_ids = {item["delivery_id"] for item in markers}
                if (len(marker_ids) != 1 or any(item["value"].get("log") != ""
                                             for item in markers)):
                    raise AssertionError("oversized HTTPS marker changed ID or leaked raw log")
                marker_id = next(iter(marker_ids))
                with server.state.lock:
                    attempts = sum(marker_id in batch for batch in
                                   server.state.ingest_attempts)
                if attempts < 2:
                    raise AssertionError("oversized marker did not retry after lost response")
                print("Managed installed HTTPS oversized marker=" + json.dumps({
                    "utf8_bytes": 1024 * 1024 + 2,
                    "physical_kafka_records": len(markers),
                    "unique_delivery_ids": len(marker_ids),
                    "https_attempts_at_least": attempts,
                    "raw_log_in_kafka": False,
                }), flush=True)
                # Tail skips physical lines beyond its finite buffer. Its
                # source warning must survive both ordinary and crash restarts.
                overflow_id = str(uuid4())
                overflow_file = input_dir / "physical-overflow.log"
                oversized = "Ж" * (TAIL_BUFFER_MAX_SIZE_BYTES // 2 + 1)
                overflow_text = ("overflow-before\n" + oversized +
                                 "\noverflow-between\n" + oversized +
                                 "\noverflow-after\n")
                overflow_file.write_text(overflow_text, encoding="utf-8")
                overflow_file.chmod(0o644)
                with server.state.lock:
                    server.state.source_topics[overflow_id] = topic_a
                command(server, "prepare_source", source_id=overflow_id,
                        settings={"kind": "file", "selector": str(overflow_file)})
                command(server, "activate_source", source_id=overflow_id)
                source_ids.append(overflow_id)

                def overflow_warned() -> bool:
                    current = State(STATE / "control.db")
                    try:
                        row = current.source(overflow_id)
                        return bool(row and row[1] == "active" and
                                    current.get(f"tail_skip_warning:{overflow_id}") and
                                    overflow_id in children(service))
                    finally:
                        current.close()

                wait_for(overflow_warned, name="installed physical Tail warning")
                diagnostic = (STATE / "fluent" / overflow_id.replace("-", "") /
                              "fluent-bit.log").read_text(errors="replace")
                if ("have long lines. Skipping long lines." not in diagnostic or
                        overflow_file.read_text(encoding="utf-8") != overflow_text):
                    raise AssertionError("physical Tail overflow was hidden or changed input")

                def overflow_delivered() -> list[dict] | None:
                    rows = [item for item in consume(topic_a, password, seconds=0.8)
                            if item["value"].get("log", "").startswith("overflow-")]
                    return rows if len(rows) >= 3 else None

                overflow_rows = wait_for(overflow_delivered,
                                         name="post-skip HTTPS Kafka delivery")
                if ([item["value"]["log"] for item in overflow_rows] !=
                        ["overflow-before", "overflow-between", "overflow-after"] or
                        len({item["delivery_id"] for item in overflow_rows}) != 3):
                    raise AssertionError("Tail skip lost or duplicated adjacent records")
                # The earlier stop_all_sources scenario intentionally paused B.
                command(server, "resume_source", source_id=source_ids[1])
                with files[1].open("a", encoding="utf-8") as handle:
                    handle.write("b-neighbor-after-skip\n")
                wait_for(lambda: any(item["value"].get("log") == "b-neighbor-after-skip"
                                     for item in consume(topic_b, password, seconds=0.8)),
                         name="neighbor source after Tail skip")

                def warning_report_after(sequence: int) -> bool:
                    with server.state.lock:
                        reports = list(server.state.reports.items())
                    return any(seq > sequence and any(
                        row.get("source_id") == overflow_id and row.get("tail_warning")
                        for row in body.get("observations", {}).get("sources", []))
                        for seq, body in reports)

                wait_for(lambda: warning_report_after(0),
                         name="durable Tail warning in HTTPS report")
                with server.state.lock:
                    before_normal = max(server.state.reports, default=0)
                service.terminate()
                service.wait(timeout=10)
                service = start_service(log)
                wait_for(lambda: warning_report_after(before_normal),
                         name="Tail warning after ordinary restart")
                with server.state.lock:
                    before_crash = max(server.state.reports, default=0)
                kill_service_tree(service)
                service = start_service(log)
                wait_for(lambda: warning_report_after(before_crash),
                         name="Tail warning after crash restart")
                if not overflow_warned():
                    raise AssertionError("Tail warning or active source lost after restart")
                print("Managed installed physical Tail skip=" + json.dumps({
                    "buffer_max_size": TAIL_BUFFER_MAX_SIZE_BYTES,
                    "skipped_lines_in_fixture": 2, "source_active": True,
                    "adjacent_confirmed_kafka": len(overflow_rows),
                    "neighbor_confirmed_kafka": True,
                    "durable_warning_after_normal_restart": True,
                    "durable_warning_after_crash_restart": True,
                    "diagnostic": True, "source_file_retained": True,
                }), flush=True)
                command(server, "stop_source", source_id=source_ids[0])
                command(server, "remove_source", source_id=source_ids[0])
                denied_glob = command(server, "prepare_source", source_id=str(uuid4()),
                                      settings={"kind": "glob",
                                                "selector": "relative-*.log"},
                                      allow_failed=True)
                if denied_glob["outcome"]["status"] != "failed":
                    raise AssertionError("relative glob selector was accepted")
                state = State(STATE / "control.db")
                try:
                    if state.source(source_ids[0]) is not None:
                        raise AssertionError("removed source still in control state")
                    agent_id = state.get("agent_id")
                    revision = state.get("revision")
                finally:
                    state.close()
                output = log_path.read_text(errors="replace")
                if password in output or new_ingest_secret in output:
                    raise AssertionError("test secret leaked in service output")
                print("Managed installed runtime=" + json.dumps({
                    "two_sources": True, "second_source_pid_stable_on_first_stop":
                    stable_b == first_pids[source_ids[1]],
                    "sample_records": len(samples), "sample_kept_cursor":
                    before_sample == after_sample,
                    "stop_queue_bytes": stopped["outcome"]["queue_bytes"],
                    "source_a_records": len(consume(topic_a, password, seconds=1)),
                    "source_b_records": len(consume(topic_b, password, seconds=1)),
                    "restart_preserved_agent_id": agent_id == server.state.agent_id,
                    "revision": revision, "secret_in_output": False,
                }), flush=True)
            finally:
                if service.poll() is None:
                    service.terminate()
                    try:
                        service.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        service.kill()
                        service.wait(timeout=5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic-a", required=True)
    parser.add_argument("--topic-b", required=True)
    parser.add_argument("--test-topic", required=True)
    parser.add_argument("--fault-topic", required=True)
    args = parser.parse_args()
    run(args.topic_a, args.topic_b, args.test_topic, args.fault_topic)
