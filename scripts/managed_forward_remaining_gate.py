"""Remaining TASK-51 Forward gate: crash, two inputs, stock pause and resources.

Run only through the isolated kafka-integration profile. No product package is
built here, and all test data and Docker resources belong to the profile run.
"""

from __future__ import annotations

import json
import secrets
import shutil
import subprocess
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

from confluent_kafka.admin import AdminClient, NewTopic
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from managed_agent_prototype import (IMAGE, invoke, kafka_options, make_volume,
                                     queue_bytes, received_ids, remove_fluent,
                                     remove_volume, start_fluent, state_query,
                                     tail_offset, write_lines)
from managed_agent_prototype import config_for as direct_config_for
from managed_forward_prototype import (broker_records, config_for, receiver_packets,
                                       remove_receiver, start_receiver, wait_packets)


CHUNKS_UP = 1
FLUSH_SECONDS = "0.1"


def topic(admin: AdminClient, project: str, suffix: str) -> str:
    name = f"{suffix}-{project.replace('_', '-')[:32]}"
    admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])[name].result(20)
    return name


def kill_owned(env: dict[str, str], project: str, name: str) -> int:
    rows = invoke(["docker", "ps", "-a", "--filter", f"name=^/{name}$",
                   "--format", "{{.Names}}"], env, capture=True)
    if rows != name or not name.startswith(project + "-"):
        raise RuntimeError("Refusing to kill non-owned prototype container")
    label = invoke(["docker", "inspect", "--format",
                    "{{index .Config.Labels \"diploma.prototype.project\"}}", name],
                   env, capture=True)
    if label != project:
        raise RuntimeError("Prototype container ownership label mismatch")
    invoke(["docker", "kill", "--signal", "KILL", name], env, capture=True)
    code = int(invoke(["docker", "inspect", "--format", "{{.State.ExitCode}}", name],
                      env, capture=True))
    invoke(["docker", "rm", name], env, capture=True)
    return code


def count_log_lines(env: dict[str, str], name: str, token: str) -> int:
    result = subprocess.run(["docker", "logs", name], env=env, text=True,
                            capture_output=True, check=False, timeout=20)
    if result.returncode:
        raise RuntimeError("Prototype logs unavailable")
    return (result.stdout + result.stderr).count(token)


def stats(env: dict[str, str], names: list[str]) -> dict[str, str]:
    values: dict[str, str] = {}
    for name in names:
        values[name] = invoke(["docker", "stats", "--no-stream", "--format",
                               "{{.MemUsage}} | {{.CPUPerc}} | {{.BlockIO}}", name],
                              env, capture=True, timeout=30)
    return values


def wait_broker_count(env: dict[str, str], topic_name: str, expected: int,
                      seconds: float = 65) -> list[dict]:
    deadline = time.monotonic() + seconds
    records: list[dict] = []
    while time.monotonic() < deadline:
        records = broker_records(env, topic_name, seconds=1)
        if len(records) >= expected:
            break
    return records


def crash_case(compose: list[str], env: dict[str, str], project: str,
               run: Path, topic_name: str) -> dict:
    directory = run / "forward-crash"
    directory.mkdir()
    receiver_directory = run / "forward-crash-receiver"
    receiver_directory.mkdir()
    shared_key = secure_material(receiver_directory)
    shutil.copyfile(receiver_directory / "receiver-ca.pem", directory / "receiver-ca.pem")
    write_lines(directory / "input.log", "c", 0, 50)
    config_for(directory, chunks=CHUNKS_UP, tag="forward.crash",
               flush_seconds=FLUSH_SECONDS, shared_key=shared_key)
    fluent = f"{project}-crash-fluent"
    receiver = f"{project}-crash-receiver"
    volume = f"{project}_crash_state"
    broker_stopped = False
    try:
        make_volume(env, project, volume)
        invoke([*compose, "stop", "kafka"], env, capture=True, timeout=60)
        broker_stopped = True
        start_receiver(env, project, receiver_directory, receiver, topic_name, "normal",
                       secure=True)
        start_fluent(env, project, directory, volume, fluent)
        failed = wait_packets(env, receiver, 1, seconds=30)
        valid = [packet for packet in failed if "ids" in packet]
        if not valid or valid[0]["acked"] or valid[0]["delivered"]:
            raise RuntimeError("Crash setup did not retain an unacknowledged Kafka failure")
        queue_before = queue_bytes(env, volume)
        offset_before = tail_offset(env, volume)
        fluent_exit = kill_owned(env, project, fluent)
        receiver_exit = kill_owned(env, project, receiver)
        queue_after = queue_bytes(env, volume)
        invoke([*compose, "up", "-d", "--wait", "kafka"], env, capture=True, timeout=120)
        broker_stopped = False
        time.sleep(3)
        start_receiver(env, project, receiver_directory, receiver, topic_name, "normal",
                       secure=True)
        start_fluent(env, project, directory, volume, fluent)
        recovered = wait_packets(env, receiver, 1, seconds=35)
        valid_recovered = [packet for packet in recovered if "ids" in packet]
        records = wait_broker_count(env, topic_name, 50)
        stop = remove_fluent(env, fluent)
        return {"input_count": 50, "failed_callbacks": valid[0]["failed"],
                "ack_before_crash": valid[0]["acked"],
                "queue_before_kill_bytes": queue_before,
                "queue_after_kill_bytes": queue_after,
                "offset_before_kill": offset_before,
                "fluent_kill_exit": fluent_exit, "receiver_kill_exit": receiver_exit,
                "ids_preserved": bool(valid_recovered and valid[0]["ids"] == valid_recovered[0]["ids"]),
                "ack_after_restart": bool(valid_recovered and valid_recovered[0]["acked"]),
                "broker_count": len(records),
                "unique_ids": len({record["delivery_id"] for record in records}),
                "queue_after_recovery_bytes": queue_bytes(env, volume),
                "normal_stop": stop}
    finally:
        remove_fluent(env, fluent)
        remove_receiver(env, receiver)
        if broker_stopped:
            invoke([*compose, "up", "-d", "--wait", "kafka"],
                   env, capture=True, timeout=120)
        remove_volume(env, project, volume)


def dual_pause_case(compose: list[str], env: dict[str, str], project: str,
                    run: Path, topic_a: str, topic_b: str) -> dict:
    directory_a = run / "forward-source-a"
    directory_b = run / "forward-source-b"
    directory_a.mkdir()
    directory_b.mkdir()
    shared_key = secure_material(run)
    for directory in (directory_a, directory_b):
        shutil.copyfile(run / "receiver-ca.pem", directory / "receiver-ca.pem")
    write_lines(directory_a / "input.log", "a", 0, 2000, width=500)
    write_lines(directory_b / "input.log", "b", 0, 30, width=500)
    config_for(directory_a, chunks=CHUNKS_UP, tag="forward.a",
               flush_seconds=FLUSH_SECONDS, shared_key=shared_key)
    config_for(directory_b, chunks=CHUNKS_UP, tag="forward.b",
               flush_seconds=FLUSH_SECONDS, shared_key=shared_key)
    fluent_a = f"{project}-source-a"
    fluent_b = f"{project}-source-b"
    receiver = f"{project}-dual-receiver"
    volume_a = f"{project}_source_a_state"
    volume_b = f"{project}_source_b_state"
    broker_stopped = False
    try:
        make_volume(env, project, volume_a)
        make_volume(env, project, volume_b)
        invoke([*compose, "stop", "kafka"], env, capture=True, timeout=60)
        broker_stopped = True
        start_receiver(env, project, run, receiver, None, "normal",
                       {"forward.a": topic_a, "forward.b": topic_b}, secure=True)
        start_fluent(env, project, directory_a, volume_a, fluent_a)
        start_fluent(env, project, directory_b, volume_b, fluent_b)
        time.sleep(12)
        paused_a = {"input_bytes": (directory_a / "input.log").stat().st_size,
                    "offset": tail_offset(env, volume_a),
                    "queue_bytes": queue_bytes(env, volume_a),
                    "pause_logs": count_log_lines(env, fluent_a, "paused")}
        paused_b = {"input_bytes": (directory_b / "input.log").stat().st_size,
                    "offset": tail_offset(env, volume_b),
                    "queue_bytes": queue_bytes(env, volume_b)}
        outage_stats = stats(env, [fluent_a, fluent_b, receiver])
        invoke([*compose, "up", "-d", "--wait", "kafka"], env, capture=True, timeout=120)
        broker_stopped = False
        records_a = wait_broker_count(env, topic_a, 2000, seconds=110)
        records_b = wait_broker_count(env, topic_b, 30, seconds=30)
        recovered_stats = stats(env, [fluent_a, fluent_b, receiver])
        receiver_id = invoke(["docker", "inspect", "--format", "{{.Id}}", receiver],
                             env, capture=True)
        b_id = invoke(["docker", "inspect", "--format", "{{.Id}}", fluent_b],
                      env, capture=True)
        stop_a = remove_fluent(env, fluent_a)
        write_lines(directory_b / "input.log", "b", 30, 10, width=500)
        after_b = wait_broker_count(env, topic_b, 40, seconds=35)
        b_unchanged = b_id == invoke(["docker", "inspect", "--format", "{{.Id}}", fluent_b],
                                    env, capture=True)
        receiver_unchanged = receiver_id == invoke(
            ["docker", "inspect", "--format", "{{.Id}}", receiver], env, capture=True)
        time.sleep(3)
        start_fluent(env, project, directory_a, volume_a, fluent_a)
        write_lines(directory_a / "input.log", "a", 2000, 10, width=500)
        after_a = wait_broker_count(env, topic_a, 2010, seconds=35)
        stop_a_again = remove_fluent(env, fluent_a)
        stop_b = remove_fluent(env, fluent_b)
        counts_a = Counter(record["value"]["log"].split(" ", 1)[0] for record in after_a)
        counts_b = Counter(record["value"]["log"].split(" ", 1)[0] for record in after_b)
        return {"configured_max_chunks_up_per_process": CHUNKS_UP,
                "storage_total_limit_size": None,
                "paused_a": paused_a, "paused_b": paused_b,
                "outage_stats": outage_stats, "recovered_stats": recovered_stats,
                "a_count_after_recovery": len(records_a),
                "b_count_after_recovery": len(records_b),
                "a_count_after_independent_restart": len(after_a),
                "b_count_after_a_stop": len(after_b),
                "a_unique_source_lines": len(counts_a),
                "b_unique_source_lines": len(counts_b),
                "a_missing_oldest": [f"a{i:05d}" for i in range(10) if f"a{i:05d}" not in counts_a],
                "b_missing_oldest": [f"b{i:05d}" for i in range(10) if f"b{i:05d}" not in counts_b],
                "b_process_unchanged_during_a_stop": b_unchanged,
                "receiver_unchanged_during_a_stop": receiver_unchanged,
                "a_offset_after_recovery": tail_offset(env, volume_a),
                "b_offset_after_recovery": tail_offset(env, volume_b),
                "a_queue_after_recovery_bytes": queue_bytes(env, volume_a),
                "b_queue_after_recovery_bytes": queue_bytes(env, volume_b),
                "stops": [stop_a, stop_a_again, stop_b]}
    finally:
        remove_fluent(env, fluent_a)
        remove_fluent(env, fluent_b)
        remove_receiver(env, receiver)
        if broker_stopped:
            invoke([*compose, "up", "-d", "--wait", "kafka"],
                   env, capture=True, timeout=120)
        remove_volume(env, project, volume_a)
        remove_volume(env, project, volume_b)


def speed_case(env: dict[str, str], project: str, run: Path,
               forward_topic: str, direct_topic: str) -> dict:
    receiver = f"{project}-speed-receiver"
    result: dict[str, dict] = {}
    volumes: list[str] = []
    try:
        for mode, topic_name in (("forward", forward_topic), ("direct", direct_topic)):
            directory = run / f"speed-{mode}"
            directory.mkdir()
            write_lines(directory / "input.log", "s", 0, 2000, width=500)
            fluent = f"{project}-speed-{mode}"
            volume = f"{project}_speed_{mode}_state"
            make_volume(env, project, volume)
            volumes.append(volume)
            if mode == "forward":
                receiver_directory = run / "speed-forward-receiver"
                receiver_directory.mkdir()
                shared_key = secure_material(receiver_directory)
                shutil.copyfile(receiver_directory / "receiver-ca.pem", directory / "receiver-ca.pem")
                config_for(directory, chunks=CHUNKS_UP, tag="forward.speed",
                           flush_seconds=FLUSH_SECONDS, shared_key=shared_key)
                start_receiver(env, project, receiver_directory, receiver, topic_name, "normal",
                               secure=True)
            else:
                password = Path(env["KAFKA_TEST_ADMIN_PASSWORD_FILE"]).read_text(
                    encoding="utf-8").strip()
                direct_config_for(directory, topic_name, password, chunks=CHUNKS_UP,
                                  timeout_ms=30000, kafka_queue_messages=20000)
                direct_path = directory / "fluent-bit.conf"
                direct_path.write_text(direct_path.read_text(encoding="utf-8").replace(
                    "    Flush 1\n", f"    Flush {FLUSH_SECONDS}\n", 1), encoding="utf-8")
            t0 = time.monotonic()
            start_fluent(env, project, directory, volume, fluent)
            deadline = time.monotonic() + 70
            count = 0
            while time.monotonic() < deadline:
                count = len(received_ids(env, topic_name, settle_seconds=1))
                if count >= 2000:
                    break
            elapsed = time.monotonic() - t0
            sample = stats(env, [fluent] + ([receiver] if mode == "forward" else []))
            stop = remove_fluent(env, fluent)
            result[mode] = {"input_count": 2000, "broker_count": count,
                            "elapsed_seconds_including_start": round(elapsed, 3),
                            "broker_records_per_second": round(count / elapsed, 1),
                            "container_stats": sample,
                            "queue_after_stop_bytes": queue_bytes(env, volume),
                            "stop": stop}
            if mode == "forward":
                remove_receiver(env, receiver)
        return result
    finally:
        for mode in ("forward", "direct"):
            remove_fluent(env, f"{project}-speed-{mode}")
        remove_receiver(env, receiver)
        for volume in volumes:
            remove_volume(env, project, volume)


def threshold_case(env: dict[str, str], project: str, run: Path) -> dict:
    result: dict[str, dict] = {}
    for chunks in (2, 4):
        directory = run / f"threshold-{chunks}"
        directory.mkdir()
        source = directory / "input.log"
        write_lines(source, "t", 0, 2000, width=500)
        config_for(directory, chunks=chunks, tag=f"forward.threshold{chunks}",
                   flush_seconds=FLUSH_SECONDS)
        fluent = f"{project}-threshold-{chunks}"
        volume = f"{project}_threshold_{chunks}_state"
        try:
            make_volume(env, project, volume)
            start_fluent(env, project, directory, volume, fluent)
            time.sleep(10)
            offset = tail_offset(env, volume)
            queued = queue_bytes(env, volume)
            pauses = count_log_lines(env, fluent, "paused")
            stop = remove_fluent(env, fluent)
            result[str(chunks)] = {"input_bytes": source.stat().st_size,
                                   "offset": offset, "queue_bytes": queued,
                                   "pause_logs": pauses, "stop": stop}
        finally:
            remove_fluent(env, fluent)
            remove_volume(env, project, volume)
    return result


def rotation_risk_case(compose: list[str], env: dict[str, str], project: str,
                       run: Path, topic_name: str) -> dict:
    directory = run / "forward-rotation-risk"
    receiver_directory = run / "forward-rotation-receiver"
    directory.mkdir()
    receiver_directory.mkdir()
    shared_key = secure_material(receiver_directory)
    shutil.copyfile(receiver_directory / "receiver-ca.pem", directory / "receiver-ca.pem")
    source = directory / "input.log"
    write_lines(source, "old", 0, 500, width=500)
    config_for(directory, chunks=CHUNKS_UP, tag="forward.rotation",
               flush_seconds=FLUSH_SECONDS, shared_key=shared_key)
    fluent = f"{project}-rotation-fluent"
    receiver = f"{project}-rotation-receiver"
    volume = f"{project}_rotation_state"
    broker_stopped = False
    try:
        make_volume(env, project, volume)
        invoke([*compose, "stop", "kafka"], env, capture=True, timeout=60)
        broker_stopped = True
        start_receiver(env, project, receiver_directory, receiver, topic_name, "normal",
                       secure=True)
        start_fluent(env, project, directory, volume, fluent)
        time.sleep(8)
        old_bytes = source.stat().st_size
        offset = tail_offset(env, volume)
        queued = queue_bytes(env, volume)
        pauses = count_log_lines(env, fluent, "paused")
        if not (0 < offset < old_bytes and queued > 0 and pauses > 0):
            raise RuntimeError("Rotation setup did not pause before reading the whole source")
        kill_exit = kill_owned(env, project, fluent)
        rotated = directory / "input.log.1"
        source.rename(rotated)
        write_lines(source, "new", 0, 20, width=500)
        rotated.unlink()
        invoke([*compose, "up", "-d", "--wait", "kafka"], env, capture=True,
               timeout=120)
        broker_stopped = False
        start_fluent(env, project, directory, volume, fluent)
        time.sleep(12)
        records = broker_records(env, topic_name, seconds=3)
        lines = Counter(record["value"]["log"].split(" ", 1)[0] for record in records)
        return {"old_input_count": 500, "old_input_bytes": old_bytes,
                "offset_when_paused": offset, "queue_when_paused_bytes": queued,
                "pause_logs": pauses, "kill_exit": kill_exit,
                "old_lines_delivered": sum(value for key, value in lines.items()
                                           if key.startswith("old")),
                "oldest_ten_present": all(f"old{i:05d}" in lines for i in range(10)),
                "old_unread_missing": sum(f"old{i:05d}" not in lines for i in range(500)),
                "new_lines_delivered": sum(value for key, value in lines.items()
                                           if key.startswith("new")),
                "queue_after_recovery_bytes": queue_bytes(env, volume),
                "normal_stop": remove_fluent(env, fluent)}
    finally:
        remove_fluent(env, fluent)
        remove_receiver(env, receiver)
        if broker_stopped:
            invoke([*compose, "up", "-d", "--wait", "kafka"], env, capture=True,
                   timeout=120)
        remove_volume(env, project, volume)


def drain_case(compose: list[str], env: dict[str, str], project: str,
               run: Path, topic_name: str) -> dict:
    directory = run / "forward-drain"
    receiver_directory = run / "forward-drain-receiver"
    directory.mkdir()
    receiver_directory.mkdir()
    shared_key = secure_material(receiver_directory)
    shutil.copyfile(receiver_directory / "receiver-ca.pem", directory / "receiver-ca.pem")
    write_lines(directory / "input.log", "d", 0, 50)
    config_for(directory, chunks=CHUNKS_UP, tag="forward.drain",
               flush_seconds=FLUSH_SECONDS, shared_key=shared_key)
    fluent = f"{project}-drain-fluent"
    receiver = f"{project}-drain-receiver"
    volume = f"{project}_drain_state"
    broker_stopped = False
    try:
        make_volume(env, project, volume)
        invoke([*compose, "stop", "kafka"], env, capture=True, timeout=60)
        broker_stopped = True
        start_receiver(env, project, receiver_directory, receiver, topic_name, "normal",
                       secure=True)
        start_fluent(env, project, directory, volume, fluent)
        failed = wait_packets(env, receiver, 1, seconds=30)
        failed_valid = [packet for packet in failed if "ids" in packet]
        if not failed_valid or failed_valid[0]["acked"]:
            raise RuntimeError("Drain setup did not retain an unacknowledged packet")
        stop = remove_fluent(env, fluent)
        queue_before = queue_bytes(env, volume)
        original = (directory / "fluent-bit.conf").read_text(encoding="utf-8")
        drained = original.replace("Path /probe/input.log", "Path /probe/no-input.log", 1).replace(
            "DB /probe/state/tail.db", "DB /probe/state/drain.db", 1)
        (directory / "fluent-bit.conf").write_text(drained, encoding="utf-8")
        invoke([*compose, "up", "-d", "--wait", "kafka"], env, capture=True,
               timeout=120)
        broker_stopped = False
        start_fluent(env, project, directory, volume, fluent)
        records = wait_broker_count(env, topic_name, 50, seconds=50)
        stop_drain = remove_fluent(env, fluent)
        return {"input_count": 50, "queue_before_drain_bytes": queue_before,
                "read_disabled_in_drain_config": "Path /probe/no-input.log" in drained,
                "broker_count": len(records),
                "unique_ids": len({record["delivery_id"] for record in records}),
                "original_ids_preserved": bool(records and
                    set(failed_valid[0]["ids"]) == {record["delivery_id"] for record in records}),
                "queue_after_drain_bytes": queue_bytes(env, volume),
                "source_stop": stop, "drain_stop": stop_drain}
    finally:
        remove_fluent(env, fluent)
        remove_receiver(env, receiver)
        if broker_stopped:
            invoke([*compose, "up", "-d", "--wait", "kafka"], env, capture=True,
                   timeout=120)
        remove_volume(env, project, volume)


def secure_material(directory: Path) -> str:
    now = datetime.now(UTC)
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "TASK-51 local CA")])
    ca = (x509.CertificateBuilder().subject_name(ca_name).issuer_name(ca_name)
          .public_key(ca_key.public_key()).serial_number(x509.random_serial_number())
          .not_valid_before(now - timedelta(minutes=5)).not_valid_after(now + timedelta(days=1))
          .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
          .sign(ca_key, hashes.SHA256()))
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "receiver")])
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(ca_name)
            .public_key(key.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(minutes=5))
            .not_valid_after(now + timedelta(days=1))
            .add_extension(x509.SubjectAlternativeName([x509.DNSName("receiver")]),
                           critical=False)
            .sign(ca_key, hashes.SHA256()))
    (directory / "receiver-ca.pem").write_bytes(ca.public_bytes(serialization.Encoding.PEM))
    (directory / "receiver.pem").write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    (directory / "receiver.key").write_bytes(key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption()))
    secret = secrets.token_hex(32)
    (directory / "shared.key").write_text(secret, encoding="ascii")
    return secret


def secure_case(env: dict[str, str], project: str, run: Path, topic_name: str) -> dict:
    directory = run / "forward-secure"
    directory.mkdir()
    receiver_directory = run / "forward-secure-receiver"
    receiver_directory.mkdir()
    shared_key = secure_material(receiver_directory)
    shutil.copyfile(receiver_directory / "receiver-ca.pem", directory / "receiver-ca.pem")
    (directory / "input.log").write_text("secure one\nsecure two\nsecure three\n",
                                          encoding="utf-8")
    config_for(directory, chunks=CHUNKS_UP, tag="forward.secure",
               flush_seconds=FLUSH_SECONDS, shared_key=shared_key)
    fluent = f"{project}-secure-fluent"
    receiver = f"{project}-secure-receiver"
    volume = f"{project}_secure_state"
    try:
        make_volume(env, project, volume)
        start_receiver(env, project, receiver_directory, receiver, topic_name, "normal",
                       secure=True)
        start_fluent(env, project, directory, volume, fluent)
        packets = wait_packets(env, receiver, 1, seconds=20)
        records = (wait_broker_count(env, topic_name, 3, seconds=20)
                   if any("ids" in packet for packet in packets)
                   else broker_records(env, topic_name, seconds=2))
        script_dir = Path(__file__).resolve().parent
        rogue_output = invoke(["docker", "run", "--rm", "--network",
                               f"{project}_internal", "--memory", "64m",
                               "--mount", f"type=bind,source={script_dir},target=/probe/scripts,readonly",
                               "--mount", f"type=bind,source={receiver_directory.resolve()},target=/probe/run,readonly",
                               "--env", "PYTHONPATH=/probe/run/msgpack",
                               "--entrypoint", "python", "diploma-api:latest", "-B",
                               "/probe/scripts/forward_rogue_probe.py"],
                              env, capture=True, timeout=30)
        # Check that a rejected local sender cannot add a broker record.
        after_rogue = broker_records(env, topic_name, seconds=2)
        rejected = any(packet.get("authentication_rejected")
                       for packet in receiver_packets(env, receiver))
        published_ports = invoke(["docker", "port", receiver], env, capture=True)
        fluent_logs = subprocess.run(["docker", "logs", fluent], env=env, text=True,
                                     capture_output=True, check=False, timeout=20)
        receiver_logs = subprocess.run(["docker", "logs", receiver], env=env, text=True,
                                       capture_output=True, check=False, timeout=20)
        stop = remove_fluent(env, fluent)
        config_text = (directory / "fluent-bit.conf").read_text(encoding="utf-8")
        return {"valid_packets": [{k: p.get(k) for k in ("count", "delivered", "acked")}
                                  for p in packets if "ids" in p],
                "broker_count": len(records), "broker_count_after_rogue": len(after_rogue),
                "rogue_rejected": rejected and "rogue_rejected" in rogue_output,
                "host_published_ports": published_ports,
                "fluent_cannot_read_receiver_private_key": not (directory / "receiver.key").exists(),
                "kafka_password_absent_from_fluent_config":
                    "rdkafka.sasl.password" not in config_text and
                    Path(env["KAFKA_TEST_ADMIN_PASSWORD_FILE"]).read_text(
                        encoding="utf-8").strip() not in config_text,
                "fluent_log_tail": (fluent_logs.stdout + fluent_logs.stderr).splitlines()[-12:],
                "receiver_log_tail": (receiver_logs.stdout + receiver_logs.stderr).splitlines()[-12:],
                "stop": stop}
    finally:
        remove_fluent(env, fluent)
        remove_receiver(env, receiver)
        remove_volume(env, project, volume)


def run_remaining_gate(compose: list[str], env: dict[str, str], project: str,
                       run: Path, case: str = "all") -> None:
    invoke(["docker", "pull", IMAGE], env, capture=True, timeout=300)
    version = invoke(["docker", "run", "--rm", IMAGE, "--version"], env, capture=True)
    if "5.2.1" not in version:
        raise RuntimeError(f"Unexpected Fluent Bit version: {version}")
    admin = AdminClient(kafka_options(env))
    root = run / "managed-forward-remaining-gate"
    root.mkdir()
    if case in ("all", "crash"):
        crash = crash_case(compose, env, project, root, topic(admin, project, "crash"))
        print("Forward remaining gate crash=" + json.dumps(crash), flush=True)
    if case in ("all", "dual"):
        topic_a = topic(admin, project, "source-a")
        topic_b = topic(admin, project, "source-b")
        dual = dual_pause_case(compose, env, project, root, topic_a, topic_b)
        print("Forward remaining gate dual=" + json.dumps(dual), flush=True)
    if case in ("all", "speed"):
        forward_topic = topic(admin, project, "speed-forward")
        direct_topic = topic(admin, project, "speed-direct")
        speed = speed_case(env, project, root, forward_topic, direct_topic)
        print("Forward remaining gate speed=" + json.dumps(speed), flush=True)
    if case == "threshold":
        print("Forward remaining gate threshold=" + json.dumps(
            threshold_case(env, project, root)), flush=True)
    if case in ("all", "secure"):
        secure = secure_case(env, project, root, topic(admin, project, "secure"))
        print("Forward remaining gate secure=" + json.dumps(secure), flush=True)
    if case in ("all", "rotation"):
        rotation = rotation_risk_case(compose, env, project, root,
                                      topic(admin, project, "rotation"))
        print("Forward remaining gate rotation=" + json.dumps(rotation), flush=True)
    if case == "drain":
        drain = drain_case(compose, env, project, root,
                           topic(admin, project, "drain"))
        print("Forward remaining gate drain=" + json.dumps(drain), flush=True)
