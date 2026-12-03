"""Narrow TASK-51 Forward ACK and Uuid_key probe on the isolated Kafka profile."""

from __future__ import annotations

import json
import subprocess
import time
from collections import Counter
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from managed_agent_prototype import (IMAGE, invoke, kafka_options, make_volume,
                                     queue_bytes, remove_fluent, remove_volume,
                                     start_fluent, state_query, tail_offset, write_lines)


def config_for(directory: Path, *, chunks: int = 2, tag: str = "forward.probe",
               flush_seconds: str = "1", shared_key: str | None = None) -> None:
    security = (f"    tls On\n    tls.verify On\n    tls.verify_hostname On\n"
                f"    tls.ca_file /probe/receiver-ca.pem\n    Shared_Key {shared_key}\n"
                f"    Self_Hostname {tag}.local\n" if shared_key else "")
    (directory / "fluent-bit.conf").write_text(f"""[SERVICE]
    Flush {flush_seconds}
    Grace 3
    Log_Level info
    Storage.Path /probe/state/storage
    Storage.Sync full
    Storage.Max_Chunks_Up {chunks}

[INPUT]
    Name tail
    Tag {tag}
    Path /probe/input.log
    DB /probe/state/tail.db
    DB.Sync full
    Read_from_Head On
    Refresh_Interval 1
    Storage.Type filesystem
    Storage.Pause_On_Chunks_Overlimit On

[FILTER]
    Name record_modifier
    Match {tag}
    Uuid_key delivery_id

[OUTPUT]
    Name forward
    Match {tag}
    Host receiver
    Port 24224
    Require_ack_response On
    Workers 1
    Retry_Limit False
{security}
""", encoding="utf-8")


def start_receiver(env: dict[str, str], project: str, run: Path,
                   name: str, topic: str | None, mode: str,
                   topic_map: dict[str, str] | None = None,
                   secure: bool = False) -> None:
    script_dir = Path(__file__).resolve().parent
    password = Path(env["KAFKA_TEST_ADMIN_PASSWORD_FILE"]).resolve()
    if topic_map is not None:
        (run / "topics.json").write_text(json.dumps(topic_map), encoding="utf-8")
    topic_arg = "--topic-map-file /probe/run/topics.json" if topic_map is not None else f"--topic {topic}"
    security_arg = ("--tls-cert /probe/run/receiver.pem --tls-key /probe/run/receiver.key "
                    "--shared-key-file /probe/run/shared.key" if secure else "")
    invoke(["docker", "run", "-d", "--name", name,
            "--label", f"diploma.prototype.project={project}",
            "--network", f"{project}_internal", "--network-alias", "receiver",
            "--memory", "256m", "--cpus", "1",
            "--mount", f"type=bind,source={script_dir},target=/probe/scripts,readonly",
            "--mount", f"type=bind,source={run.resolve()},target=/probe/run",
            "--mount", f"type=bind,source={password},target=/probe/password,readonly",
            "--entrypoint", "/bin/sh", "diploma-api:latest", "-c",
            "python -m pip install --quiet --no-deps --target /probe/run/msgpack "
            "msgpack==1.1.2 && PYTHONPATH=/probe/run/msgpack "
            f"exec python -B /probe/scripts/forward_receiver_probe.py --password-file /probe/password "
            f"{topic_arg} --mode {mode} {security_arg}"], env, capture=True, timeout=90)
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        logs = subprocess.run(["docker", "logs", name], env=env, text=True,
                              capture_output=True, check=False, timeout=15)
        if "receiver_ready" in logs.stdout:
            return
        running = invoke(["docker", "inspect", "--format", "{{.State.Running}}", name],
                         env, capture=True)
        if running != "true":
            raise RuntimeError(f"Receiver exited before ready: {logs.stderr[-300:]}")
        time.sleep(1)
    raise RuntimeError("Receiver did not become ready")


def receiver_packets(env: dict[str, str], name: str) -> list[dict]:
    result = subprocess.run(["docker", "logs", name], env=env, text=True,
                            capture_output=True, check=False, timeout=20)
    if result.returncode:
        raise RuntimeError("Receiver logs unavailable")
    return [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]


def broker_records(env: dict[str, str], topic: str, seconds: float = 2) -> list[dict]:
    consumer = Consumer({**kafka_options(env), "group.id": f"forward-{topic}",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    records: list[dict] = []
    try:
        consumer.assign([TopicPartition(topic, 0, 0)])
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            message = consumer.poll(0.2)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(f"Kafka read failed: {message.error().code()}")
            headers = dict(message.headers() or [])
            records.append({"value": json.loads(message.value()),
                            "delivery_id": headers["delivery_id"].decode()})
    finally:
        consumer.close()
    return records


def remove_receiver(env: dict[str, str], name: str) -> None:
    rows = invoke(["docker", "ps", "-a", "--filter", f"name=^/{name}$",
                   "--format", "{{.Names}}"], env, capture=True)
    if not rows:
        return
    if rows != name:
        raise RuntimeError("Receiver name ownership mismatch")
    invoke(["docker", "stop", "--time", "3", name], env, capture=True, timeout=15)
    invoke(["docker", "rm", name], env, capture=True)


def wait_packets(env: dict[str, str], receiver_name: str, count: int,
                 seconds: float = 35) -> list[dict]:
    deadline = time.monotonic() + seconds
    packets: list[dict] = []
    while time.monotonic() < deadline:
        packets = receiver_packets(env, receiver_name)
        if len([packet for packet in packets if "ids" in packet]) >= count:
            break
        time.sleep(1)
    return packets


def run_partial_case(env: dict[str, str], project: str, run: Path,
                     topic: str) -> dict:
    directory = run / "managed-forward-partial"
    directory.mkdir()
    write_lines(directory / "input.log", "p", 0, 50)
    config_for(directory)
    receiver_name = f"{project}-partial-receiver"
    fluent_name = f"{project}-partial-fluent"
    volume = f"{project}_partial_state"
    try:
        make_volume(env, project, volume)
        start_receiver(env, project, directory, receiver_name, topic, "partial_ten")
        start_fluent(env, project, directory, volume, fluent_name)
        packets = wait_packets(env, receiver_name, 2)
        records = broker_records(env, topic, seconds=3)
        stop = remove_fluent(env, fluent_name)
        counts = Counter(record["delivery_id"] for record in records)
        valid = [packet for packet in packets if "ids" in packet]
        return {"input_count": 50,
                "packets": [{k: p[k] for k in ("count", "delivered", "failed", "acked", "mode")}
                            for p in valid],
                "ids_preserved_on_retry": len(valid) >= 2 and valid[0]["ids"] == valid[1]["ids"],
                "kafka_count": len(records),
                "unique_ids": len(counts), "duplicate_records": sum(n - 1 for n in counts.values()),
                "tail_offset": tail_offset(env, volume),
                "input_bytes": (directory / "input.log").stat().st_size,
                "queue_bytes": queue_bytes(env, volume), "fluent_stop": stop}
    finally:
        remove_fluent(env, fluent_name)
        remove_receiver(env, receiver_name)
        remove_volume(env, project, volume)


def run_outage_case(compose: list[str], env: dict[str, str], project: str,
                    run: Path, topic: str) -> dict:
    directory = run / "managed-forward-outage"
    directory.mkdir()
    write_lines(directory / "input.log", "o", 0, 50)
    config_for(directory)
    receiver_name = f"{project}-outage-receiver"
    fluent_name = f"{project}-outage-fluent"
    volume = f"{project}_outage_state"
    broker_stopped = False
    try:
        make_volume(env, project, volume)
        invoke([*compose, "stop", "kafka"], env, capture=True, timeout=60)
        broker_stopped = True
        start_receiver(env, project, directory, receiver_name, topic, "normal")
        start_fluent(env, project, directory, volume, fluent_name)
        failed_packets = wait_packets(env, receiver_name, 1, seconds=30)
        failed_stop = remove_fluent(env, fluent_name)
        failed_offset = tail_offset(env, volume)
        failed_queue = queue_bytes(env, volume)
        remove_receiver(env, receiver_name)
        invoke([*compose, "up", "-d", "--wait", "kafka"], env, capture=True, timeout=120)
        broker_stopped = False
        time.sleep(3)
        start_receiver(env, project, directory, receiver_name, topic, "normal")
        start_fluent(env, project, directory, volume, fluent_name)
        recovered_packets = wait_packets(env, receiver_name, 1, seconds=35)
        records = broker_records(env, topic, seconds=3)
        recovered_stop = remove_fluent(env, fluent_name)
        before_ids = (failed_packets[0].get("ids", []) if failed_packets else [])
        after_ids = (recovered_packets[0].get("ids", []) if recovered_packets else [])
        return {"input_count": 50,
                "failed_packets": [{k: p.get(k) for k in ("count", "delivered", "failed", "acked")}
                                   for p in failed_packets],
                "failed_offset": failed_offset, "failed_queue_bytes": failed_queue,
                "failed_stop": failed_stop,
                "recovered_packets": [{k: p.get(k) for k in ("count", "delivered", "failed", "acked")}
                                      for p in recovered_packets],
                "ids_preserved_after_both_restarts": before_ids == after_ids,
                "kafka_count": len(records),
                "unique_ids": len({record["delivery_id"] for record in records}),
                "recovered_queue_bytes": queue_bytes(env, volume),
                "recovered_stop": recovered_stop}
    finally:
        remove_fluent(env, fluent_name)
        remove_receiver(env, receiver_name)
        if broker_stopped:
            invoke([*compose, "up", "-d", "--wait", "kafka"],
                   env, capture=True, timeout=120)
        remove_volume(env, project, volume)


def run_queue_case(env: dict[str, str], project: str, run: Path,
                   topic: str) -> dict:
    directory = run / "managed-forward-queue"
    directory.mkdir()
    source = directory / "input.log"
    write_lines(source, "q", 0, 500, width=500)
    config_for(directory, chunks=1)
    receiver_name = f"{project}-queue-receiver"
    fluent_name = f"{project}-queue-fluent"
    volume = f"{project}_queue_state"
    try:
        make_volume(env, project, volume)
        start_fluent(env, project, directory, volume, fluent_name)
        time.sleep(10)
        paused_stop = remove_fluent(env, fluent_name)
        paused_offset = tail_offset(env, volume)
        paused_queue = queue_bytes(env, volume)
        time.sleep(3)
        start_receiver(env, project, directory, receiver_name, topic, "normal")
        start_fluent(env, project, directory, volume, fluent_name)
        deadline = time.monotonic() + 55
        records: list[dict] = []
        while time.monotonic() < deadline:
            records = broker_records(env, topic, seconds=1)
            if len(records) >= 500:
                break
        recovered_stop = remove_fluent(env, fluent_name)
        counts = Counter(record["value"]["log"].split(" ", 1)[0] for record in records)
        return {"input_count": 500, "input_bytes": source.stat().st_size,
                "paused_tail_offset": paused_offset, "paused_queue_bytes": paused_queue,
                "paused_stop": paused_stop,
                "recovered_tail_offset": tail_offset(env, volume),
                "recovered_queue_bytes": queue_bytes(env, volume),
                "broker_count": len(records), "unique_source_lines": len(counts),
                "missing_oldest": [f"q{i:05d}" for i in range(10) if f"q{i:05d}" not in counts],
                "recovered_stop": recovered_stop}
    finally:
        remove_fluent(env, fluent_name)
        remove_receiver(env, receiver_name)
        remove_volume(env, project, volume)


def run_forward_prototype(compose: list[str], env: dict[str, str], project: str, run: Path) -> None:
    """Check a lost ACK, packet retry and distinct IDs for identical source lines."""
    invoke(["docker", "pull", IMAGE], env, capture=True, timeout=300)
    version = invoke(["docker", "run", "--rm", IMAGE, "--version"], env, capture=True)
    if "5.2.1" not in version:
        raise RuntimeError(f"Unexpected Fluent Bit version: {version}")
    topic = f"forward-{project.replace('_', '-')[:32]}"
    admin = AdminClient(kafka_options(env))
    admin.create_topics([
        NewTopic(topic, num_partitions=1, replication_factor=1)])[topic].result(20)
    partial_topic = f"partial-{project.replace('_', '-')[:32]}"
    admin.create_topics([
        NewTopic(partial_topic, num_partitions=1, replication_factor=1)])[partial_topic].result(20)
    outage_topic = f"outage-{project.replace('_', '-')[:32]}"
    admin.create_topics([
        NewTopic(outage_topic, num_partitions=1, replication_factor=1)])[outage_topic].result(20)
    queue_topic = f"queue-{project.replace('_', '-')[:32]}"
    admin.create_topics([
        NewTopic(queue_topic, num_partitions=1, replication_factor=1)])[queue_topic].result(20)
    directory = run / "managed-forward-prototype"
    directory.mkdir()
    (directory / "input.log").write_text("same text\nsame text\nunique text\n", encoding="utf-8")
    config_for(directory)
    receiver_name = f"{project}-receiver-probe"
    fluent_name = f"{project}-forward-probe"
    volume = f"{project}_forward_state"
    try:
        make_volume(env, project, volume)
        start_receiver(env, project, directory, receiver_name, topic, "lose_ack_once")
        start_fluent(env, project, directory, volume, fluent_name)
        deadline = time.monotonic() + 35
        packets: list[dict] = []
        while time.monotonic() < deadline:
            packets = receiver_packets(env, receiver_name)
            if len([packet for packet in packets if "ids" in packet]) >= 2:
                break
            time.sleep(1)
        records = broker_records(env, topic, seconds=3)
        fluent_logs = subprocess.run(["docker", "logs", fluent_name], env=env, text=True,
                                     capture_output=True, check=False, timeout=20)
        receiver_logs = subprocess.run(["docker", "logs", receiver_name], env=env, text=True,
                                       capture_output=True, check=False, timeout=20)
        stop = remove_fluent(env, fluent_name)
        # A stale source checkpoint is a distinct, required replay path: the
        # filter sees the source again instead of retrying an existing chunk.
        state_query(env, volume, "import sqlite3; c=sqlite3.connect('/state/tail.db'); "
                    "c.execute('UPDATE in_tail_files SET offset = 0'); c.commit()")
        time.sleep(2)
        start_fluent(env, project, directory, volume, fluent_name)
        deadline = time.monotonic() + 20
        replay_records: list[dict] = []
        while time.monotonic() < deadline:
            replay_records = broker_records(env, topic, seconds=1)
            if len(replay_records) >= 9:
                break
        replay_stop = remove_fluent(env, fluent_name)
        replay_packets = receiver_packets(env, receiver_name)
        remove_receiver(env, receiver_name)
        partial_result = run_partial_case(env, project, run, partial_topic)
        outage_result = run_outage_case(compose, env, project, run, outage_topic)
        queue_result = run_queue_case(env, project, run, queue_topic)
        print("Managed Forward prototype result=" + json.dumps({
            "fluent_version": version, "receiver_packets": packets,
            "kafka_count": len(records),
            "kafka_id_counts": dict(Counter(record["delivery_id"] for record in records)),
            "kafka_values": [record["value"] for record in records],
            "tail_offset": tail_offset(env, volume),
            "input_bytes": (directory / "input.log").stat().st_size,
            "queue_bytes": queue_bytes(env, volume), "fluent_stop": stop,
            "controlled_source_replay": {
                "broker_count": len(replay_records),
                "id_counts": dict(Counter(record["delivery_id"] for record in replay_records)),
                "receiver_packets": replay_packets,
                "fluent_stop": replay_stop,
            },
            "partial_10_of_50": partial_result,
            "broker_outage_and_both_restarts": outage_result,
            "queue_pause_and_resume": queue_result,
            "fluent_log_tail": (fluent_logs.stdout + fluent_logs.stderr).splitlines()[-12:],
            "receiver_log_tail": (receiver_logs.stdout + receiver_logs.stderr).splitlines()[-12:],
        }, ensure_ascii=False), flush=True)
    finally:
        remove_fluent(env, fluent_name)
        remove_receiver(env, receiver_name)
        remove_volume(env, project, volume)
