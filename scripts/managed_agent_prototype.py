"""Reproduce Fluent Bit 5.2.1 delivery and buffering limits on the isolated Kafka profile.

Run only through ``python -B scripts/agent_test_profiles.py kafka-integration
--managed-agent-prototype``. The profile owns the broker, files, image and cleanup.
This is a diagnostic prototype, not an agent implementation or acceptance test.
"""

from __future__ import annotations

import json
import subprocess
import time
from collections import Counter
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

IMAGE = "fluent/fluent-bit:5.2.1"


def invoke(args: list[str], env: dict[str, str], *, capture: bool = False,
           timeout: int = 120) -> str:
    result = subprocess.run(args, env=env, text=True, capture_output=True,
                            check=False, timeout=timeout)
    if result.returncode:
        # Do not include command arguments: a generated configuration has credentials.
        raise RuntimeError(f"Prototype command failed: {args[0]} {args[1]} (exit {result.returncode}); "
                           f"{result.stderr[-500:] if capture else ''}")
    return result.stdout.strip() if capture else ""


def kafka_options(env: dict[str, str]) -> dict[str, str]:
    return {
        "bootstrap.servers": env["KAFKA_TEST_BOOTSTRAP_SERVERS"],
        "security.protocol": env["KAFKA_TEST_SECURITY_PROTOCOL"],
        "sasl.mechanisms": "SCRAM-SHA-512",
        "sasl.username": "diploma-kafka-admin",
        "sasl.password": Path(env["KAFKA_TEST_ADMIN_PASSWORD_FILE"]).read_text(encoding="utf-8").strip(),
    }


def received_ids(env: dict[str, str], topic: str, *, settle_seconds: float = 4) -> list[str]:
    consumer = Consumer({**kafka_options(env), "group.id": f"prototype-{topic}",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    result: list[str] = []
    try:
        consumer.assign([TopicPartition(topic, 0, 0)])
        deadline = time.monotonic() + settle_seconds
        while time.monotonic() < deadline:
            message = consumer.poll(0.2)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(f"Prototype Kafka read failed: {message.error().code()}")
            try:
                record = json.loads(message.value())
                result.append(str(record["log"]).split(" ", 1)[0])
            except (ValueError, KeyError, TypeError) as exc:
                raise RuntimeError("Prototype broker record has no expected synthetic ID") from exc
    finally:
        consumer.close()
    return result


def write_lines(path: Path, prefix: str, first: int, count: int, width: int = 300) -> None:
    with path.open("a", encoding="utf-8", newline="\n") as output:
        for index in range(first, first + count):
            output.write(f"{prefix}{index:05d} " + ("x" * width) + "\n")
        output.flush()


def config_for(directory: Path, topic: str, password: str, *, chunks: int,
               timeout_ms: int, kafka_queue_messages: int) -> None:
    config = f"""[SERVICE]
    Flush 1
    Grace 3
    Log_Level info
    Storage.Path /probe/state/storage
    Storage.Sync full
    Storage.Max_Chunks_Up {chunks}

[INPUT]
    Name tail
    Tag probe
    Path /probe/input.log
    DB /probe/state/tail.db
    DB.Sync full
    Read_from_Head On
    Refresh_Interval 1
    Buffer_Chunk_Size 32K
    Buffer_Max_Size 64K
    Storage.Type filesystem
    Storage.Pause_On_Chunks_Overlimit On

[OUTPUT]
    Name kafka
    Match probe
    Brokers kafka:9092
    Topics {topic}
    Format json
    Timestamp_Key timestamp
    Timestamp_Format iso8601
    Retry_Limit False
    Queue_Full_Retries 1
    rdkafka.security.protocol SASL_PLAINTEXT
    rdkafka.sasl.mechanism SCRAM-SHA-512
    rdkafka.sasl.username diploma-kafka-admin
    rdkafka.sasl.password {password}
    rdkafka.request.required.acks -1
    rdkafka.message.timeout.ms {timeout_ms}
    rdkafka.queue.buffering.max.messages {kafka_queue_messages}
"""
    (directory / "fluent-bit.conf").write_text(config, encoding="utf-8")


def state_query(env: dict[str, str], volume: str, script: str) -> str:
    return invoke(["docker", "run", "--rm", "--network", "none", "--memory", "64m",
                   "--mount", f"type=volume,source={volume},target=/state",
                   "python:3.12-slim", "python", "-B", "-c", script],
                  env, capture=True, timeout=30)


def tail_offset(env: dict[str, str], volume: str) -> int | None:
    value = state_query(env, volume, "import sqlite3; "
                        "c=sqlite3.connect('/state/tail.db'); "
                        "r=c.execute('SELECT max(offset) FROM in_tail_files').fetchone(); "
                        "print(r[0] if r else 'None')")
    return None if value == "None" else int(value)


def queue_bytes(env: dict[str, str], volume: str) -> int:
    return int(state_query(env, volume, "from pathlib import Path; p=Path('/state/storage'); "
                           "print(sum(f.stat().st_size for f in p.rglob('*') if f.is_file()) "
                           "if p.exists() else 0)"))


def make_volume(env: dict[str, str], project: str, name: str) -> None:
    created = invoke(["docker", "volume", "create", "--label",
                      f"diploma.prototype.project={project}", name], env, capture=True)
    if created != name:
        raise RuntimeError("Unexpected prototype volume name")


def remove_volume(env: dict[str, str], project: str, name: str) -> None:
    names = invoke(["docker", "volume", "ls", "--filter", f"name=^{name}$",
                    "--format", "{{.Name}}"], env, capture=True)
    if not names:
        return
    if names != name:
        raise RuntimeError("Prototype volume ownership mismatch")
    label = invoke(["docker", "volume", "inspect", "--format",
                    "{{index .Labels \"diploma.prototype.project\"}}", name], env, capture=True)
    if label != project:
        raise RuntimeError("Prototype volume label mismatch")
    attached = invoke(["docker", "ps", "-a", "--filter", f"volume={name}",
                       "--format", "{{.ID}}"], env, capture=True)
    if attached:
        raise RuntimeError("Prototype volume is attached to a container")
    invoke(["docker", "volume", "rm", name], env, capture=True)


def start_fluent(env: dict[str, str], project: str, directory: Path,
                 state_volume: str, name: str, network: str | None = None) -> None:
    invoke(["docker", "run", "-d", "--name", name,
            "--label", f"diploma.prototype.project={project}",
            "--network", network or f"{project}_internal", "--memory", "256m", "--cpus", "1",
            "--mount", f"type=bind,source={directory.resolve()},target=/probe",
            "--mount", f"type=volume,source={state_volume},target=/probe/state",
            IMAGE, "-c", "/probe/fluent-bit.conf"], env, capture=True, timeout=90)
    time.sleep(2)
    running = invoke(["docker", "inspect", "--format", "{{.State.Running}}", name],
                     env, capture=True)
    if running != "true":
        logs = subprocess.run(["docker", "logs", name], env=env, text=True,
                              capture_output=True, check=False, timeout=30)
        safe_lines = [line for line in (logs.stdout + logs.stderr).splitlines()
                      if any(word in line.lower() for word in ("error", "failed", "database"))]
        raise RuntimeError(f"Fluent Bit exited immediately; diagnostics={safe_lines[-4:]}")


def remove_fluent(env: dict[str, str], name: str) -> dict[str, int | bool]:
    rows = invoke(["docker", "ps", "-a", "--filter", f"name=^/{name}$",
                   "--format", "{{.Names}}"], env, capture=True)
    if not rows:
        return {"present": False, "exit_code": -1, "delivery_failure_logs": 0,
                "flush_failure_logs": 0, "pause_logs": 0}
    if rows != name:
        raise RuntimeError("Prototype container ownership mismatch")
    invoke(["docker", "stop", "--time", "5", name], env, capture=True, timeout=20)
    exit_code = int(invoke(["docker", "inspect", "--format", "{{.State.ExitCode}}", name],
                           env, capture=True))
    log_result = subprocess.run(["docker", "logs", name], env=env, text=True,
                                capture_output=True, check=False, timeout=30)
    if log_result.returncode:
        raise RuntimeError("Prototype container logs are unavailable")
    logs = log_result.stdout + log_result.stderr
    invoke(["docker", "rm", name], env, capture=True)
    return {"present": True, "exit_code": exit_code,
            "delivery_failure_logs": logs.count("message delivery failed"),
            "flush_failure_logs": logs.count("Failed to force flush"),
            "pause_logs": logs.count("paused"),
            "startup_error_logs": logs.lower().count("failed to initialize")}


def run_prototype(compose: list[str], env: dict[str, str], project: str, run: Path) -> None:
    """Measure broker records, cursor, queued bytes, process exit and duplicates."""
    invoke(["docker", "pull", IMAGE], env, capture=True, timeout=300)
    version = invoke(["docker", "run", "--rm", IMAGE, "--version"], env, capture=True)
    if "5.2.1" not in version:
        raise RuntimeError(f"Unexpected Fluent Bit version: {version}")
    image_id = invoke(["docker", "image", "inspect", "--format", "{{.Id}}", IMAGE],
                      env, capture=True)
    print(f"Managed agent prototype image={IMAGE}; id={image_id}; version={version}", flush=True)
    topic = f"prototype-{project.replace('_', '-')[:32]}"
    admin = AdminClient(kafka_options(env))
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])[topic].result(20)
    password = Path(env["KAFKA_TEST_ADMIN_PASSWORD_FILE"]).read_text(encoding="utf-8").strip()
    root = run / "managed-agent-prototype"
    delivery = root / "delivery"
    quota = root / "quota"
    delivery.mkdir(parents=True)
    quota.mkdir(parents=True)
    delivery_file = delivery / "input.log"
    quota_file = quota / "input.log"
    write_lines(delivery_file, "d", 0, 10)
    config_for(delivery, topic, password, chunks=2, timeout_ms=3000, kafka_queue_messages=1000)
    delivery_name = f"{project}-delivery-probe"
    quota_name = f"{project}-quota-probe"
    delivery_volume = f"{project}_delivery_state"
    quota_volume = f"{project}_quota_state"
    broker_stopped = False
    try:
        make_volume(env, project, delivery_volume)
        make_volume(env, project, quota_volume)
        start_fluent(env, project, delivery, delivery_volume, delivery_name)
        deadline = time.monotonic() + 25
        initial: list[str] = []
        while time.monotonic() < deadline:
            initial = received_ids(env, topic, settle_seconds=1)
            if len(set(initial)) >= 10:
                break
        if len(set(initial)) < 10:
            raise RuntimeError(f"Initial Kafka delivery incomplete: {len(set(initial))}/10")
        invoke([*compose, "stop", "kafka"], env, capture=True, timeout=60)
        broker_stopped = True
        write_lines(delivery_file, "d", 10, 40)
        time.sleep(8)
        delivery_exit = remove_fluent(env, delivery_name)
        delivery_cursor = tail_offset(env, delivery_volume)
        delivery_queue = queue_bytes(env, delivery_volume)
        invoke([*compose, "up", "-d", "--wait", "kafka"], env, capture=True, timeout=120)
        broker_stopped = False
        time.sleep(3)  # Docker Desktop can briefly retain SQLite handles after container removal.
        start_fluent(env, project, delivery, delivery_volume, delivery_name)
        time.sleep(8)
        delivery_restart = remove_fluent(env, delivery_name)
        after_restart = received_ids(env, topic)
        counts = Counter(after_restart)
        delivery_result = {
            "input_records": 50, "broker_records_before_outage": len(initial),
            "broker_records_after_restart": len(after_restart),
            "unique_broker_records": len(counts),
            "missing_count": sum(f"d{index:05d}" not in counts for index in range(50)),
            "missing_first": next((f"d{index:05d}" for index in range(50)
                                   if f"d{index:05d}" not in counts), None),
            "duplicate_ids": {key: count for key, count in counts.items() if count > 1},
            "tail_offset_after_failed_stop": delivery_cursor,
            "input_file_bytes": delivery_file.stat().st_size,
            "filesystem_queue_bytes_after_failed_stop": delivery_queue,
            "failed_stop": delivery_exit,
            "restart_stop": delivery_restart,
        }

        # An intentionally stale checkpoint demonstrates the duplicate boundary.
        # It is a fault injection, not an observation from the ordinary restart.
        time.sleep(3)
        state_query(env, delivery_volume, "import sqlite3; c=sqlite3.connect('/state/tail.db'); "
                    "c.execute('UPDATE in_tail_files SET offset = 0'); c.commit()")
        time.sleep(3)
        start_fluent(env, project, delivery, delivery_volume, delivery_name)
        time.sleep(8)
        replay_stop = remove_fluent(env, delivery_name)
        replay_ids = received_ids(env, topic)
        replay_counts = Counter(replay_ids)
        replay_result = {
            "fault_injection": "cursor_reset_to_zero_after_stop",
            "broker_records_after_replay": len(replay_ids),
            "duplicate_id_count": sum(count > 1 for count in replay_counts.values()),
            "duplicate_record_count": sum(count - 1 for count in replay_counts.values()),
            "stop": replay_stop,
        }

        invoke([*compose, "stop", "kafka"], env, capture=True, timeout=60)
        broker_stopped = True
        write_lines(quota_file, "q", 0, 20000, width=500)
        config_for(quota, topic, password, chunks=1, timeout_ms=30000, kafka_queue_messages=10)
        start_fluent(env, project, quota, quota_volume, quota_name)
        time.sleep(12)
        quota_exit = remove_fluent(env, quota_name)
        quota_result = {
            "input_records": 20000,
            "input_file_bytes": quota_file.stat().st_size,
            "tail_offset_after_outage": tail_offset(env, quota_volume),
            "filesystem_queue_bytes_after_outage": queue_bytes(env, quota_volume),
            "stop": quota_exit,
            "configured_max_chunks_up": 1,
            "configured_pause_on_chunks_overlimit": True,
            "configured_output_total_limit_size": None,
        }
        print("Managed agent prototype result=" + json.dumps({"delivery": delivery_result,
                                                               "controlled_replay": replay_result,
                                                               "quota": quota_result},
                                                              ensure_ascii=False), flush=True)
    finally:
        cleanup_errors: list[str] = []
        for name in (delivery_name, quota_name):
            try:
                remove_fluent(env, name)
            except Exception as exc:  # noqa: BLE001 -- clean remaining owned resources.
                cleanup_errors.append(f"container {name}: {exc}")
        if broker_stopped:
            try:
                invoke([*compose, "up", "-d", "--wait", "kafka"],
                       env, capture=True, timeout=120)
            except Exception as exc:  # noqa: BLE001 -- still remove owned volumes.
                cleanup_errors.append(f"broker restart: {exc}")
        for name in (delivery_volume, quota_volume):
            try:
                remove_volume(env, project, name)
            except Exception as exc:  # noqa: BLE001 -- report exact cleanup failure.
                cleanup_errors.append(f"volume {name}: {exc}")
        if cleanup_errors:
            raise RuntimeError("Prototype cleanup failed: " + "; ".join(cleanup_errors))
