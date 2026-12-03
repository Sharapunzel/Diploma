"""Exercise the installed receiver code against stock Fluent Bit and Kafka."""

from __future__ import annotations

import json
import subprocess
import sys
import time
from pathlib import Path

from confluent_kafka.admin import AdminClient, NewTopic

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from managed_agent_prototype import (
    invoke,
    kafka_options,
    make_volume,
    queue_bytes,
    remove_fluent,
    remove_volume,
    start_fluent,
    write_lines,
)
from managed_forward_prototype import broker_records, config_for

from managed_agent.identity import ensure_local_identity


def run_product_probe(compose: list[str], env: dict[str, str],
                      project: str, run: Path) -> None:
    topic = f"product-{project.replace('_', '-')[:32]}"
    admin = AdminClient(kafka_options(env))
    admin.create_topics([
        NewTopic(topic, num_partitions=1, replication_factor=1)])[topic].result(20)
    root = run / "managed-product-receiver"
    source = root / "source"
    receiver = root / "receiver"
    source.mkdir(parents=True)
    receiver.mkdir()
    secret = ensure_local_identity(receiver, source / "receiver-ca.pem")
    write_lines(source / "input.log", "p", 0, 50)
    config_for(source, chunks=1, tag="forward.product", flush_seconds="0.1",
               shared_key=secret)
    config_path = source / "fluent-bit.conf"
    config = config_path.read_text(encoding="utf-8")
    config = config.replace("Host receiver", "Host 127.0.0.1")
    config = config.replace("    tls.ca_file", "    tls.vhost localhost\n    tls.ca_file")
    config_path.write_text(config, encoding="utf-8")
    settings = {
        "port": 24224, "cert": "/probe/run/receiver.pem",
        "key": "/probe/run/receiver.key",
        "shared_key_file": "/probe/run/shared.key",
        "topics": {"forward.product": topic},
        "kafka": {"bootstrap.servers": "kafka:9092",
                  "security.protocol": "SASL_PLAINTEXT",
                  "sasl.mechanisms": "SCRAM-SHA-512",
                  "sasl.username": "diploma-kafka-admin",
                  "password_file": "/probe/password",
                  "acks": "all", "message.timeout.ms": 3000},
    }
    (receiver / "settings.json").write_text(json.dumps(settings), encoding="utf-8")
    password = Path(env["KAFKA_TEST_ADMIN_PASSWORD_FILE"]).resolve()
    name = f"{project}-product-receiver"
    fluent = f"{project}-product-fluent"
    volume = f"{project}_product_state"
    broker_stopped = False
    try:
        make_volume(env, project, volume)
        invoke(["docker", "run", "-d", "--name", name,
                "--label", f"diploma.prototype.project={project}",
                "--network", f"{project}_internal", "--memory", "256m",
                "--mount", f"type=bind,source={Path(__file__).resolve().parent.parent},target=/probe/product,readonly",
                "--mount", f"type=bind,source={receiver.resolve()},target=/probe/run",
                "--mount", f"type=bind,source={password},target=/probe/password,readonly",
                "--entrypoint", "/bin/sh", "diploma-api:latest", "-c",
                ("pip install --quiet --disable-pip-version-check msgpack==1.1.2 "
                 "--target /probe/run/msgpack && "
                 "PYTHONPATH=/probe/product:/probe/run/msgpack python -B -m "
                 "managed_agent.receiver_cli --settings /probe/run/settings.json")],
               env, capture=True, timeout=90)
        time.sleep(4)
        invoke([*compose, "stop", "kafka"], env, capture=True, timeout=60)
        broker_stopped = True
        start_fluent(env, project, source, volume, fluent,
                     network=f"container:{name}")
        time.sleep(6)
        queued = queue_bytes(env, volume)
        before = broker_records(env, topic, seconds=2)
        invoke([*compose, "up", "-d", "--wait", "kafka"], env,
               capture=True, timeout=120)
        broker_stopped = False
        deadline = time.monotonic() + 55
        records: list[dict] = []
        while time.monotonic() < deadline:
            records = broker_records(env, topic, seconds=1)
            if len(records) >= 50:
                break
        logs = subprocess.run(["docker", "logs", name], env=env, text=True,
                              capture_output=True, check=False, timeout=20)
        print("Managed product receiver probe=" + json.dumps({
            "broker_before_recovery": len(before),
            "queue_during_outage_bytes": queued,
            "broker_after_recovery": len(records),
            "unique_ids": len({record["delivery_id"] for record in records}),
            "queue_after_recovery_bytes": queue_bytes(env, volume),
            "receiver_log_tail": (logs.stdout + logs.stderr).splitlines()[-8:],
        }), flush=True)
    finally:
        remove_fluent(env, fluent)
        invoke(["docker", "rm", "-f", name], env, capture=True)
        if broker_stopped:
            invoke([*compose, "up", "-d", "--wait", "kafka"], env,
                   capture=True, timeout=120)
        remove_volume(env, project, volume)
