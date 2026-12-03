"""Isolated SASL_SSL, SCRAM and write-only ACL gate for the product receiver."""

from __future__ import annotations

import json
import secrets
import subprocess
import sys
import time
from pathlib import Path

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import (
    AclBinding,
    AclOperation,
    AclPermissionType,
    AdminClient,
    NewTopic,
    ResourcePatternType,
    ResourceType,
    ScramCredentialInfo,
    ScramMechanism,
    UserScramCredentialUpsertion,
)
from managed_agent_prototype import (
    invoke,
    make_volume,
    queue_bytes,
    remove_volume,
    start_fluent,
    write_lines,
)
from managed_forward_prototype import config_for

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from managed_agent.identity import ensure_local_identity


def _client_config(env: dict[str, str], username: str, password: str) -> dict:
    return {"bootstrap.servers": env["KAFKA_TEST_BOOTSTRAP_SERVERS"],
            "security.protocol": "SASL_SSL", "sasl.mechanisms": "SCRAM-SHA-512",
            "ssl.ca.location": env["KAFKA_TEST_CA_FILE"],
            "ssl.endpoint.identification.algorithm": "https",
            "sasl.username": username, "sasl.password": password}


def _records(env: dict[str, str], topic: str, password: str) -> list[dict]:
    consumer = Consumer({**_client_config(env, "diploma-kafka-admin", password),
                         "group.id": "task51-tls-" + secrets.token_hex(8),
                         "auto.offset.reset": "earliest",
                         "enable.auto.commit": False})
    result: list[dict] = []
    try:
        consumer.assign([TopicPartition(topic, 0, 0)])
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            message = consumer.poll(0.2)
            if message is None:
                continue
            if message.error():
                raise RuntimeError("admin consumer failed")
            result.append({"value": json.loads(message.value()),
                           "delivery_id": dict(message.headers() or []).get(
                               "delivery_id", b"").decode()})
    finally:
        consumer.close()
    return result


def _delivery(config: dict, topic: str) -> object:
    producer = Producer({**config, "message.timeout.ms": 7000})
    outcomes: list[object] = []
    producer.produce(topic, b"acl-probe",
                     callback=lambda error, _: outcomes.append(error))
    producer.flush(10)
    if len(outcomes) != 1:
        raise RuntimeError("Kafka delivery callback missing")
    return outcomes[0]


def _must_deny(future, action: str) -> None:
    try:
        future.result(10)
    except KafkaException as error:
        if error.args[0].code() not in (KafkaError.TOPIC_AUTHORIZATION_FAILED,
                                        KafkaError.CLUSTER_AUTHORIZATION_FAILED):
            raise
    else:
        raise RuntimeError(f"write-only agent unexpectedly performed {action}")


def run_tls_probe(compose: list[str], env: dict[str, str],
                  project: str, run: Path) -> None:
    admin_password = Path(env["KAFKA_TEST_ADMIN_PASSWORD_FILE"]).read_text(
        encoding="utf-8").strip()
    admin_config = _client_config(env, "diploma-kafka-admin", admin_password)
    admin = AdminClient(admin_config)
    topic = "task51-tls-" + project.rsplit("_", 1)[-1]
    acl_topic = topic + "-acl"
    foreign = topic + "-foreign"
    for future in admin.create_topics([
            NewTopic(name, num_partitions=1, replication_factor=1)
            for name in (topic, acl_topic, foreign)]).values():
        future.result(20)
    principal = "task51-tls-agent-" + project.rsplit("_", 1)[-1]
    agent_password = secrets.token_urlsafe(40)
    password_file = run / "agent-tls-password"
    password_file.write_text(agent_password, encoding="utf-8")
    admin.alter_user_scram_credentials([
        UserScramCredentialUpsertion(
            principal, ScramCredentialInfo(ScramMechanism.SCRAM_SHA_512, 8192),
            agent_password.encode("utf-8"))])[principal].result(20)
    bindings = [AclBinding(ResourceType.TOPIC, name,
                           ResourcePatternType.LITERAL, "User:" + principal,
                           "*", AclOperation.WRITE, AclPermissionType.ALLOW)
                for name in (topic, acl_topic)]
    for future in admin.create_acls(bindings).values():
        future.result(20)
    agent_config = _client_config(env, principal, agent_password)
    if _delivery(agent_config, acl_topic) is not None:
        raise RuntimeError("assigned SASL_SSL write failed")
    denied = _delivery(agent_config, foreign)
    if denied is None or denied.code() != KafkaError.TOPIC_AUTHORIZATION_FAILED:
        raise RuntimeError("foreign topic write was not denied")
    reader = Consumer({**agent_config, "group.id": principal,
                       "auto.offset.reset": "earliest"})
    try:
        reader.subscribe([acl_topic])
        message = reader.poll(5)
        if (message is None or message.error() is None or
                message.error().code() not in (
                    KafkaError.TOPIC_AUTHORIZATION_FAILED,
                    KafkaError.GROUP_AUTHORIZATION_FAILED)):
            raise RuntimeError("agent read was not denied")
    finally:
        reader.close()
    agent_admin = AdminClient(agent_config)
    forbidden = topic + "-forbidden"
    _must_deny(agent_admin.create_topics([
        NewTopic(forbidden, num_partitions=1,
                 replication_factor=1)])[forbidden], "create topic")
    _must_deny(agent_admin.delete_topics([foreign])[foreign], "delete topic")
    forbidden_acl = AclBinding(ResourceType.TOPIC, foreign,
                               ResourcePatternType.LITERAL,
                               "User:" + principal, "*", AclOperation.WRITE,
                               AclPermissionType.ALLOW)
    _must_deny(agent_admin.create_acls([forbidden_acl])[forbidden_acl],
               "change ACL")
    root = run / "managed-tls-receiver"
    source = root / "source"
    receiver = root / "receiver"
    source.mkdir(parents=True)
    receiver.mkdir()
    (receiver / "tmp").mkdir()
    shared = ensure_local_identity(receiver, source / "receiver-ca.pem")
    wrong_ca = _delivery({**agent_config,
                          "ssl.ca.location": str(source / "receiver-ca.pem")},
                         acl_topic)
    if wrong_ca is None:
        raise RuntimeError("Kafka TLS accepted an unrelated CA")
    (receiver / "kafka-ca.pem").write_bytes(
        Path(env["KAFKA_TEST_CA_FILE"]).read_bytes())
    write_lines(source / "input.log", "tls", 0, 50)
    config_for(source, chunks=1, tag="forward.tls.product",
               flush_seconds="0.1", shared_key=shared)
    config_path = source / "fluent-bit.conf"
    config = config_path.read_text(encoding="utf-8")
    config = config.replace("Host receiver", "Host 127.0.0.1")
    config = config.replace("    tls.ca_file",
                            "    tls.vhost localhost\n    tls.ca_file")
    config_path.write_text(config, encoding="utf-8")
    settings = {
        "port": 24224, "cert": "/probe/run/receiver.pem",
        "key": "/probe/run/receiver.key",
        "shared_key_file": "/probe/run/shared.key",
        "topics": {"forward.tls.product": topic},
        "kafka": {"bootstrap.servers": "kafka:9092",
                  "security.protocol": "SASL_SSL",
                  "ssl.ca.location": "/probe/run/kafka-ca.pem",
                  "ssl.endpoint.identification.algorithm": "https",
                  "sasl.mechanisms": "SCRAM-SHA-512",
                  "sasl.username": principal,
                  "password_file": "/probe/agent-password",
                  "acks": "all", "message.timeout.ms": 10000}}
    (receiver / "settings.json").write_text(json.dumps(settings), encoding="utf-8")
    name = f"{project}-tls-receiver"
    fluent = f"{project}-tls-fluent"
    volume = f"{project}_tls_fluent_state"
    try:
        make_volume(env, project, volume)
        invoke(["docker", "run", "-d", "--name", name,
                "--label", f"diploma.prototype.project={project}",
                "--network", f"{project}_internal", "--memory", "256m",
                "--mount", f"type=bind,source={Path(__file__).resolve().parent.parent},target=/probe/product,readonly",
                "--mount", f"type=bind,source={receiver.resolve()},target=/probe/run",
                "--mount", f"type=bind,source={password_file.resolve()},target=/probe/agent-password,readonly",
                "--entrypoint", "/bin/sh", "diploma-api:latest", "-c",
                ("pip install --quiet --disable-pip-version-check --no-cache-dir "
                 "msgpack==1.1.2 --target /probe/run/msgpack && "
                 "PYTHONPATH=/probe/product:/probe/run/msgpack python -B -m "
                 "managed_agent.receiver_cli --settings /probe/run/settings.json")],
               env, capture=True, timeout=90)
        time.sleep(4)
        start_fluent(env, project, source, volume, fluent,
                     network=f"container:{name}")
        deadline = time.monotonic() + 50
        records: list[dict] = []
        while time.monotonic() < deadline:
            records = _records(env, topic, admin_password)
            if len(records) >= 50:
                break
        if (len(records) != 50 or
                len({row["delivery_id"] for row in records}) != 50 or
                any(set(row["value"]) != {"timestamp", "log"} for row in records)):
            raise RuntimeError("SASL_SSL product receiver delivery mismatch")
        print("Managed TLS receiver=" + json.dumps({
            "protocol": "SASL_SSL", "records": len(records),
            "unique_ids": len({row["delivery_id"] for row in records}),
            "wrong_ca_rejected": True,
            "foreign_write_denied": True, "read_denied": True,
            "admin_create_delete_acl_denied": True,
            "queue_bytes": queue_bytes(env, volume)}),
              flush=True)
    finally:
        for container in (fluent, name):
            inspect = subprocess.run(["docker", "inspect", "--type", "container",
                                      container], env=env, text=True,
                                     capture_output=True, check=False)
            if inspect.returncode == 0:
                details = json.loads(inspect.stdout)
                if (len(details) != 1 or
                        details[0]["Config"]["Labels"].get(
                            "diploma.prototype.project") != project):
                    raise RuntimeError("TLS probe container ownership mismatch")
                invoke(["docker", "rm", "-f", details[0]["Id"]], env,
                       capture=True)
        remove_volume(env, project, volume)
