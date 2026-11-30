"""TASK-46 baseline on the existing isolated development end-to-end stack.

Call ``run_ingest_baseline`` after Compose readiness and Kafka metadata checks.
Each invocation owns one input case, one Compose project, and only files below
the runner's ``.test_runs/runs/<id>`` directory. The caller owns Compose cleanup.
The single ``INGEST_BASELINE_RESULT`` line is the durable measurement artifact;
the runner removes the run directory after printing it.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import http.cookiejar
import json
import math
import os
import re
import secrets
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path
from threading import Event, Thread
from typing import Any
from uuid import UUID, uuid4

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "scripts" / "fixtures" / "iis_w3c_3000.log"
WARMUP_SECONDS = 30
MEASURE_SECONDS = 120
DRAIN_SECONDS = 300
SAMPLE_INTERVAL_SECONDS = 5
STORAGE_OBSERVE_SECONDS = 120
STORAGE_SAMPLE_SECONDS = 15
API_POLL_SECONDS = 2
CASES = ("single10", "single30", "triple10", "mixed", "restart",
         "single350", "triple350", "mixed350")
THROUGHPUT_CASES = {"single350", "triple350", "mixed350"}
THROUGHPUT_FILE_ROWS = 500000
_LINUX_TOPIC_ID_SCRIPT = """\
import json
import os
import sys
from pathlib import Path
from confluent_kafka import KafkaException, version
from confluent_kafka.admin import AdminClient, _TopicCollection

name = sys.argv[1]
options = {
    'bootstrap.servers': 'kafka:9092',
    'security.protocol': os.environ['KAFKA_SECURITY_PROTOCOL'],
    'sasl.mechanisms': 'SCRAM-SHA-512',
    'sasl.username': os.environ['KAFKA_RUNTIME_USERNAME'],
    'sasl.password': Path(os.environ['KAFKA_RUNTIME_PASSWORD_FILE']).read_text().strip(),
    'allow.auto.create.topics': False,
}
if os.environ.get('KAFKA_CA_FILE'):
    options['ssl.ca.location'] = os.environ['KAFKA_CA_FILE']
client = AdminClient(options)
metadata = client.list_topics(topic=name, timeout=8)
entry = metadata.topics.get(name)
entry_error = entry.error if entry is not None else None
error_code = entry_error.code() if entry_error is not None else None
metadata_count = len(entry.partitions) if entry is not None and error_code in (None, 0) else None
topic_id = None
partition_count = None
if metadata_count is not None:
    try:
        description = client.describe_topics(_TopicCollection([name]), request_timeout=8)[name].result(8)
    except KafkaException as error:
        cause = error.args[0] if error.args else None
        error_code = cause.code() if cause else None
    else:
        topic_id = str(description.topic_id)
        partition_count = len(description.partitions)
print(json.dumps({
    'topic': name,
    'cluster_id': metadata.cluster_id,
    'metadata_partition_count': metadata_count,
    'partition_count': partition_count,
    'topic_id': topic_id,
    'error_code': error_code,
    'confluent_version': version(),
}, separators=(',', ':')))
"""


def _iis_rule() -> dict[str, Any]:
    """The project's IIS template adapted to this fixture's literal 14 #Fields.

    The UI template includes a referer column, which the shared synthetic
    fixture does not. Parsing the actual columns preserves event time and rid.
    """
    return {
        "format_version": 1,
        "variants": [
            {
                "key": "iis_w3c_baseline",
                "priority": 10,
                "when": {"kind": "regex", "value": r"^[0-9]{4}-[0-9]{2}-[0-9]{2} "},
                "blocks": [
                    {
                        "key": "columns",
                        "kind": "columns",
                        "candidates": [
                            {
                                "delimiter": " ",
                                "columns": [
                                    "date",
                                    "time",
                                    "server_ip",
                                    "method",
                                    "path",
                                    "query",
                                    "port",
                                    "username",
                                    "client_ip",
                                    "agent",
                                    "status",
                                    "substatus",
                                    "win32",
                                    "duration",
                                ],
                            }
                        ],
                    },
                    {
                        "key": "event_time",
                        "kind": "map_ecs",
                        "target": "@timestamp",
                        "source": {
                            "refs": ["columns.date", "columns.time"],
                            "join": " ",
                        },
                        "transform": {
                            "date_format": "%Y-%m-%d %H:%M:%S",
                            "timezone": "UTC",
                        },
                        "required": True,
                    },
                    {
                        "key": "client",
                        "kind": "map_ecs",
                        "target": "source.ip",
                        "source": {"ref": "columns.client_ip"},
                        "required": True,
                    },
                    {
                        "key": "method",
                        "kind": "map_ecs",
                        "target": "http.request.method",
                        "source": {"ref": "columns.method"},
                        "required": True,
                    },
                    {
                        "key": "status",
                        "kind": "map_ecs",
                        "target": "http.response.status_code",
                        "source": {"ref": "columns.status"},
                        "required": True,
                    },
                    {
                        "key": "rid",
                        "kind": "map_ecs",
                        "target": "url.query",
                        "source": {"ref": "columns.query"},
                        "required": True,
                    },
                    {
                        "key": "message",
                        "kind": "map_ecs",
                        "target": "message",
                        "source": {"ref": "log"},
                        "required": True,
                    },
                ],
            }
        ],
    }


def _fixture_info() -> dict[str, Any]:
    with FIXTURE.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    with FIXTURE.open(encoding="utf-8") as stream:
        lines = stream.readlines()
    headers = [line for line in lines if line.startswith("#")]
    events = [line for line in lines if line and not line.startswith("#")]
    if (
        len(headers) != 4
        or len(events) != 3000
        or any("rid=" not in line for line in events)
    ):
        raise RuntimeError(
            "The shared synthetic IIS fixture no longer has 4 headers and 3000 events"
        )
    return {
        "bytes": FIXTURE.stat().st_size,
        "sha256": digest,
        "header_lines": len(headers),
        "event_lines": len(events),
    }


def _case_plan(case: str) -> list[tuple[str, int, bool]]:
    if case == "single10":
        return [("current1", 10, False)]
    if case == "single30":
        return [("current1", 30, False)]
    if case == "triple10":
        return [(f"current{index}", 10, False) for index in range(1, 4)]
    if case == "mixed":
        return [("current1", 10, False), ("existing_file", 0, True)]
    if case == "restart":
        return [("current1", 10, False)]
    if case == "single350":
        return [("current1", 360, False)]
    if case == "triple350":
        return [(f"current{index}", 120, False) for index in range(1, 4)]
    if case == "mixed350":
        return [("current1", 360, False), ("existing_file", 0, True)]
    raise ValueError(f"Unsupported ingest baseline case: {case}")


def _percentiles(values: list[float]) -> dict[str, float | int | None]:
    if not values:
        return {"n": 0, "p50": None, "p95": None, "max": None}
    ordered = sorted(values)
    return {
        "n": len(values),
        "p50": round(statistics.median(ordered), 3),
        "p95": round(ordered[math.ceil(0.95 * len(ordered)) - 1], 3),
        "max": round(ordered[-1], 3),
    }


class _Api:
    def __init__(self, env: dict[str, str]) -> None:
        port = env["PROXY_BIND"].rsplit(":", 2)[1]
        self.origin = f"http://127.0.0.1:{port}"
        self.cookies = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(
            urllib.request.HTTPCookieProcessor(self.cookies)
        )
        self.csrf: str | None = None

    def request(
        self,
        method: str,
        path: str,
        data: dict | None = None,
        *,
        idempotent: bool = False,
        timeout: float = 20,
    ) -> dict:
        headers: dict[str, str] = {}
        payload = (
            None if data is None else json.dumps(data, separators=(",", ":")).encode()
        )
        if payload is not None:
            headers["Content-Type"] = "application/json"
        if method not in {"GET", "HEAD"} and self.csrf is not None:
            headers["X-CSRF-Token"] = self.csrf
        if idempotent:
            headers["Idempotency-Key"] = str(uuid4())
        request = urllib.request.Request(
            self.origin + "/api/v1" + path, data=payload, headers=headers, method=method
        )
        try:
            with self.opener.open(request, timeout=timeout) as response:
                body = response.read()
        except urllib.error.HTTPError as error:
            try:
                decoded = json.loads(error.read())
                code = decoded.get("code") or decoded.get("error", {}).get("code", "unknown")
            except (ValueError, AttributeError):
                code = "unknown"
            raise RuntimeError(
                f"API {method} {path} failed with HTTP {error.code}, code={code}"
            ) from None
        return json.loads(body) if body else {}

    def login(self, username: str, password: str) -> None:
        response = self.request(
            "POST", "/auth/local/login", {"username": username, "password": password}
        )
        self.csrf = response["csrf_token"]


@dataclass
class _Input:
    name: str
    rate: int
    existing_file: bool
    topic: str
    source_id: str
    agent_id: str
    username: str = field(repr=False)
    password: str = field(repr=False)
    path: Path = field(repr=False)
    state_dir: Path = field(repr=False)
    config_path: Path = field(repr=False)
    topic_identity: str | None = None
    host_topic_identity_diagnostic: str | None = None
    container: str | None = None
    submitted: int = 0
    schedule_lag_ms: list[float] = field(default_factory=list, repr=False)
    appearance_mono: list[float] = field(default_factory=list, repr=False)
    expected_file_rows: int = 3000


@dataclass
class _ApiSample:
    source_id: str
    input_name: str
    rid: str
    line: str = field(repr=False)
    appeared_at: str = ""
    appeared_mono: float = 0.0
    first_seen_at: str | None = None
    latency_seconds: float | None = None
    attempts: int = 0
    last_poll_mono: float = 0.0
    last_absent_mono: float | None = None
    last_absent_at: str | None = None
    poll_gaps_seconds: list[float] = field(default_factory=list, repr=False)


def _create_admin(command: Callable, env: dict[str, str]) -> tuple[str, str]:
    username = "task46admin"
    password = secrets.token_urlsafe(24)
    local_env = {
        **env,
        "TASK46_ADMIN_PASSWORD": password,
        "DATABASE_URL": env["TEST_DATABASE_URL"],
        "ENVIRONMENT": "development",
    }
    create = (
        "import os,app.cli as cli; "
        "cli.getpass.getpass=lambda prompt: os.environ['TASK46_ADMIN_PASSWORD']; "
        "raise SystemExit(cli.create_admin('task46admin','Task 46 admin'))"
    )
    command([sys.executable, "-c", create], env=local_env, cwd=ROOT / "backend")
    return username, password


def _wait_for_agent_ready(
    api: _Api,
    agent: dict[str, Any],
    name: str,
    *,
    timeout_seconds: float = 180,
    clock: Callable[[], float] | None = None,
    sleep: Callable[[float], None] | None = None,
) -> dict[str, Any]:
    """Wait for the registration operation and its agent/topic state together."""
    clock = clock or time.monotonic
    sleep = sleep or time.sleep
    operation_id = agent.get("operation_id")
    if not operation_id:
        raise RuntimeError(f"Agent registration operation is missing for {name}")
    agent_id = agent["id"]
    deadline = clock() + timeout_seconds
    operation: dict[str, Any] = {}

    def state_detail() -> str:
        return (
            f"agent={agent.get('state')}, "
            f"topics={[topic.get('state') for topic in agent.get('topics', [])]}, "
            f"operation={operation.get('state')}, attempts={operation.get('attempts')}, "
            f"safe_error={agent.get('safe_error')}, "
            f"operation_error={operation.get('safe_error')}"
        )

    def remaining_timeout() -> float:
        remaining = deadline - clock()
        if remaining <= 0:
            raise RuntimeError(
                f"Agent provisioning timed out after {timeout_seconds:g}s for {name}: {state_detail()}"
            )
        return min(20.0, remaining)

    while True:
        operation = api.request(
            "GET",
            f"/agents/{agent_id}/operations/{operation_id}",
            timeout=remaining_timeout(),
        )
        agent = api.request("GET", f"/agents/{agent_id}", timeout=remaining_timeout())
        remaining_timeout()
        operation_state = operation.get("state")
        if agent.get("state") in {"revoked", "revocation_pending"}:
            raise RuntimeError(
                f"Agent provisioning was revoked for {name}: {state_detail()}"
            )
        if operation_state == "failed":
            raise RuntimeError(
                f"Agent provisioning failed for {name}: {state_detail()}"
            )
        if operation_state not in {"pending", "running", "retry", "succeeded"}:
            raise RuntimeError(
                f"Agent provisioning has an unknown operation state for {name}: {state_detail()}"
            )
        topics = agent.get("topics", [])
        if (
            operation_state == "succeeded"
            and agent.get("state") == "ready"
            and len(topics) == 1
            and topics[0].get("state") == "ready"
        ):
            return agent
        sleep(min(1.0, remaining_timeout()))


def _precreate_topic(
    name: str,
    env: dict[str, str],
    *,
    admin_client: Any | None = None,
    clock: Callable[[], float] | None = None,
    sleep: Callable[[float], None] | None = None,
) -> dict[str, Any]:
    """Create an isolated 3-partition topic before agent registration.

    A failed create result is never retried or interpreted as ownership. The
    whole Compose Kafka volume belongs to this run and is removed by its caller.
    """
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic, _TopicCollection

    clock = clock or time.monotonic
    sleep = sleep or time.sleep
    if admin_client is None:
        options = {
            "bootstrap.servers": env["KAFKA_TEST_BOOTSTRAP_SERVERS"],
            "security.protocol": env["KAFKA_TEST_SECURITY_PROTOCOL"],
            "sasl.mechanisms": "SCRAM-SHA-512",
            "sasl.username": "diploma-kafka-admin",
            "sasl.password": Path(env["KAFKA_TEST_ADMIN_PASSWORD_FILE"])
            .read_text(encoding="utf-8")
            .strip(),
            "allow.auto.create.topics": False,
        }
        if env.get("KAFKA_TEST_CA_FILE"):
            options["ssl.ca.location"] = env["KAFKA_TEST_CA_FILE"]
        admin_client = AdminClient(options)

    before = admin_client.list_topics(timeout=15)
    cluster_id = before.cluster_id
    if not cluster_id:
        raise RuntimeError(f"Kafka cluster identity unavailable before creating {name}")
    if name in before.topics:
        raise RuntimeError(f"Kafka topic already exists before this case: {name}")
    try:
        futures = admin_client.create_topics(
            [NewTopic(name, num_partitions=3, replication_factor=1)],
            request_timeout=15,
        )
        futures[name].result(15)
    except Exception as error:
        cause = (
            error.args[0] if isinstance(error, KafkaException) and error.args else None
        )
        code = cause.code() if cause is not None else None
        raise RuntimeError(
            f"Kafka topic creation was not confirmed for {name}; error_code={code}"
        ) from error

    deadline = clock() + 30
    last_identity: str | None = None

    def metadata_timeout() -> float:
        remaining = deadline - clock()
        if remaining <= 0:
            raise RuntimeError(
                f"Kafka topic metadata timed out after creation: {name}; "
                f"last_topic_id={last_identity!r}"
            )
        return min(5.0, remaining)

    while True:
        metadata = admin_client.list_topics(timeout=metadata_timeout())
        if metadata.cluster_id != cluster_id:
            raise RuntimeError(f"Kafka cluster identity changed while creating {name}")
        current = metadata.topics.get(name)
        if current is not None:
            error = getattr(current, "error", None)
            code = error.code() if error is not None else 0
            if code not in (0, KafkaError.UNKNOWN_TOPIC_OR_PART):
                raise RuntimeError(
                    f"Kafka topic metadata failed for {name}; error_code={code}"
                )
            if code == 0:
                if len(current.partitions) != 3:
                    raise RuntimeError(
                        f"Kafka topic partition count differs from three: {name}"
                    )
                try:
                    described = admin_client.describe_topics(
                        _TopicCollection([name]), request_timeout=metadata_timeout()
                    )[name].result(metadata_timeout())
                except KafkaException as error:
                    cause = error.args[0] if error.args else None
                    if (
                        cause is None
                        or cause.code() != KafkaError.UNKNOWN_TOPIC_OR_PART
                    ):
                        raise RuntimeError(
                            f"Kafka topic identity query failed for {name}; "
                            f"error_code={cause.code() if cause is not None else None}"
                        ) from error
                else:
                    metadata_timeout()
                    identity = str(described.topic_id)
                    last_identity = identity
                    if len(described.partitions) != 3:
                        raise RuntimeError(
                            f"Kafka topic identity or partitions differ: {name}"
                        )
                    return {
                        "host_topic_identity_diagnostic": identity,
                        "partition_count": 3,
                        "cluster_identity": cluster_id,
                    }
        sleep(min(1.0, max(0.0, deadline - clock())))


def _topic_id_bytes(value: str) -> bytes:
    """Compare standard/URL-safe Kafka base64 and UUID text by exact 128 bits."""
    if not isinstance(value, str):
        raise TypeError("Kafka topic ID must be text")
    try:
        return UUID(value).bytes
    except ValueError:
        pass
    standard = re.fullmatch(r"[A-Za-z0-9+/]{22}", value) is not None
    urlsafe = re.fullmatch(r"[A-Za-z0-9_-]{22}", value) is not None
    if not standard and not urlsafe:
        raise ValueError("Kafka topic ID is neither UUID text nor Kafka base64")
    try:
        decoded = base64.b64decode(
            value + "==",
            altchars=b"-_" if urlsafe and not standard else None,
            validate=True,
        )
    except (ValueError, binascii.Error) as error:
        raise ValueError("Kafka topic ID has invalid base64") from error
    encoded = (
        (base64.b64encode(decoded) if standard else base64.urlsafe_b64encode(decoded))
        .decode("ascii")
        .rstrip("=")
    )
    if len(decoded) != 16 or encoded != value:
        raise ValueError("Kafka topic ID is not canonical 128-bit base64")
    return decoded


def _linux_topic_identity(
    name: str,
    cluster_id: str,
    compose: list[str],
    env: dict[str, str],
    command: Callable,
    *,
    clock: Callable[[], float] | None = None,
    sleep: Callable[[float], None] | None = None,
) -> dict[str, Any]:
    """Read the exact broker topic ID through the Linux API image's reader."""
    from confluent_kafka import KafkaError

    clock = clock or time.monotonic
    sleep = sleep or time.sleep
    deadline = clock() + 30
    last_topic_id: str | None = None
    while True:
        remaining = deadline - clock()
        if remaining <= 0:
            raise RuntimeError(
                f"Linux broker topic ID did not become ready for {name}; "
                f"last_topic_id={last_topic_id!r}"
            )
        output = command(
            [
                *compose,
                "exec",
                "-T",
                "api",
                "python",
                "-B",
                "-c",
                _LINUX_TOPIC_ID_SCRIPT,
                name,
            ],
            env=env,
            capture=True,
            timeout=min(20.0, remaining),
        )
        try:
            observed = json.loads(output.strip())
        except (TypeError, ValueError) as error:
            raise RuntimeError(
                f"Linux broker topic ID query returned invalid JSON for {name}"
            ) from error
        if not isinstance(observed, dict) or observed.get("topic") != name:
            raise RuntimeError(
                f"Linux broker topic ID query returned another topic: {name}"
            )
        if observed.get("cluster_id") != cluster_id:
            raise RuntimeError(f"Linux broker cluster identity differs for {name}")
        error_code = observed.get("error_code")
        if error_code not in (None, 0, KafkaError.UNKNOWN_TOPIC_OR_PART):
            raise RuntimeError(
                f"Linux broker topic ID query failed for {name}; error_code={error_code}"
            )
        metadata_count = observed.get("metadata_partition_count")
        partition_count = observed.get("partition_count")
        if metadata_count is not None and metadata_count != 3:
            raise RuntimeError(
                f"Linux broker metadata partition count differs for {name}"
            )
        if partition_count is not None and partition_count != 3:
            raise RuntimeError(
                f"Linux broker described partition count differs for {name}"
            )
        last_topic_id = observed.get("topic_id")
        if last_topic_id is not None:
            try:
                identity = _topic_id_bytes(last_topic_id)
            except (TypeError, ValueError) as error:
                raise RuntimeError(
                    f"Linux broker topic ID has an invalid representation for {name}: "
                    f"{last_topic_id!r}"
                ) from error
            if identity != bytes(16):
                if metadata_count != 3 or partition_count != 3:
                    raise RuntimeError(
                        f"Linux broker topic ID lacks three confirmed partitions for {name}"
                    )
                if deadline - clock() <= 0:
                    raise RuntimeError(
                        f"Linux broker topic ID query exceeded deadline for {name}"
                    )
                return observed
        sleep(min(1.0, max(0.0, deadline - clock())))


def _prepare_inputs(
    api: _Api,
    run: Path,
    project: str,
    plan: list[tuple[str, int, bool]],
    env: dict[str, str],
    compose: list[str],
    command: Callable,
    *,
    throughput: bool = False,
) -> list[_Input]:
    connection = api.request(
        "POST",
        "/kafka-connections",
        {
            "name": "TASK-46 isolated Kafka",
            "bootstrap_servers": ["kafka:9092"],
        },
    )
    normalizer = api.request(
        "POST",
        "/normalizers",
        {
            "name": "TASK-46 synthetic IIS W3C",
            "rule": _iis_rule(),
        },
    )
    paths = run / "ingest-inputs"
    paths.mkdir()
    sources: list[_Input] = []
    for index, (name, rate, existing_file) in enumerate(plan, 1):
        topic = f"task46-{project.rsplit('_', 1)[-1]}-{index}"
        precreated = _precreate_topic(topic, env)
        verified = _linux_topic_identity(
            topic, precreated["cluster_identity"], compose, env, command
        )
        agent = api.request(
            "POST",
            "/agents",
            {
                "name": f"TASK-46 {name}",
                "topics": [
                    {
                        "connection_id": connection["id"],
                        "topic_name": topic,
                        "action": "attach",
                    }
                ],
            },
            idempotent=True,
        )
        agent = _wait_for_agent_ready(api, agent, name)
        assigned = agent["topics"][0]
        try:
            assigned_bytes = _topic_id_bytes(assigned["topic_identity"])
            verified_bytes = _topic_id_bytes(verified["topic_id"])
            same_identity = (
                assigned_bytes != bytes(16) and assigned_bytes == verified_bytes
            )
        except (TypeError, ValueError):
            same_identity = False
        if assigned["topic_name"] != topic or not same_identity:
            from confluent_kafka import version as kafka_version

            raise RuntimeError(
                f"Agent topic identity differs from precreated topic: {name}; "
                f"host_id_untrusted={precreated['host_topic_identity_diagnostic']!r}, "
                f"linux_id={verified['topic_id']!r}, "
                f"assigned_id={assigned['topic_identity']!r}, "
                f"cluster_id={precreated['cluster_identity']!r}, "
                f"host_confluent_version={kafka_version()!r}, "
                f"linux_confluent_version={verified.get('confluent_version')!r}"
            )
        source_id = assigned["source_id"]
        credential = api.request("POST", f"/agents/{agent['id']}/credentials/claim")
        api.request(
            "PUT",
            f"/sources/{source_id}/normalizer",
            {"normalizer_id": normalizer["id"]},
        )
        api.request("POST", f"/sources/{source_id}/enable")
        input_path = paths / f"{name}.log"
        if existing_file:
            if throughput:
                from generate_iis_test_log import DEFAULT_START, FIELDS, line_for

                with input_path.open("w", encoding="utf-8", newline="\n") as stream:
                    stream.write("#Software: Synthetic IIS W3C test fixture\n")
                    stream.write("#Version: 1.0\n")
                    stream.write(f"#Date: {DEFAULT_START:%Y-%m-%d %H:%M:%S}\n")
                    stream.write(f"#Fields: {FIELDS}\n")
                    for row in range(THROUGHPUT_FILE_ROWS):
                        stream.write(line_for(row, DEFAULT_START, 7200))
            else:
                input_path.write_bytes(FIXTURE.read_bytes())
        else:
            input_path.write_bytes(b"")
        state_dir = run / f"ingest-state-{index}"
        state_dir.mkdir()
        sources.append(
            _Input(
                name,
                rate,
                existing_file,
                topic,
                source_id,
                agent["id"],
                credential["username"],
                credential["password"],
                input_path,
                state_dir,
                run / f"ingest-fluent-bit-{index}.conf",
                topic_identity=verified["topic_id"],
                host_topic_identity_diagnostic=precreated[
                    "host_topic_identity_diagnostic"
                ],
                expected_file_rows=THROUGHPUT_FILE_ROWS if throughput and existing_file else 3000,
            )
        )
    return sources


def _fluent_bit_config(source: _Input, env: dict[str, str]) -> str:
    if any(char.isspace() for char in (source.username + source.password)):
        raise RuntimeError(
            "Agent credentials cannot be represented in Fluent Bit config"
        )
    return "\n".join(
        [
            "[SERVICE]",
            "    Flush 1",
            "    Log_Level info",
            "",
            "[INPUT]",
            "    Name tail",
            "    Tag diploma.agent.1",
            "    Path /inputs/" + source.path.name,
            f"    DB /var/lib/fluent-bit/{source.topic}-t.db",
            "    Read_from_Head On",
            "",
            "[FILTER]",
            "    Name record_modifier",
            "    Match diploma.agent.1",
            "    Allowlist_key log",
            "",
            "[OUTPUT]",
            "    Name kafka",
            "    Match diploma.agent.1",
            f"    Brokers {env['KAFKA_PUBLIC_HOST']}:{env['KAFKA_HOST_PORT']}",
            f"    Topics {source.topic}",
            "    Format json",
            "    Timestamp_Key timestamp",
            "    Timestamp_Format iso8601",
            "    rdkafka.security.protocol SASL_PLAINTEXT",
            "    rdkafka.sasl.mechanisms SCRAM-SHA-512",
            f"    rdkafka.sasl.username {source.username}",
            f"    rdkafka.sasl.password {source.password}",
            "",
        ]
    )


def _start_agent(
    source: _Input,
    compose: list[str],
    project: str,
    env: dict[str, str],
    command: Callable,
) -> None:
    kafka = command([*compose, "ps", "-q", "kafka"], env=env, capture=True).strip()
    if not kafka:
        raise RuntimeError("The isolated Kafka container is unavailable")
    source.config_path.write_text(_fluent_bit_config(source, env), encoding="utf-8")
    source.config_path.chmod(0o600)
    name = f"{project}_ingest_{source.name}"
    source.container = name
    command(
        [
            "docker",
            "run",
            "-d",
            "--name",
            name,
            "--label",
            f"task46.project={project}",
            "--memory",
            "256m",
            "--cpus",
            "1",
            "--network",
            f"container:{kafka}",
            "-v",
            f"{source.config_path.resolve()}:/test/fluent-bit.conf:ro",
            "-v",
            f"{source.path.parent.resolve()}:/inputs:ro",
            "-v",
            f"{source.state_dir.resolve()}:/var/lib/fluent-bit",
            "fluent/fluent-bit:4.2.3",
            "-c",
            "/test/fluent-bit.conf",
        ],
        env=env,
    )


def _stop_agent(
    source: _Input, project: str, env: dict[str, str], command: Callable
) -> None:
    if source.container is None:
        return
    result = subprocess.run(
        [
            "docker",
            "inspect",
            "--format",
            '{{index .Config.Labels "task46.project"}}',
            source.container,
        ],
        cwd=ROOT,
        env=env,
        text=True,
        capture_output=True,
        check=False,
    )
    if result.returncode:
        return  # Already removed; the runner's inventory check will confirm.
    if result.stdout.strip() != project:
        raise RuntimeError(
            f"Refusing to remove an unowned Fluent Bit container: {source.container}"
        )
    command(["docker", "rm", "-f", source.container], env=env)
    source.container = None


def _kafka_positions(inputs: list[_Input], env: dict[str, str]) -> dict[str, Any]:
    from confluent_kafka import Consumer, TopicPartition

    password = (
        Path(env["KAFKA_TEST_ADMIN_PASSWORD_FILE"]).read_text(encoding="utf-8").strip()
    )
    result: dict[str, Any] = {}
    for item in inputs:
        client = Consumer(
            {
                "bootstrap.servers": env["KAFKA_TEST_BOOTSTRAP_SERVERS"],
                "security.protocol": env["KAFKA_TEST_SECURITY_PROTOCOL"],
                "sasl.mechanisms": "SCRAM-SHA-512",
                "sasl.username": "diploma-kafka-admin",
                "sasl.password": password,
                "group.id": f"diploma-source-{item.source_id}",
                "enable.auto.commit": False,
            }
        )
        try:
            metadata = client.list_topics(topic=item.topic, timeout=8)
            topic = metadata.topics.get(item.topic)
            if topic is None or (topic.error is not None and topic.error.code() != 0):
                raise RuntimeError(f"Kafka metadata unavailable for {item.name}")
            parts = []
            requested = [
                TopicPartition(item.topic, partition)
                for partition in sorted(topic.partitions)
            ]
            committed, retries = _retry_coordinator(
                lambda remaining, client=client, requested=requested: client.committed(
                    requested, timeout=min(8, remaining)
                ),
            )
            for wanted, confirmed in zip(requested, committed, strict=True):
                low, high = client.get_watermark_offsets(
                    wanted, timeout=8, cached=False
                )
                parts.append(
                    {
                        "partition": wanted.partition,
                        "low": low,
                        "high": high,
                        "committed_next": confirmed.offset
                        if confirmed.offset >= 0
                        else None,
                    }
                )
            result[item.name] = {
                "source_id": item.source_id,
                "topic": item.topic,
                "partitions": parts,
                "coordinator_query_retries": retries,
            }
        finally:
            client.close()
    return result


def _retry_coordinator(
    operation: Callable[[float], Any],
    *,
    deadline_seconds: float = 20,
    initial_backoff: float = 0.25,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> tuple[Any, int]:
    """Retry only Kafka's short-lived new-group coordinator handoff.

    Other broker/auth/transport failures remain visible to the caller. The
    deadline bounds the observer itself, including backoff and RPC timeout.
    """
    from confluent_kafka import KafkaError, KafkaException

    retryable = {
        KafkaError.NOT_COORDINATOR,
        KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
        KafkaError.COORDINATOR_NOT_AVAILABLE,
    }
    deadline = clock() + deadline_seconds
    retries = 0
    last_code = None
    while True:
        remaining = deadline - clock()
        if remaining <= 0:
            raise RuntimeError(
                f"Kafka coordinator query exceeded observer deadline; last_code={last_code}"
            )
        try:
            return operation(remaining), retries
        except KafkaException as error:
            cause = error.args[0] if error.args else None
            code = cause.code() if cause is not None else None
            if code not in retryable:
                raise
            last_code = code
            remaining = deadline - clock()
            if remaining <= 0:
                raise RuntimeError(
                    f"Kafka coordinator query exceeded observer deadline; last_code={last_code}"
                ) from error
            delay = min(initial_backoff * (2 ** min(retries, 4)), 2.0, remaining)
            retries += 1
            sleep(delay)


_RELATIONS = (
    "logs.parsed_logs",
    "logs.processed_kafka_records",
    "logs.processing_errors",
    "logs.availability_markers",
    "logs.event_archive_parts",
    "logs.event_archive_frames",
    "logs.event_archive_events",
    "logs.event_archive_failures",
)


def _database_snapshot(engine, inputs: list[_Input], *, archive_metrics: bool = False) -> dict[str, Any]:
    from sqlalchemy import text

    result: dict[str, Any] = {"sources": {}, "relations": {}}
    with engine.connect() as connection:
        result["database_bytes"] = connection.execute(
            text("SELECT pg_database_size(current_database())")
        ).scalar_one()
        for relation in _RELATIONS:
            sizes = connection.execute(
                text(
                    "SELECT pg_relation_size(CAST(:relation AS regclass)), "
                    "pg_indexes_size(CAST(:relation AS regclass)), "
                    "pg_total_relation_size(CAST(:relation AS regclass))"
                ),
                {"relation": relation},
            ).one()
            result["relations"][relation] = {
                "heap_bytes": sizes[0],
                "indexes_bytes": sizes[1],
                "total_bytes": sizes[2],
                "other_bytes": sizes[2] - sizes[0] - sizes[1],
            }
            if archive_metrics:
                statistics = connection.execute(text(
                    "SELECT n_live_tup, n_dead_tup, n_tup_ins, n_tup_del, "
                    "autovacuum_count, last_autovacuum "
                    "FROM pg_stat_user_tables WHERE relid = CAST(:relation AS regclass)"
                ), {"relation": relation}).one()
                result["relations"][relation]["statistics"] = dict(zip(
                    ("live_estimate", "dead_estimate", "inserted", "deleted",
                     "autovacuum_count", "last_autovacuum"), statistics, strict=True))
        for item in inputs:
            records = (
                connection.execute(
                    text(
                        "SELECT result_status, kafka_partition, count(*) AS n, "
                        "min(kafka_offset) AS min_offset, max(kafka_offset) AS max_offset "
                        "FROM logs.processed_kafka_records WHERE source_id=:source_id "
                        "GROUP BY result_status, kafka_partition"
                    ),
                    {"source_id": item.source_id},
                )
                .mappings()
                .all()
            )
            status_counts: dict[str, int] = {}
            partitions: dict[int, dict[str, Any]] = {}
            for record in records:
                status = record["result_status"]
                part = record["kafka_partition"]
                count = record["n"]
                status_counts[status] = status_counts.get(status, 0) + count
                info = partitions.setdefault(
                    part, {"count": 0, "min_offset": None, "max_offset": None}
                )
                info["count"] += count
                info["min_offset"] = (
                    min(record["min_offset"], info["min_offset"])
                    if info["min_offset"] is not None
                    else record["min_offset"]
                )
                info["max_offset"] = (
                    max(record["max_offset"], info["max_offset"])
                    if info["max_offset"] is not None
                    else record["max_offset"]
                )
            for info in partitions.values():
                info["contiguous_observed"] = (
                    info["count"] == info["max_offset"] - info["min_offset"] + 1
                )
                info["durable_next_if_contiguous"] = (
                    info["max_offset"] + 1 if info["contiguous_observed"] else None
                )
            event_counts = connection.execute(
                text(
                    "SELECT normalization_status, count(*) FROM logs.parsed_logs "
                    "WHERE source_id=:source_id GROUP BY normalization_status"
                ),
                {"source_id": item.source_id},
            ).all()
            errors = connection.execute(
                text(
                    "SELECT stage, count(*) FROM logs.processing_errors "
                    "WHERE source_identity=:source_id GROUP BY stage"
                ),
                {"source_id": item.source_id},
            ).all()
            result["sources"][item.name] = {
                "processed_records": sum(status_counts.values()),
                "result_status": status_counts,
                "events": dict(event_counts),
                "errors": dict(errors),
                "partitions": partitions,
            }
            if archive_metrics:
                archived = connection.execute(text(
                    "SELECT coalesce(r.result_status, 'unknown') AS status, "
                    "count(*) AS total, "
                    "count(*) FILTER (WHERE p.id IS NULL) AS released, "
                    "count(*) FILTER (WHERE p.id IS NOT NULL) AS mixed, "
                    "coalesce(sum(a.serialized_bytes), 0) AS serialized_bytes "
                    "FROM logs.event_archive_events a "
                    "JOIN logs.event_archive_parts part ON part.id = a.part_id "
                    "LEFT JOIN logs.parsed_logs p ON p.id = a.event_id "
                    "LEFT JOIN logs.processed_kafka_records r ON r.id = a.processed_record_id "
                    "WHERE a.source_identity = :source_id AND part.retired_at IS NULL "
                    "AND NOT EXISTS (SELECT 1 FROM logs.event_archive_tombstones t "
                    "WHERE t.event_id = a.event_id) "
                    "GROUP BY coalesce(r.result_status, 'unknown')"
                ), {"source_id": item.source_id}).mappings().all()
                hot_counts = dict(event_counts)
                available_counts = hot_counts.copy()
                archive_counts = {"total": 0, "complete": 0, "released": 0,
                                  "released_complete": 0, "mixed": 0,
                                  "serialized_bytes": 0}
                for row in archived:
                    status = row["status"]
                    available_counts[status] = available_counts.get(status, 0) + row["released"]
                    archive_counts["total"] += row["total"]
                    archive_counts["released"] += row["released"]
                    archive_counts["mixed"] += row["mixed"]
                    archive_counts["serialized_bytes"] += row["serialized_bytes"]
                    if status == "complete":
                        archive_counts["complete"] += row["total"]
                        archive_counts["released_complete"] += row["released"]
                archive_counts["complete_pending"] = max(
                    0, available_counts.get("complete", 0) - archive_counts["complete"])
                failures = connection.execute(text(
                    "SELECT reason, count(*) FROM logs.event_archive_failures f "
                    "JOIN logs.parsed_logs p ON p.id = f.event_id "
                    "WHERE p.source_identity = :source_id GROUP BY reason"
                ), {"source_id": item.source_id}).all()
                result["sources"][item.name]["hot_events"] = hot_counts
                result["sources"][item.name]["events"] = available_counts
                result["sources"][item.name]["archive"] = {
                    **archive_counts, "failures": dict(failures),
                }
        if archive_metrics:
            wal = connection.execute(text(
                "SELECT wal_records, wal_fpi, wal_bytes FROM pg_stat_wal"
            )).one()
            result["wal"] = {"records": wal[0], "full_page_images": wal[1],
                             "bytes": int(wal[2])}
            catalog = connection.execute(text(
                "SELECT count(*), coalesce(sum(file_bytes), 0), "
                "coalesce(sum(uncompressed_bytes), 0) FROM logs.event_archive_parts "
                "WHERE retired_at IS NULL"
            )).one()
            result["archive_catalog"] = {
                "parts": catalog[0], "file_bytes": catalog[1],
                "uncompressed_bytes": catalog[2],
            }
    return result


def _archive_pending_detail(engine, inputs: list[_Input]) -> dict[str, Any]:
    """Measure uncopied durable history outside the timed input interval."""
    from sqlalchemy import text

    result = {}
    with engine.connect() as connection:
        for item in inputs:
            row = connection.execute(text(
                "SELECT count(*) AS events, "
                "count(*) FILTER (WHERE p.normalization_status = 'complete') AS complete, "
                "coalesce(sum(octet_length(p.raw) + pg_column_size(p.ecs_data)), 0) AS hot_bytes, "
                "extract(epoch FROM clock_timestamp() - min(p.created_at)) AS oldest_age_seconds "
                "FROM logs.parsed_logs p WHERE p.source_identity = :source_id "
                "AND NOT EXISTS (SELECT 1 FROM logs.event_archive_events a WHERE a.event_id = p.id) "
                "AND NOT EXISTS (SELECT 1 FROM logs.event_archive_failures f WHERE f.event_id = p.id) "
                "AND NOT EXISTS (SELECT 1 FROM logs.event_archive_tombstones t WHERE t.event_id = p.id)"
            ), {"source_id": item.source_id}).one()
            result[item.name] = {
                "events": row.events, "complete": row.complete,
                "hot_column_bytes": row.hot_bytes,
                "oldest_age_seconds": (round(float(row.oldest_age_seconds), 3)
                                       if row.oldest_age_seconds is not None else None),
            }
    return result


def _identity_query_diagnostic(engine, inputs: list[_Input]) -> dict[str, Any]:
    """Measure the production DISTINCT query outside the timed input interval."""
    from sqlalchemy import text

    query = text(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
        "SELECT DISTINCT kafka_topic_identity FROM logs.processed_kafka_records "
        "WHERE source_id = CAST(:source_id AS uuid)"
    )
    count = text(
        "SELECT count(*) FROM logs.processed_kafka_records "
        "WHERE source_id = CAST(:source_id AS uuid)"
    )
    result: dict[str, Any] = {}
    with engine.connect() as connection:
        for item in inputs:
            parameters = {"source_id": item.source_id}
            rows = connection.execute(count, parameters).scalar_one()
            plans = [connection.execute(query, parameters).scalar_one() for _ in range(5)]
            parsed = [json.loads(plan) if isinstance(plan, str) else plan for plan in plans]
            executions = [plan[0]["Execution Time"] for plan in parsed]
            result[item.name] = {
                "history_rows": rows,
                "execution_ms": _percentiles(executions),
                "plan_node": parsed[-1][0]["Plan"]["Node Type"],
                "shared_hit_blocks": parsed[-1][0]["Plan"].get("Shared Hit Blocks"),
            }
    return result


def _api_identity_events(api: _Api, item: _Input):
    cursor = None
    pages = 0
    while True:
        request = {"sort": "asc", "limit": 100}
        if cursor is not None:
            request["cursor"] = cursor
        for attempt in range(4):
            try:
                response = api.request("POST", f"/events/sources/{item.source_id}/search",
                                       request, timeout=30)
                break
            except RuntimeError as error:
                if "code=archive_busy" not in str(error) or attempt == 3:
                    raise
                time.sleep(0.2 * (attempt + 1))
        pages += 1
        if pages > max(2, (item.submitted + item.expected_file_rows) // 100 + 3):
            raise RuntimeError(f"Events API cursor did not finish: {item.name}")
        yield from response["items"]
        if not response["has_more"]:
            break
        next_cursor = response.get("next_cursor")
        if not next_cursor or next_cursor == cursor:
            raise RuntimeError(f"Events API cursor stalled: {item.name}")
        cursor = next_cursor


def _verify_event_identities(engine, inputs: list[_Input], api: _Api | None = None) -> dict[str, Any]:
    """Check unique synthetic ECS identities, including released events through the API."""
    from sqlalchemy import text

    result = {}
    with engine.connect() as connection:
        for item in inputs:
            seen: set[int] = set()
            event_ids: set[str] = set()
            noncomplete = 0
            if api is None:
                query = text(
                    "SELECT l.ecs_data #>> '{url,query}' "
                    "FROM logs.parsed_logs AS l "
                    "JOIN logs.processed_kafka_records AS r ON r.id=l.processed_record_id "
                    "WHERE l.source_id=:source_id AND r.result_status='complete' "
                    "AND l.normalization_status='complete'"
                )
                values = ((None, "complete", row[0]) for row in connection.execution_options(
                    stream_results=True).execute(query, {"source_id": item.source_id}))
            else:
                values = ((event["id"], event["normalization_status"],
                           event["fields"].get("url", {}).get("query"))
                          for event in _api_identity_events(api, item))
            for event_id, status, rid_value in values:
                if event_id is not None:
                    if event_id in event_ids:
                        raise RuntimeError(f"Events API repeated an event: {item.name}")
                    event_ids.add(event_id)
                if status != "complete":
                    noncomplete += 1
                    continue
                if not isinstance(rid_value, str) or not re.fullmatch(r"rid=[0-9]{8}", rid_value):
                    raise RuntimeError(f"Durable ECS event has no synthetic rid: {item.name}")
                rid = int(rid_value[4:])
                upper = item.expected_file_rows if item.existing_file else item.submitted
                if rid >= upper or rid in seen:
                    raise RuntimeError(f"Durable ECS rid is unexpected or repeated: {item.name}")
                seen.add(rid)
            digest = hashlib.sha256()
            for rid in sorted(seen):
                digest.update(f"{rid:08d}\n".encode())
            result[item.name] = {
                "complete_ecs_count": len(seen),
                "rid_min": min(seen) if seen else None,
                "rid_max": max(seen) if seen else None,
                "rid_sha256": digest.hexdigest(),
                "all_rids_unique_and_from_input": True,
                "source": "events_api" if api is not None else "hot_database",
                "unique_event_ids": len(event_ids) if api is not None else None,
                "noncomplete_events": noncomplete if api is not None else None,
            }
    return result


def _volume_sizes(
    compose: list[str], env: dict[str, str], command: Callable,
    *, allocated: bool = False,
) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for service, path in (
        ("postgres", "/var/lib/postgresql"),
        ("kafka", "/var/lib/kafka/data"),
        ("api", "/var/lib/diploma/archive"),
    ):
        try:
            output = command(
                [*compose, "exec", "-T", service, "du",
                 *(("-s", "-B1") if allocated else ("-sb",)), path],
                env=env,
                capture=True,
                timeout=20,
            ).strip()
            result[service] = {"bytes": int(output.split()[0]), "path": path,
                               "basis": "allocated_blocks" if allocated else "apparent_size"}
        except (RuntimeError, ValueError, IndexError):
            result[service] = {"bytes": None, "path": path,
                               "basis": "allocated_blocks" if allocated else "apparent_size",
                               "reason": "du_unavailable"}
    return result


def _storage_measurement(snapshot: dict[str, Any], volumes: dict[str, Any],
                         phase: str) -> dict[str, Any]:
    postgres = volumes.get("postgres", {}).get("bytes")
    archive = volumes.get("api", {}).get("bytes")
    if postgres is None or archive is None:
        raise RuntimeError("Storage comparison cannot read PostgreSQL and archive volume sizes")
    database = snapshot["database"]
    return {
        "phase": phase,
        "observed_at": snapshot["observed_at"],
        "elapsed_seconds": snapshot["elapsed_seconds"],
        "postgres_volume_bytes": postgres,
        "archive_volume_bytes": archive,
        "combined_volume_bytes": postgres + archive,
        "volume_basis": "allocated_blocks",
        "database_bytes": database["database_bytes"],
        "wal": database.get("wal"),
        "archive_catalog": database.get("archive_catalog"),
        "relations": database["relations"],
        "sources": {name: {"events": info["events"],
                           "hot_events": info.get("hot_events"),
                           "archive": info.get("archive"),
                           "result_status": info["result_status"]}
                    for name, info in database["sources"].items()},
    }


def _docker_stats(
    compose: list[str], inputs: list[_Input], env: dict[str, str], command: Callable
) -> dict[str, Any]:
    names: dict[str, str] = {}
    for service in ("api", "postgres", "kafka", "archive-worker"):
        container = command(
            [*compose, "ps", "-q", service], env=env, capture=True
        ).strip()
        if container:
            names[service] = container
    for item in inputs:
        if item.container:
            names[f"fluent_bit_{item.name}"] = item.container
    if not names:
        return {}
    try:
        output = command(
            [
                "docker",
                "stats",
                "--no-stream",
                "--format",
                "{{json .}}",
                *names.values(),
            ],
            env=env,
            capture=True,
            timeout=30,
        )
    except RuntimeError:
        return {"error": "docker_stats_unavailable"}
    rows = [json.loads(line) for line in output.splitlines() if line.strip()]
    by_id = {row.get("ID", ""): row for row in rows}
    by_name = {row.get("Container", row.get("Name", "")): row for row in rows}
    return {
        name: by_id.get(container[:12], by_name.get(container, {}))
        for name, container in names.items()
    }


def _version_metadata(
    compose: list[str], inputs: list[_Input], env: dict[str, str], command: Callable
) -> dict[str, Any]:
    tracked = (
        "backend/app/services/implementations/consumers.py",
        "backend/app/services/implementations/processing.py",
        "backend/app/services/implementations/ingest_timing.py",
        "backend/app/repositories/sqlalchemy/processing.py",
        "backend/app/normalization/engine.py",
        "backend/app/kafka.py",
        "backend/app/event_archive_worker.py",
        "backend/app/services/implementations/event_archive.py",
        "backend/app/repositories/sqlalchemy/event_archive.py",
        "backend/app/adapters/event_archive_files.py",
        "scripts/ingest_baseline.py",
        "scripts/ingest_baseline_browser.py",
        "scripts/agent_test_profiles.py",
        "scripts/generate_iis_test_log.py",
        "scripts/fixtures/iis_w3c_3000.log",
        "frontend/browser/ingest_baseline.live.spec.ts",
        "backend/Dockerfile",
        "docker-compose.yml",
        "docker-compose.dev.yml",
    )
    files = {
        path: hashlib.sha256((ROOT / path).read_bytes()).hexdigest()
        for path in tracked
        if (ROOT / path).is_file()
    }
    fingerprint = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
    status = subprocess.run(
        ["git", "status", "--porcelain"],
        cwd=ROOT,
        env=env,
        text=True,
        capture_output=True,
        check=False,
    )
    result: dict[str, Any] = {
        "revision": command(
            ["git", "rev-parse", "HEAD"], env=env, capture=True
        ).strip(),
        "working_tree_dirty": bool(status.stdout.strip())
        if status.returncode == 0
        else None,
        "code_fingerprint_sha256": fingerprint,
        "code_file_sha256": files,
        "host_logical_cpus": os.cpu_count(),
        "images": {},
        "container_limits": {},
    }
    for service in (
        "api",
        "postgres",
        "kafka",
        "kafka-acls",
        "wal-decoder",
        "wal-bootstrap",
        "provisioner",
        "proxy",
        "frontend",
        "migrate",
        "archive-worker",
    ):
        container = command(
            [*compose, "ps", "-a", "-q", service], env=env, capture=True
        ).strip()
        if not container:
            continue
        details = (
            command(
                [
                    "docker",
                    "inspect",
                    "--format",
                    "{{.Config.Image}}|{{.Image}}|{{.HostConfig.Memory}}|{{.HostConfig.NanoCpus}}",
                    container,
                ],
                env=env,
                capture=True,
            )
            .strip()
            .split("|")
        )
        if len(details) == 4:
            result["images"][service] = {"tag": details[0], "id": details[1]}
            result["container_limits"][service] = {
                "memory_bytes": int(details[2]),
                "nano_cpus": int(details[3]),
            }
    fluent_id = command(
        [
            "docker",
            "image",
            "inspect",
            "--format",
            "{{.Id}}",
            "fluent/fluent-bit:4.2.3",
        ],
        env=env,
        capture=True,
    ).strip()
    result["images"]["fluent_bit"] = {"tag": "fluent/fluent-bit:4.2.3", "id": fluent_id}
    result["container_limits"]["fluent_bit"] = {
        "memory_bytes": 256 * 1024 * 1024,
        "nano_cpus": 1_000_000_000,
    }
    if env.get("INGEST_ARCHIVE_COMPARE") == "1":
        tag = f"{env['COMPOSE_PROJECT_NAME']}-archive-worker"
        result["archive_worker_image_id"] = command(
            ["docker", "image", "inspect", "--format", "{{.Id}}", tag],
            env=env, capture=True).strip()
    return result


def _snapshot(
    engine,
    inputs: list[_Input],
    compose: list[str],
    env: dict[str, str],
    command: Callable,
    started: float,
    *,
    include_stats: bool = True,
) -> dict[str, Any]:
    observed_from = time.monotonic()
    result = {
        "elapsed_seconds": round(time.monotonic() - started, 3),
        "observed_at": datetime.now(UTC).isoformat(),
        "kafka": _kafka_positions(inputs, env),
        "database": _database_snapshot(engine, inputs,
            archive_metrics=env.get("INGEST_ARCHIVE_COMPARE") == "1"),
        "docker": _docker_stats(compose, inputs, env, command) if include_stats else {},
    }
    result["duration_seconds"] = round(time.monotonic() - observed_from, 3)
    return result


def _line_for(index: int) -> str:
    from generate_iis_test_log import DEFAULT_START, line_for

    return line_for(index, DEFAULT_START, 7200)


def _rid(line: str) -> str:
    return line.split(" rid=", 1)[1].split(" ", 1)[0]


def _planned_sample(index: int, rate: int) -> bool:
    # Twenty measured samples per current source, chosen before the run.
    return (
        (rate >= 100 and index == 0)
        or
        index >= WARMUP_SECONDS * rate
        and (index - WARMUP_SECONDS * rate) % (MEASURE_SECONDS * rate // 20) == 0
    )


def _feed(
    inputs: list[_Input],
    started: float,
    stop: Event,
    samples: list[_ApiSample],
    errors: list[str],
    done_at: list[tuple[float, str]],
) -> None:
    active = [item for item in inputs if not item.existing_file]
    streams = [
        item.path.open("a", encoding="utf-8", newline="\n", buffering=1)
        for item in active
    ]
    try:
        total_seconds = WARMUP_SECONDS + MEASURE_SECONDS
        while not stop.is_set():
            elapsed = time.monotonic() - started
            if elapsed >= total_seconds and all(
                item.submitted == item.rate * total_seconds for item in active
            ):
                return
            for item, stream in zip(active, streams, strict=True):
                due = min(
                    item.rate * total_seconds,
                    math.floor(elapsed * item.rate) + 1,
                )
                while item.submitted < due:
                    index = item.submitted
                    line = _line_for(index)
                    stream.write(line)
                    stream.flush()
                    appeared_mono = time.monotonic()
                    appeared_at = datetime.now(UTC).isoformat()
                    lag_ms = max(
                        0, (appeared_mono - started - index / item.rate) * 1000
                    )
                    item.schedule_lag_ms.append(lag_ms)
                    item.appearance_mono.append(appeared_mono)
                    item.submitted += 1
                    if lag_ms > 2000:
                        errors.append(
                            f"input_schedule_lag_over_2000ms:{item.name}:{round(lag_ms, 3)}"
                        )
                        stop.set()
                        return
                    if _planned_sample(index, item.rate):
                        samples.append(
                            _ApiSample(
                                item.source_id,
                                item.name,
                                _rid(line),
                                line.rstrip("\n"),
                                appeared_at,
                                appeared_mono,
                            )
                        )
            stop.wait(0.01)
    except Exception as error:  # noqa: BLE001 -- propagate from the worker thread.
        errors.append(f"feed_failed:{type(error).__name__}")
        stop.set()
    finally:
        done_at.append((time.monotonic(), datetime.now(UTC).isoformat()))
        for stream in streams:
            stream.close()


def _sample_search_payload(sample: _ApiSample, *, narrow_time: bool) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "filters": [{"field": "message", "operator": "eq", "value": sample.line}],
        "sort": "asc",
        "limit": 2,
    }
    if narrow_time:
        event_time = datetime.fromisoformat(sample.line[:19]).replace(tzinfo=UTC)
        payload["timestamp_from"] = event_time.isoformat()
        payload["timestamp_to"] = (event_time + timedelta(seconds=1)).isoformat()
    return payload


def _poll_samples(
    api: _Api,
    samples: list[_ApiSample],
    durations_ms: list[float],
    *,
    max_checks: int = 12,
    narrow_time: bool = False,
    busy_retries: Counter[str] | None = None,
) -> list[str]:
    errors: list[str] = []
    now = time.monotonic()
    by_source: dict[str, list[_ApiSample]] = {}
    for sample in tuple(samples):
        if not sample.first_seen_at and now - sample.last_poll_mono >= API_POLL_SECONDS:
            by_source.setdefault(sample.input_name, []).append(sample)
    for pending in by_source.values():
        pending.sort(key=lambda item: item.last_poll_mono)
    selected: list[_ApiSample] = []
    while len(selected) < max_checks and any(by_source.values()):
        for pending in by_source.values():
            if pending and len(selected) < max_checks:
                selected.append(pending.pop(0))
    for sample in selected:
        now = time.monotonic()
        if sample.last_poll_mono:
            sample.poll_gaps_seconds.append(now - sample.last_poll_mono)
        sample.last_poll_mono = now
        sample.attempts += 1
        try:
            requested = time.monotonic()
            for attempt in range(5):
                try:
                    response = api.request(
                        "POST",
                        f"/events/sources/{sample.source_id}/search",
                        _sample_search_payload(sample, narrow_time=narrow_time),
                        timeout=15,
                    )
                    break
                except RuntimeError as error:
                    if "code=archive_busy" not in str(error) or attempt == 4:
                        raise
                    if busy_retries is not None:
                        busy_retries["archive_busy"] += 1
                    time.sleep(0.1)
            durations_ms.append((time.monotonic() - requested) * 1000)
            matched = [
                item
                for item in response["items"]
                if item["fields"].get("url", {}).get("query") == "rid=" + sample.rid
            ]
            if len(matched) == 1:
                observed = time.monotonic()
                sample.first_seen_at = datetime.now(UTC).isoformat()
                sample.latency_seconds = observed - sample.appeared_mono
            elif len(matched) > 1:
                errors.append(f"duplicate_api_result:{sample.input_name}:{sample.rid}")
            else:
                sample.last_absent_mono = time.monotonic()
                sample.last_absent_at = datetime.now(UTC).isoformat()
        except (RuntimeError, KeyError, TypeError) as error:
            durations_ms.append((time.monotonic() - requested) * 1000)
            code = re.search(r"code=([a-z0-9_]+)", str(error))
            errors.append(
                f"api_sample_error:{sample.input_name}:{code.group(1) if code else type(error).__name__}"
            )
    return errors


def _samples_report(samples: list[_ApiSample], inputs: list[_Input]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for item in inputs:
        selected = [sample for sample in samples if sample.input_name == item.name]
        observed = [sample for sample in selected if sample.latency_seconds is not None]
        result[item.name] = {
            "sample_size": len(selected),
            "observed": len(observed),
            "unavailable_at_end": len(selected) - len(observed),
            "never_polled": sum(sample.attempts == 0 for sample in selected),
            "poll_interval_seconds": API_POLL_SECONDS,
            "actual_poll_gap_seconds": _percentiles(
                [gap for sample in selected for gap in sample.poll_gaps_seconds]
            ),
            "latency_basis": (
                "Fluent Bit start request; actual existing-file read is later and unobserved"
                if item.existing_file
                else "host file append"
            ),
            "latency_seconds": _percentiles(
                [sample.latency_seconds for sample in observed]
            ),
            "samples": [
                {
                    "rid": sample.rid,
                    "appeared_at": sample.appeared_at,
                    "first_seen_at": sample.first_seen_at,
                    "latency_seconds_upper_bound": round(sample.latency_seconds, 3)
                    if sample.latency_seconds is not None
                    else None,
                    "latency_seconds_lower_bound": round(
                        max(0, sample.last_absent_mono - sample.appeared_mono), 3
                    )
                    if sample.last_absent_mono is not None
                    else 0,
                    "last_negative_observation_at": sample.last_absent_at,
                    "poll_attempts": sample.attempts,
                }
                for sample in selected
            ],
        }
    return result


def _drain_state(
    snapshot: dict[str, Any], inputs: list[_Input], case: str
) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for item in inputs:
        expected = (
            80
            if case == "restart"
            else (
                item.expected_file_rows + 4
                if item.existing_file
                else item.rate * (WARMUP_SECONDS + MEASURE_SECONDS)
            )
        )
        kafka = snapshot["kafka"][item.name]["partitions"]
        db = snapshot["database"]["sources"][item.name]
        high = sum(part["high"] - part["low"] for part in kafka)
        committed = sum(
            max(0, (part["committed_next"] or 0) - part["low"]) for part in kafka
        )
        durable = db["processed_records"]
        agent_pending = max(0, expected - high)
        kafka_pending = max(0, high - durable)
        durable_unacknowledged = max(0, durable - committed)
        acknowledged = min(committed, durable)
        explained = (
            agent_pending + kafka_pending + durable_unacknowledged + acknowledged
        )
        partition_checks = []
        for broker_part in kafka:
            part = broker_part["partition"]
            low, end = broker_part["low"], broker_part["high"]
            db_part = db["partitions"].get(part)
            confirmed = broker_part["committed_next"]
            partition_checks.append(
                {
                    "partition": part,
                    "low": low,
                    "high": end,
                    "durable_count": db_part["count"] if db_part else 0,
                    "durable_min": db_part["min_offset"] if db_part else None,
                    "durable_next": db_part["durable_next_if_contiguous"]
                    if db_part
                    else None,
                    "committed_next": confirmed,
                    "consistent": (
                        (db_part is None and end == low and confirmed in (None, low))
                        or (
                            db_part is not None
                            and db_part["contiguous_observed"]
                            and db_part["min_offset"] == low
                            and db_part["durable_next_if_contiguous"] == end
                            and confirmed == end
                        )
                    ),
                }
            )
        result[item.name] = {
            "expected_input_lines": expected,
            "actual_submitted_lines": item.submitted
            if not item.existing_file
            else item.expected_file_rows + 4,
            "broker_positions": high,
            "durable_records": durable,
            "committed_positions": committed,
            "agent_or_delivery_pending": agent_pending,
            "kafka_not_durable": kafka_pending,
            "durable_not_acknowledged": durable_unacknowledged,
            "acknowledged": acknowledged,
            "unexplained_residual": expected - explained,
            "result_status": db["result_status"],
            "events": db["events"],
            "errors": db["errors"],
            "partition_contiguous_observed": all(
                part["contiguous_observed"] for part in db["partitions"].values()
            )
            if db["partitions"]
            else None,
            "partition_checks": partition_checks,
        }
    return result


def _is_drained(state: dict[str, Any]) -> bool:
    return all(
        item["actual_submitted_lines"] == item["expected_input_lines"]
        and item["agent_or_delivery_pending"] == 0
        and item["kafka_not_durable"] == 0
        and item["durable_not_acknowledged"] == 0
        and item["unexplained_residual"] == 0
        and all(part["consistent"] for part in item["partition_checks"])
        for item in state.values()
    )


def _input_file_info(inputs: list[_Input]) -> dict[str, Any]:
    result = {}
    for item in inputs:
        with item.path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        buckets: dict[int, int] = {}
        if item.appearance_mono:
            first = item.appearance_mono[0]
            for appeared in item.appearance_mono:
                bucket = int((appeared - first) // SAMPLE_INTERVAL_SECONDS)
                buckets[bucket] = buckets.get(bucket, 0) + 1
        result[item.name] = {
            "bytes": item.path.stat().st_size,
            "sha256": digest,
            "lines": item.submitted if not item.existing_file else item.expected_file_rows + 4,
            "schedule_lag_ms": _percentiles(item.schedule_lag_ms),
            "five_second_input_counts": buckets,
            "agent_state_bind_bytes": sum(
                path.stat().st_size
                for path in item.state_dir.rglob("*")
                if path.is_file()
            ),
        }
    return result


def _compact_observation(snapshot: dict[str, Any]) -> dict[str, Any]:
    return {
        "elapsed_seconds": snapshot["elapsed_seconds"],
        "observed_at": snapshot["observed_at"],
        "duration_seconds": snapshot["duration_seconds"],
        "kafka": {name: item["partitions"] for name, item in snapshot["kafka"].items()},
        "durable": {
            name: {
                "records": item["processed_records"],
                "status": item["result_status"],
                "events": item["events"],
                "hot_events": item.get("hot_events"),
                "errors": item["errors"],
            }
            for name, item in snapshot["database"]["sources"].items()
        },
        "archive": {name: item.get("archive") for name, item in
                    snapshot["database"]["sources"].items() if "archive" in item},
        "archive_catalog": snapshot["database"].get("archive_catalog"),
        "database_bytes": snapshot["database"]["database_bytes"],
        "event_relation": snapshot["database"]["relations"]["logs.parsed_logs"],
        "wal": snapshot["database"].get("wal"),
        "resources": {
            name: {
                "cpu": item.get("CPUPerc"),
                "memory": item.get("MemUsage"),
                "block_io": item.get("BlockIO"),
            }
            for name, item in snapshot["docker"].items()
            if isinstance(item, dict)
        },
    }


def _interval_rates(
    start: dict[str, Any], end: dict[str, Any], inputs: list[_Input]
) -> dict[str, Any]:
    seconds = end["elapsed_seconds"] - start["elapsed_seconds"]
    if seconds <= 0:
        raise RuntimeError("Measurement snapshots have nonpositive elapsed time")
    result: dict[str, Any] = {"actual_seconds": round(seconds, 3), "sources": {}}
    for item in inputs:
        first_kafka = start["kafka"][item.name]["partitions"]
        last_kafka = end["kafka"][item.name]["partitions"]
        first_high = sum(part["high"] - part["low"] for part in first_kafka)
        last_high = sum(part["high"] - part["low"] for part in last_kafka)
        first_commit = sum(
            max(0, (part["committed_next"] or 0) - part["low"]) for part in first_kafka
        )
        last_commit = sum(
            max(0, (part["committed_next"] or 0) - part["low"]) for part in last_kafka
        )
        first_db = start["database"]["sources"][item.name]["processed_records"]
        last_db = end["database"]["sources"][item.name]["processed_records"]
        first_complete = start["database"]["sources"][item.name]["events"].get("complete", 0)
        last_complete = end["database"]["sources"][item.name]["events"].get("complete", 0)
        result["sources"][item.name] = {
            "broker_delta": last_high - first_high,
            "broker_rate_per_second": round((last_high - first_high) / seconds, 3),
            "durable_delta": last_db - first_db,
            "durable_rate_per_second": round((last_db - first_db) / seconds, 3),
            "complete_ecs_delta": last_complete - first_complete,
            "complete_ecs_rate_per_second": round((last_complete - first_complete) / seconds, 3),
            "committed_delta": last_commit - first_commit,
            "committed_rate_per_second": round(
                (last_commit - first_commit) / seconds, 3
            ),
            "queue_positions_start": first_high - first_commit,
            "queue_positions_end": last_high - last_commit,
            "queue_growth_positions": (last_high - last_commit)
            - (first_high - first_commit),
        }
        first_archive = start["database"]["sources"][item.name].get("archive")
        last_archive = end["database"]["sources"][item.name].get("archive")
        if first_archive is not None and last_archive is not None:
            result["sources"][item.name]["archive"] = {
                "complete_delta": last_archive["complete"] - first_archive["complete"],
                "complete_rate_per_second": round(
                    (last_archive["complete"] - first_archive["complete"]) / seconds, 3),
                "pending_start": first_archive["complete_pending"],
                "pending_end": last_archive["complete_pending"],
                "pending_growth": last_archive["complete_pending"] - first_archive["complete_pending"],
            }
    return result


def _timing_summary(
    compose: list[str], env: dict[str, str], command: Callable, inputs: list[_Input]
) -> dict[str, Any]:
    try:
        logs = command(
            [*compose, "logs", "--no-color", "api"], env=env, capture=True, timeout=30
        )
    except RuntimeError:
        return {"error": "api_timing_log_unavailable"}
    windows: dict[str, list[dict]] = {item.source_id: [] for item in inputs}
    marker = "ingest_benchmark_timing "
    for line in logs.splitlines():
        if marker not in line:
            continue
        try:
            window = json.loads(line.split(marker, 1)[1])
        except ValueError:
            continue
        source = window.get("source_id")
        if source in windows:
            windows[source].append(window)
    result: dict[str, Any] = {}
    for item in inputs:
        observed = windows[item.source_id]
        stages: dict[str, list[dict]] = {}
        outcomes: dict[str, int] = {}
        for window in observed:
            for name, value in window.get("stages", {}).items():
                stages.setdefault(name, []).append(value)
            for name, count in window.get("outcomes", {}).items():
                outcomes[name] = outcomes.get(name, 0) + count
        result[item.name] = {
            "window_count": len(observed),
            "records": sum(w.get("records", 0) for w in observed),
            "outcomes": outcomes,
            "stages": {
                name: {
                    "count": sum(window["count"] for window in values),
                    "weighted_mean_ms": round(
                        sum(window["mean_ms"] * window["count"] for window in values)
                        / sum(window["count"] for window in values),
                        3,
                    ),
                    "window_p50_ms_range": [
                        min(window["p50_ms"] for window in values),
                        max(window["p50_ms"] for window in values),
                    ],
                    "window_p95_ms_range": [
                        min(window["p95_ms"] for window in values),
                        max(window["p95_ms"] for window in values),
                    ],
                    "max_ms": max(window["max_ms"] for window in values),
                }
                for name, values in stages.items()
                if values and sum(v["count"] for v in values)
            },
        }
    return {
        "sources": result,
        "percentile_semantics": "p50/p95 are ranges of bounded per-window samples, not whole-run percentiles",
    }


def _short_feed(item: _Input, first: int, count: int, rate: int) -> None:
    started = time.monotonic()
    with item.path.open("a", encoding="utf-8", newline="\n", buffering=1) as stream:
        for index in range(first, first + count):
            due = started + (index - first) / rate
            delay = due - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            stream.write(_line_for(index))
            stream.flush()
            item.submitted += 1


def _wait_for_processed(
    engine,
    item: _Input,
    expected: int,
    compose: list[str],
    env: dict[str, str],
    command: Callable,
    started: float,
    timeout: int = 90,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while True:
        shot = _snapshot(engine, [item], compose, env, command, started)
        kafka = shot["kafka"][item.name]["partitions"]
        db = shot["database"]["sources"][item.name]
        processed = db["processed_records"]
        positions_consistent = True
        for broker_part in kafka:
            part = broker_part["partition"]
            low, high = broker_part["low"], broker_part["high"]
            durable = db["partitions"].get(part)
            confirmed = broker_part["committed_next"]
            positions_consistent &= (
                durable is None and high == low and confirmed in (None, low)
            ) or (
                durable is not None
                and durable["contiguous_observed"]
                and durable["min_offset"] == low
                and durable["durable_next_if_contiguous"] == high
                and confirmed == high
            )
        if processed == expected and positions_consistent:
            return shot
        if time.monotonic() >= deadline:
            raise RuntimeError(
                f"Consumer did not confirm {expected} records before restart check"
            )
        time.sleep(2)


def _run_restart(
    engine,
    api: _Api,
    inputs: list[_Input],
    compose: list[str],
    project: str,
    env: dict[str, str],
    run: Path,
    command: Callable,
    report: dict[str, Any],
) -> None:
    item = inputs[0]
    _start_agent(item, compose, project, env, command)
    time.sleep(2)
    report["before"] = _snapshot(
        engine, inputs, compose, env, command, time.monotonic()
    )
    report["volume_before"] = _volume_sizes(compose, env, command)
    started = time.monotonic()
    _short_feed(item, 0, 40, 10)
    report["before_restart"] = _wait_for_processed(
        engine,
        item,
        40,
        compose,
        env,
        command,
        started,
    )
    command([*compose, "restart", "api"], env=env, timeout=90)
    command([*compose, "up", "-d", "--wait", "api"], env=env, timeout=90)
    report["after_restart"] = _snapshot(engine, inputs, compose, env, command, started)
    if (
        report["after_restart"]["database"]["sources"][item.name]["processed_records"]
        != 40
        or report["after_restart"]["kafka"][item.name]["partitions"]
        != report["before_restart"]["kafka"][item.name]["partitions"]
    ):
        raise RuntimeError(
            "Consumer restart changed confirmed data or offsets before new input"
        )
    _short_feed(item, 40, 40, 10)
    report["after_drain"] = _wait_for_processed(
        engine,
        item,
        80,
        compose,
        env,
        command,
        started,
    )
    report["volume_after_drain"] = _volume_sizes(compose, env, command)
    state = _drain_state(report["after_drain"], inputs, "restart")
    if not _is_drained(state):
        raise RuntimeError("Consumer restart left an unexplained input or position")
    if state[item.name]["events"].get("complete") != 80 or state[item.name]["errors"]:
        raise RuntimeError(
            "Consumer restart changed event counts or normalization results"
        )
    report["reconciliation"] = state
    report["input_files"] = _input_file_info(inputs)
    report["restart_observation"] = {
        "records_before": report["before_restart"]["database"]["sources"][item.name][
            "processed_records"
        ],
        "records_after_restart_before_new_input": report["after_restart"]["database"][
            "sources"
        ][item.name]["processed_records"],
        "records_after": report["after_drain"]["database"]["sources"][item.name][
            "processed_records"
        ],
        "positions_before": report["before_restart"]["kafka"][item.name]["partitions"],
        "positions_after": report["after_drain"]["kafka"][item.name]["partitions"],
    }
    first = _line_for(0).strip()
    last = _line_for(79).strip()
    for line in (first, last):
        found = api.request(
            "POST",
            f"/events/sources/{item.source_id}/search",
            {
                "filters": [{"field": "message", "operator": "eq", "value": line}],
                "limit": 2,
            },
        )["items"]
        if len(found) != 1 or found[0]["fields"].get("url", {}).get(
            "query"
        ) != "rid=" + _rid(line):
            raise RuntimeError(
                "Consumer restart control record is unavailable through Events API"
            )
    report["api_control_rids"] = [_rid(first), _rid(last)]


def _archive_diagnostic_probe(compose: list[str], env: dict[str, str], command: Callable) -> None:
    """Time real archive pages after a separate load, outside the measured interval."""
    command([*compose, "stop", "archive-worker"], env=env)
    worker_logs = command([*compose, "logs", "--no-color", "--tail", "100",
                           "archive-worker"], env=env, capture=True)
    print("ARCHIVE_DIAGNOSTIC_WORKER_ERRORS " + json.dumps([
        line for line in worker_logs.splitlines()
        if "ERROR" in line or "Traceback" in line or "Exception" in line
    ][-20:]), flush=True)
    probe = '''
import json
import time
from collections import defaultdict
from app.adapters.event_archive_files import ArchiveFileStore
from app.adapters.wal_bootstrap import read_setting
from app.config import settings
from app.db import Database
from app.repositories.sqlalchemy.event_archive import SqlAlchemyEventArchiveRepository
from app.services.implementations.event_archive import EventArchiveServiceImpl

timings = defaultdict(list)
def timed(obj, name):
    original = getattr(obj, name)
    def wrapper(*args, **kwargs):
        started = time.monotonic()
        try:
            return original(*args, **kwargs)
        finally:
            timings[name].append(round(1000 * (time.monotonic() - started), 3))
    setattr(obj, name, wrapper)

database = Database(read_setting("DATABASE_URL"))
try:
    for page in range(8):
        with database.session_factory() as session:
            repository = SqlAlchemyEventArchiveRepository(session)
            files = ArchiveFileStore(settings.archive_root)
            for method in ("cleanup_sources", "candidate_sources", "known_paths",
                           "uncopied_page", "publish", "try_lock", "unlock"):
                timed(repository, method)
            for method in ("cleanup_orphans", "prepare"):
                timed(files, method)
            archive = EventArchiveServiceImpl(repository, files)
            started = time.monotonic()
            count = archive.archive_next_page()
            session.rollback()
            print("ARCHIVE_DIAGNOSTIC_PAGE " + json.dumps({
                "page": page, "events": count,
                "elapsed_ms": round(1000 * (time.monotonic() - started), 3),
                "timings_ms": {name: values[-2:] for name, values in timings.items()},
            }, separators=(",", ":")), flush=True)
finally:
    database.dispose()
'''
    command([*compose, "run", "--rm", "--no-deps", "-T", "--user", "10001:10001", "archive-worker",
             "python", "-c", probe], env=env, timeout=180)


def _run_continuous(
    engine,
    api: _Api,
    inputs: list[_Input],
    compose: list[str],
    project: str,
    env: dict[str, str],
    run: Path,
    command: Callable,
    case: str,
    report: dict[str, Any],
    admin: tuple[str, str],
) -> None:
    narrow_api_checks = env.get("INGEST_ARCHIVE_COMPARE") == "1"
    storage_mode = env.get("INGEST_ARCHIVE_STORAGE") == "1"
    report["api_control_query"] = ("message_eq_plus_one_second_ecs_range"
                                    if narrow_api_checks else "message_eq_all_history")
    for item in inputs:
        if not item.existing_file:
            _start_agent(item, compose, project, env, command)
    time.sleep(2)
    stop = Event()
    feed_errors: list[str] = []
    samples: list[_ApiSample] = []
    api_durations_ms: list[float] = []
    writer_done_at: list[tuple[float, str]] = []
    report["before"] = _snapshot(
        engine, inputs, compose, env, command, time.monotonic()
    )
    report["volume_before"] = _volume_sizes(compose, env, command,
                                             allocated=storage_mode)
    if storage_mode:
        report["storage_series"] = [_storage_measurement(
            report["before"], report["volume_before"], "before_feed")]
    started = time.monotonic()
    # The writer runs independently of Docker/SQL/API observation latency.
    writer = Thread(
        target=_feed,
        args=(inputs, started, stop, samples, feed_errors, writer_done_at),
        name="task46-deterministic-writer",
        daemon=False,
    )
    writer.start()
    observations: list[dict[str, Any]] = []
    sample_errors: Counter[str] = Counter()
    sample_busy_retries: Counter[str] = Counter()
    measure_started = False
    next_observation = started + SAMPLE_INTERVAL_SECONDS
    next_api_poll = started + WARMUP_SECONDS
    try:
        while (
            time.monotonic() - started < WARMUP_SECONDS + MEASURE_SECONDS
            or writer.is_alive()
        ):
            now = time.monotonic()
            elapsed = now - started
            if not measure_started and elapsed >= WARMUP_SECONDS:
                report["measure_boundary_target_seconds"] = WARMUP_SECONDS
                if case in {"mixed", "mixed350"}:
                    file_input = next(item for item in inputs if item.existing_file)
                    read_started = time.monotonic()
                    report["existing_file_read_start"] = {
                        "observed_at": datetime.now(UTC).isoformat(),
                        "elapsed_seconds": round(read_started - started, 3),
                        "basis": "Fluent Bit container start requested; actual tail read is not directly signalled",
                    }
                    sample_step = max(150, file_input.expected_file_rows // 20)
                    with file_input.path.open(encoding="utf-8") as stream:
                        for index, line in enumerate(line for line in stream if not line.startswith("#")):
                            if index % sample_step == 0:
                                samples.append(
                                    _ApiSample(
                                        file_input.source_id, file_input.name, _rid(line),
                                        line.rstrip("\n"),
                                        report["existing_file_read_start"]["observed_at"],
                                        read_started,
                                    )
                                )
                    _start_agent(file_input, compose, project, env, command)
                    report["existing_file_read_start"]["start_request_lag_seconds"] = (
                        round(
                            read_started - started - WARMUP_SECONDS,
                            3,
                        )
                    )
                report["measure_boundary"] = _snapshot(
                    engine,
                    inputs,
                    compose,
                    env,
                    command,
                    started,
                    include_stats=False,
                )
                report["volume_measure_boundary"] = _volume_sizes(
                    compose, env, command, allocated=storage_mode)
                if storage_mode:
                    report["storage_series"].append(_storage_measurement(
                        report["measure_boundary"], report["volume_measure_boundary"],
                        "measure_boundary"))
                measure_started = True
                if case in THROUGHPUT_CASES:
                    report["segment_boundaries"] = [report["measure_boundary"]]
                next_observation = time.monotonic() + SAMPLE_INTERVAL_SECONDS
            if (case in THROUGHPUT_CASES and measure_started
                    and len(report["segment_boundaries"]) < 3
                    and elapsed >= WARMUP_SECONDS + 40 * len(report["segment_boundaries"])):
                report["segment_boundaries"].append(
                    _snapshot(engine, inputs, compose, env, command, started,
                              include_stats=False)
                )
            if now >= next_observation:
                observed = _snapshot(engine, inputs, compose, env, command, started)
                observations.append(_compact_observation(observed))
                if storage_mode and len(observations) % (STORAGE_SAMPLE_SECONDS // SAMPLE_INTERVAL_SECONDS) == 0:
                    report["storage_series"].append(_storage_measurement(
                        observed, _volume_sizes(compose, env, command, allocated=True), "feed"))
                next_observation += SAMPLE_INTERVAL_SECONDS
                if time.monotonic() > next_observation:
                    missed = (
                        math.floor(
                            (time.monotonic() - next_observation)
                            / SAMPLE_INTERVAL_SECONDS
                        )
                        + 1
                    )
                    report["missed_observation_intervals"] = (
                        report.get("missed_observation_intervals", 0) + missed
                    )
                    next_observation += missed * SAMPLE_INTERVAL_SECONDS
            if measure_started and now >= next_api_poll:
                sample_errors.update(_poll_samples(
                    api, samples, api_durations_ms, narrow_time=narrow_api_checks,
                    busy_retries=sample_busy_retries))
                next_api_poll = time.monotonic() + API_POLL_SECONDS
            time.sleep(0.05)
        writer.join(timeout=10)
        if writer.is_alive() or feed_errors:
            raise RuntimeError(f"Input feed failed: {feed_errors}")
        if not writer_done_at:
            raise RuntimeError("Input writer completion time was not recorded")
        report["input_writer_stopped_at"] = writer_done_at[0][1]
        report["writer_done_elapsed_seconds"] = round(writer_done_at[0][0] - started, 3)
        report["api_latency_at_measure_end"] = _samples_report(samples, inputs)
        report["api_measure_end_last_poll_elapsed_seconds"] = round(
            max((sample.last_poll_mono for sample in samples), default=started)
            - started,
            3,
        )
        report["measure_end"] = _snapshot(
            engine, inputs, compose, env, command, started
        )
        if report["archive_enabled"]:
            report["archive_pending_at_measure_end"] = _archive_pending_detail(engine, inputs)
        report["source_diagnostics_at_measure_end"] = {}
        for item in inputs:
            try:
                report["source_diagnostics_at_measure_end"][item.name] = api.request(
                    "GET", f"/diagnostics/sources/{item.source_id}", timeout=10,
                )
            except RuntimeError as error:
                report["source_diagnostics_at_measure_end"][item.name] = {"error": str(error)}
        if case in THROUGHPUT_CASES and not report["archive_enabled"] and not storage_mode:
            report["event_identities"] = _verify_event_identities(engine, inputs)
        if case in THROUGHPUT_CASES:
            report["segment_boundaries"].append(report["measure_end"])
            if len(report["segment_boundaries"]) != 4:
                raise RuntimeError("Three throughput segments were not observed")
            report["segment_rates"] = [
                _interval_rates(first, last, inputs)
                for first, last in pairwise(report["segment_boundaries"])
            ]
        report["volume_measure_end"] = _volume_sizes(compose, env, command,
                                                      allocated=storage_mode)
        if storage_mode:
            report["storage_series"].append(_storage_measurement(
                report["measure_end"], report["volume_measure_end"], "feed_end"))
        if not measure_started:
            raise RuntimeError("The 120-second measurement phase never started")
        if env.get("INGEST_ARCHIVE_DIAGNOSTIC") == "1":
            _archive_diagnostic_probe(compose, env, command)
        if env.get("INGEST_ARCHIVE_RESTART") == "1":
            command([*compose, "stop", "archive-worker"], env=env)
            stopped = _snapshot(engine, inputs, compose, env, command, started)
            time.sleep(10)
            command([*compose, "start", "archive-worker"], env=env)
            report["archive_restart"] = {
                "stopped_at": stopped["elapsed_seconds"],
                "pending_before_restart": {name: info["archive"]["complete_pending"]
                    for name, info in stopped["database"]["sources"].items()},
            }
        drain_started = writer_done_at[0][0]
        drain_deadline = drain_started + (0 if env.get("INGEST_ARCHIVE_DIAGNOSTIC") == "1"
                                          or case in THROUGHPUT_CASES and
                                          not report["archive_enabled"] and
                                          not storage_mode else DRAIN_SECONDS)
        latest = report["measure_end"]
        while time.monotonic() < drain_deadline:
            latest = _snapshot(engine, inputs, compose, env, command, started)
            observations.append(_compact_observation(latest))
            sample_errors.update(_poll_samples(
                api, samples, api_durations_ms, narrow_time=narrow_api_checks,
                busy_retries=sample_busy_retries))
            archive_pending = sum(info.get("archive", {}).get("complete_pending", 0)
                                  for info in latest["database"]["sources"].values())
            release_complete = (not storage_mode or not report["archive_enabled"] or all(
                latest["database"]["sources"][item.name]["archive"]["released_complete"]
                == item.submitted for item in inputs))
            if (_is_drained(_drain_state(latest, inputs, case)) and archive_pending == 0
                    and release_complete):
                break
            time.sleep(
                min(SAMPLE_INTERVAL_SECONDS, max(0, drain_deadline - time.monotonic()))
            )
        report["after_drain"] = latest
        if report["archive_enabled"]:
            report["archive_pending_after_drain"] = _archive_pending_detail(engine, inputs)
            worker_logs = command([*compose, "logs", "--no-color", "--tail", "1000",
                                   "archive-worker"], env=env, capture=True)
            report["archive_worker_log_errors"] = {
                "copy_failures": worker_logs.count("event archive copy failed"),
                "cleanup_failures": worker_logs.count("archive_cleanup_failed"),
                "tracebacks": worker_logs.count("Traceback (most recent call last)"),
            }
        report["drain_seconds"] = round(time.monotonic() - drain_started, 3)
        report["volume_after_drain"] = _volume_sizes(compose, env, command,
                                                     allocated=storage_mode)
        if storage_mode:
            report["storage_series"].append(_storage_measurement(
                report["after_drain"], report["volume_after_drain"], "drained"))
            for item in inputs:
                info = latest["database"]["sources"][item.name]
                expected = item.expected_file_rows if item.existing_file else item.submitted
                if (not _is_drained(_drain_state(latest, inputs, case))
                        or info["result_status"].get("complete", 0) != expected
                        or info["events"].get("complete", 0) != expected
                        or (report["archive_enabled"] and
                            info["archive"]["released_complete"] != expected)):
                    raise RuntimeError(f"Storage case did not drain to {expected} available events: {item.name}")
            observe_deadline = time.monotonic() + STORAGE_OBSERVE_SECONDS
            while time.monotonic() < observe_deadline:
                time.sleep(min(STORAGE_SAMPLE_SECONDS, observe_deadline - time.monotonic()))
                observed = _snapshot(engine, inputs, compose, env, command, started,
                                     include_stats=False)
                volumes = _volume_sizes(compose, env, command, allocated=True)
                report["storage_series"].append(_storage_measurement(
                    observed, volumes, "autovacuum_observation"))
            report["storage_after_observation"] = report["storage_series"][-1]
            report["storage_observation_seconds"] = STORAGE_OBSERVE_SECONDS
        if case in THROUGHPUT_CASES and (report["archive_enabled"] or storage_mode):
            report["event_identities"] = _verify_event_identities(engine, inputs, api)
        if storage_mode:
            for item in inputs:
                expected = item.expected_file_rows if item.existing_file else item.submitted
                if report["event_identities"][item.name]["complete_ecs_count"] != expected:
                    raise RuntimeError(f"Events API cannot read all {expected} unique events: {item.name}")
        report["observations"] = observations
        report["actual_observation_interval_seconds"] = _percentiles(
            [
                current["elapsed_seconds"] - previous["elapsed_seconds"]
                for previous, current in pairwise(observations)
            ]
        )
        report["reconciliation"] = _drain_state(latest, inputs, case)
        if case in {"mixed", "mixed350"}:
            file_name = next(item.name for item in inputs if item.existing_file)
            points = [report["measure_boundary"], *observations, report["after_drain"]]
            first_seen = next(
                (
                    point
                    for point in points
                    if sum(
                        part["high"]
                        for part in (
                            point["kafka"][file_name]["partitions"]
                            if "partitions" in point["kafka"][file_name]
                            else point["kafka"][file_name]
                        )
                    )
                    > 0
                ),
                None,
            )
            report["existing_file_broker_observation"] = {
                "first_positive_at": first_seen["observed_at"] if first_seen else None,
                "read_start_interval_basis": "from Fluent Bit container start request to first positive Kafka high sampled",
                "actual_read_start_unobserved": True,
            }
        report["api_latency"] = _samples_report(samples, inputs)
        report["api_observation_errors"] = dict(sample_errors)
        report["api_transient_busy_retries"] = dict(sample_busy_retries)
        report["api_observer_request_ms"] = _percentiles(api_durations_ms)
        report["api_observer_max_checks_per_cycle"] = 12
        report["input_files"] = _input_file_info(inputs)
        report["rates"] = {
            "warmup": _interval_rates(
                report["before"], report["measure_boundary"], inputs
            ),
            "main": _interval_rates(
                report["measure_boundary"], report["measure_end"], inputs
            ),
            "drain": _interval_rates(
                report["measure_end"], report["after_drain"], inputs
            )
            if report["after_drain"]["elapsed_seconds"]
            > report["measure_end"]["elapsed_seconds"]
            else None,
        }
        if case in {"mixed", "mixed350"}:
            file_item = next(item for item in inputs if item.existing_file)
            report["rates"]["warmup"]["sources"][file_item.name] = {
                "not_applicable": "file tail starts at the main boundary; boundary snapshot may already include its first records",
            }
            report["rates"]["main"]["sources"][file_item.name]["limitation"] = (
                "excludes any file records processed during agent startup and boundary snapshot"
            )
            from_start = _interval_rates(
                report["before"], report["measure_end"], [file_item]
            )
            actual = (
                report["measure_end"]["elapsed_seconds"]
                - report["existing_file_read_start"]["elapsed_seconds"]
            )
            file_rates = from_start["sources"][file_item.name]
            report["rates"]["existing_file_since_start"] = {
                "actual_seconds": round(actual, 3),
                "source": file_item.name,
                "broker_delta": file_rates["broker_delta"],
                "broker_rate_per_second": round(file_rates["broker_delta"] / actual, 3),
                "durable_delta": file_rates["durable_delta"],
                "durable_rate_per_second": round(
                    file_rates["durable_delta"] / actual, 3
                ),
                "committed_delta": file_rates["committed_delta"],
                "committed_rate_per_second": round(
                    file_rates["committed_delta"] / actual, 3
                ),
                "origin": "file agent container start request; actual read start is bounded by Kafka observation",
            }
        report["actual_main_interval_seconds"] = report["rates"]["main"][
            "actual_seconds"
        ]
        if report["actual_main_interval_seconds"] < 115:
            report["main_interval_limitation"] = (
                "Actual boundary snapshots covered fewer than 115 of 120 planned seconds"
            )
        report["input_profile_valid"] = all(
            item.submitted == item.rate * (WARMUP_SECONDS + MEASURE_SECONDS)
            and _percentiles(item.schedule_lag_ms)["p95"] <= 500
            for item in inputs
            if not item.existing_file
        )
        if case in THROUGHPUT_CASES:
            current = [item for item in inputs if not item.existing_file]
            report["broker_input_rate_per_second"] = sum(
                report["rates"]["main"]["sources"][item.name]["broker_rate_per_second"]
                for item in current
            )
            report["input_profile_valid"] = (report["input_profile_valid"]
                                             and report["broker_input_rate_per_second"] >= 350)
        report["input_profile_limits"] = {
            "max_schedule_lag_ms": 2000,
            "p95_schedule_lag_ms": 500,
        }
        if not report["input_profile_valid"]:
            raise RuntimeError(
                "Input writer did not sustain the declared rate; baseline case is invalid"
            )
        if report["actual_main_interval_seconds"] < 115:
            raise RuntimeError(
                "The measured main interval was shortened by observer/setup overhead"
            )
        for item in inputs:
            status = report["reconciliation"][item.name]["result_status"]
            if item.existing_file:
                expected_complete, expected_failed = item.expected_file_rows, 4
            else:
                expected_complete, expected_failed = item.submitted, 0
            if status.get("complete", 0) != expected_complete and _is_drained(
                report["reconciliation"]
            ):
                raise RuntimeError(
                    f"Unexpected complete normalization count for {item.name}"
                )
            if (
                _is_drained(report["reconciliation"])
                and status.get("failed", 0) != expected_failed
            ):
                raise RuntimeError(
                    f"Unexpected failed normalization count for {item.name}"
                )
            if status.get("failed", 0) > expected_failed or status.get("partial", 0):
                raise RuntimeError(
                    f"Unexpected partial or failed normalization for {item.name}"
                )
        if case == "single10":
            item = inputs[0]
            first = _line_for(WARMUP_SECONDS * item.rate).strip()
            measured_sample = next(
                (
                    sample
                    for sample in samples
                    if sample.input_name == item.name and sample.rid == _rid(first)
                ),
                None,
            )
            if measured_sample is None or measured_sample.first_seen_at is None:
                raise RuntimeError(
                    "The selected measured API sample is not available for UI control"
                )
            control = api.request(
                "POST",
                f"/events/sources/{item.source_id}/search",
                {
                    "filters": [{"field": "message", "operator": "eq", "value": first}],
                    "limit": 2,
                },
            )["items"]
            if len(control) != 1 or control[0]["fields"].get("url", {}).get(
                "query"
            ) != "rid=" + _rid(first):
                raise RuntimeError(
                    "The UI control record is not available from Events API"
                )
            from ingest_baseline_browser import check_ingest_events_ui

            check_ingest_events_ui(
                command,
                env,
                item.source_id,
                _rid(first),
                control[0]["event_timestamp"],
                admin[0],
                admin[1],
            )
            report["ui_control"] = {
                "source_id": item.source_id,
                "rid": _rid(first),
                "result": "visible",
            }
        else:
            report["ui_control"] = {"result": "covered_by_single10_case"}
    finally:
        stop.set()
        writer.join(timeout=10)


def run_ingest_baseline(
    compose: list[str],
    project: str,
    env: dict[str, str],
    run: Path,
    command: Callable,
    case: str,
    detailed: bool,
) -> dict[str, Any]:
    """Run one isolated TASK-46 case and emit a safe, one-line JSON result.

    The caller starts the existing development stack, verifies Kafka metadata,
    and performs its standard finally cleanup. This helper owns and removes the
    additional Fluent Bit containers. The matrix resets Compose data volumes
    between two measurements of each continuous case; ``restart`` is separate.
    """
    if case not in CASES:
        raise ValueError(f"Unsupported ingest baseline case: {case}")
    run = run.resolve()
    if not run.is_relative_to((ROOT / ".test_runs" / "runs").resolve()):
        raise RuntimeError("The ingest baseline run must be inside .test_runs/runs")
    if env.get("COMPOSE_PROJECT_NAME") != project or project == "diploma":
        raise RuntimeError("The ingest baseline requires its unique Compose project")
    from sqlalchemy import create_engine

    report: dict[str, Any] = {
        "case": case,
        "project": project,
        "archive_enabled": env.get("INGEST_ARCHIVE_ENABLED") == "1",
        "storage_mode": env.get("INGEST_ARCHIVE_STORAGE") == "1",
        "instrumented": detailed,
        "profile": "end-to-end --ingest-baseline",
        "fixture": _fixture_info(),
        "warmup_seconds": 0 if case == "restart" else WARMUP_SECONDS,
        "measure_seconds": 0 if case == "restart" else MEASURE_SECONDS,
        "maximum_drain_seconds": DRAIN_SECONDS,
        "sample_interval_seconds": SAMPLE_INTERVAL_SECONDS,
        "input_contract": "Fluent Bit 4.2.3 tail -> Kafka/SCRAM -> IIS W3C RuleV1 -> PostgreSQL -> Events API",
        "fluent_bit_settings": {
            "flush_seconds": 1,
            "tail_read_from_head": True,
            "tail_refresh_interval": "product_default_omitted",
            "tag": "diploma.agent.1",
            "output_format": "json",
            "timestamp_key": "timestamp",
            "security": "SASL_PLAINTEXT/SCRAM-SHA-512",
            "tail_db": "<topic>-t.db under isolated state bind",
        },
        "clock_basis": {
            "local_durations": "time.monotonic/perf_counter in host process",
            "cross_process": "UTC wall time, Docker host clock; API polling gives upper-bound latency",
        },
    }
    inputs: list[_Input] = []
    engine = None
    failure: str | None = None
    try:
        username, password = _create_admin(command, env)
        api = _Api(env)
        api.login(username, password)
        inputs = _prepare_inputs(
            api, run, project, _case_plan(case), env, compose, command,
            throughput=case in THROUGHPUT_CASES,
        )
        report["sources"] = [
            {
                "name": item.name,
                "source_id": item.source_id,
                "agent_id": item.agent_id,
                "topic": item.topic,
                "topic_identity": item.topic_identity,
                "host_topic_identity_diagnostic_untrusted": item.host_topic_identity_diagnostic,
                "topic_setup": "isolated_admin_precreate_then_agent_attach",
                "rate_lines_per_second": item.rate,
                "existing_file": item.existing_file,
            }
            for item in inputs
        ]
        report["topic_partition_counts"] = {
            name: len(info["partitions"])
            for name, info in _kafka_positions(inputs, env).items()
        }
        engine = create_engine(env["TEST_DATABASE_URL"])
        if detailed and case in THROUGHPUT_CASES:
            report["identity_query_before"] = _identity_query_diagnostic(engine, inputs)
        if case == "restart":
            _run_restart(
                engine, api, inputs, compose, project, env, run, command, report
            )
        else:
            _run_continuous(
                engine,
                api,
                inputs,
                compose,
                project,
                env,
                run,
                command,
                case,
                report,
                (username, password),
            )
        report["versions_and_limits"] = _version_metadata(compose, inputs, env, command)
        if detailed:
            if case in THROUGHPUT_CASES:
                report["identity_query_after"] = _identity_query_diagnostic(engine, inputs)
            report["consumer_timings"] = _timing_summary(compose, env, command, inputs)
            if any(
                report["consumer_timings"]
                .get("sources", {})
                .get(item.name, {})
                .get(
                    "window_count",
                    0,
                )
                == 0
                for item in inputs
            ):
                raise RuntimeError(
                    "Detailed consumer timing windows were not visible in API logs"
                )
            report["retry_observation"] = {
                name: {
                    kind: info["outcomes"].get(kind, 0)
                    for kind in (
                        "processing_retry",
                        "commit_retry",
                        "topic_check_retry",
                    )
                }
                for name, info in report["consumer_timings"].get("sources", {}).items()
            }
        else:
            report["retry_observation"] = {
                "count": None,
                "reason": "retry attempts are not observable from unique DB records",
            }
        if case == "restart":
            report["status"] = "restart_verified"
        elif report.get("api_observation_errors"):
            report["status"] = "measured_with_api_observer_errors"
        else:
            report["status"] = "measured"
    except Exception as error:
        failure = f"{type(error).__name__}: {error}"
        report["status"] = "failed"
        report["failure"] = failure
        raise
    finally:
        if engine is not None:
            engine.dispose()
        cleanup_errors = []
        for item in inputs:
            try:
                _stop_agent(item, project, env, command)
            except RuntimeError as error:
                cleanup_errors.append(str(error))
        report["fluent_bit_cleanup_errors"] = cleanup_errors
        before = report.get("before", {}).get("database", {})
        after = report.get("after_drain", {}).get("database", {})
        before_volumes = report.get("volume_before", {})
        after_volumes = report.get("volume_after_drain", {})
        summary = {
            "case": case,
            "project": project,
            "archive_enabled": report["archive_enabled"],
            "storage_mode": report["storage_mode"],
            "status": report["status"],
            "instrumented": detailed,
            "failure": report.get("failure"),
            "input_profile_valid": report.get("input_profile_valid"),
            "actual_main_interval_seconds": report.get("actual_main_interval_seconds"),
            "rates": report.get("rates"),
            "event_identities": report.get("event_identities"),
            "segment_rates": report.get("segment_rates"),
            "broker_input_rate_per_second": report.get("broker_input_rate_per_second"),
            "api_control_query": report.get("api_control_query"),
            "archive_catalog_at_measure_end": report.get("measure_end", {}).get("database", {}).get("archive_catalog"),
            "archive_catalog_after_drain": after.get("archive_catalog"),
            "archive_sources_at_measure_end": {
                name: info.get("archive") for name, info in
                report.get("measure_end", {}).get("database", {}).get("sources", {}).items()
            },
            "archive_sources_after_drain": {
                name: info.get("archive") for name, info in after.get("sources", {}).items()
            },
            "archive_restart": report.get("archive_restart"),
            "archive_pending_at_measure_end": report.get("archive_pending_at_measure_end"),
            "archive_pending_after_drain": report.get("archive_pending_after_drain"),
            "archive_worker_log_errors": report.get("archive_worker_log_errors"),
            "storage_after_observation": report.get("storage_after_observation"),
            "storage_observation_seconds": report.get("storage_observation_seconds"),
            "reconciliation": report.get("reconciliation"),
            "api": {
                name: {
                    key: value
                    for key, value in info.items()
                    if key
                    in {
                        "sample_size",
                        "observed",
                        "unavailable_at_end",
                        "never_polled",
                        "latency_seconds",
                        "actual_poll_gap_seconds",
                    }
                }
                for name, info in report.get("api_latency", {}).items()
            },
            "api_observer_request_ms": report.get("api_observer_request_ms"),
            "api_observation_errors": report.get("api_observation_errors"),
            "api_transient_busy_retries": report.get("api_transient_busy_retries"),
            "database_bytes_delta": after.get("database_bytes", 0)
            - before.get("database_bytes", 0)
            if before and after
            else None,
            "relation_total_bytes_delta": {
                name: info["total_bytes"] - before["relations"][name]["total_bytes"]
                for name, info in after.get("relations", {}).items()
            }
            if before and after
            else None,
            "volume_bytes_delta": {
                name: info["bytes"] - before_volumes[name]["bytes"]
                if info.get("bytes") is not None
                and before_volumes.get(name, {}).get("bytes") is not None
                else None
                for name, info in after_volumes.items()
            },
            "timing": {
                name: {
                    stage: {
                        "count": stats["count"],
                        "weighted_mean_ms": stats["weighted_mean_ms"],
                        "window_p95_ms_range": stats["window_p95_ms_range"],
                    }
                    for stage, stats in info["stages"].items()
                }
                for name, info in report.get("consumer_timings", {})
                .get("sources", {})
                .items()
            },
        }
        print(
            "INGEST_BASELINE_SUMMARY "
            + json.dumps(
                summary, ensure_ascii=False, separators=(",", ":"), default=str
            ),
            flush=True,
        )
        print(
            "INGEST_BASELINE_RESULT "
            + json.dumps(
                report, ensure_ascii=False, separators=(",", ":"), default=str
            ),
            flush=True,
        )
        if cleanup_errors and failure is None:
            raise RuntimeError("TASK-46 Fluent Bit cleanup was incomplete")
    return report
