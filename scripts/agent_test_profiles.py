"""Isolated TASK-21 verification using the project's Compose services.

Run from the repository root: python scripts/agent_test_profiles.py PROFILE.
Profiles: frontend, backend-db, kafka-integration, end-to-end, smoke-development,
smoke-production. Docker profiles use a unique Compose project and remove it in finally.
"""

from __future__ import annotations

import argparse
import ast
import hashlib
import http.client
import http.cookiejar
import json
import os
import re
import secrets
import shlex
import socket
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime, timedelta
from ipaddress import ip_address
from pathlib import Path
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from cryptography import x509
from cryptography.fernet import Fernet
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

ROOT = Path(__file__).resolve().parents[1]
BROKER_ONLY_BACKEND_TESTS = frozenset({
    "test_kafka_integration.py",
    "test_window_kafka_evidence.py",
    "test_agent_recovery.py",
    "test_managed_topic_fix52_4.py",
})


def backend_db_test_nodes() -> list[str]:
    """Select broker-independent backend tests for the PostgreSQL-only profile."""
    return sorted(str(path.relative_to(ROOT / "backend")) for path in
                  (ROOT / "backend/tests").glob("test_*.py")
                  if path.name not in BROKER_ONLY_BACKEND_TESTS)
COMPOSE = ["docker", "compose", "-f", str(ROOT / "docker-compose.yml")]
NPM = "npm.cmd" if os.name == "nt" else "npm"
INGEST_MATRIX_CASES = ("single10", "single30", "triple10", "mixed") * 2
INGEST_THROUGHPUT_CASES = ("single350", "triple350", "mixed350", "single350")
INGEST_ARCHIVE_COMPARE_CASES = (
    ("single350", False), ("single350", True),
    ("triple350", False), ("triple350", True),
    ("mixed350", False), ("mixed350", True),
    ("single350", False), ("single350", True),
)
INGEST_MATRIX_SELECTORS = {"all", "throughput-all", "archive-pair", "archive-compare",
                           "archive-diagnostic", "archive-storage-pair"}
BUILDKIT_IMAGE = "moby/buildkit:buildx-stable-1"
BUILDKIT_PULL_ATTEMPTS = 3
BUILDKIT_PULL_TIMEOUT_SECONDS = 240
BUILDKIT_INSPECT_TIMEOUT_SECONDS = 30


def pytest_addopts(run: Path) -> str:
    """Keep pytest's temporary files inside the run directory on every host OS."""
    base_temp = (run / "pytest").as_posix()
    options = f'-p no:cacheprovider --basetemp="{base_temp}"'
    if f"--basetemp={base_temp}" not in shlex.split(options):
        raise RuntimeError("Pytest temporary path was not preserved")
    return options


def validate_ingest_run_dir(value: str) -> Path:
    """Accept only a fresh, direct child reserved for one detached matrix."""
    run_root = ROOT / ".test_runs" / "runs"
    selected = Path(value)
    if (not selected.is_absolute() or selected.parent != run_root
            or not re.fullmatch(r"task46-detached-[0-9a-f]{32}", selected.name)):
        raise ValueError("--ingest-run-dir must be a unique absolute .test_runs/runs/task46-detached-<uuid> path")
    if not run_root.is_dir() or run_root.resolve(strict=True) != run_root:
        raise ValueError("The ingest run root must be a real directory inside this workspace")
    if (not selected.is_dir() or selected.is_symlink()
            or getattr(selected, "is_junction", lambda: False)()
            or selected.resolve(strict=True) != selected):
        raise ValueError("The ingest run directory must exist and must not be a link")
    permitted = {"stdout.log", "stderr.log", "launch.ps1", "launch.py", "pid.txt"}
    for entry in selected.iterdir():
        if (entry.name not in permitted or not entry.is_file() or entry.is_symlink()
                or getattr(entry, "is_junction", lambda: False)()
                or entry.name in {"stdout.log", "stderr.log"} and entry.stat().st_size):
            raise ValueError(f"The ingest run directory is not fresh: {entry.name}")
        if entry.name == "pid.txt" and entry.read_text(encoding="utf-8").strip() != str(os.getppid()):
            raise ValueError("The ingest run directory belongs to another launcher process")
    return selected


def command(args: list[str], *, env: dict[str, str], cwd: Path = ROOT, capture=False,
            timeout: int | None = None):
    try:
        result = subprocess.run(args, cwd=cwd, env=env, check=False,
                                text=True, capture_output=capture, timeout=timeout)
    except subprocess.TimeoutExpired:
        raise RuntimeError(f"Command timed out after {timeout}s: {' '.join(args[:5])}") from None
    if result.returncode:
        raise RuntimeError(f"Command failed ({result.returncode}): {' '.join(args[:5])}")
    return result.stdout if capture else ""


def pull_buildkit_for_ingest_matrix(env: dict[str, str]) -> None:
    """Bound only transient registry failures before creating the owned builder."""
    try:
        cached = subprocess.run(["docker", "image", "inspect", "--format", "{{.Id}}", BUILDKIT_IMAGE],
                                cwd=ROOT, env=env, check=False, text=True, capture_output=True,
                                timeout=BUILDKIT_INSPECT_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError("BuildKit image inspection timed out") from exc
    if cached.returncode == 0:
        image_id = cached.stdout.strip()
        if not image_id.startswith("sha256:"):
            raise RuntimeError("BuildKit image inspection returned an invalid ID")
        print(f"BuildKit image already present: {image_id}; pull skipped", flush=True)
        return
    if not any(marker in (cached.stderr or "").lower() for marker in ("no such image", "no such object")):
        raise RuntimeError("BuildKit image inspection failed without a missing-image result")
    transient = ("short read", "unexpected eof", "connection reset", "i/o timeout",
                 "tls handshake timeout", "context deadline exceeded", "temporary failure",
                 "network is unreachable", "no route to host", "502 bad gateway",
                 "503 service unavailable", "eof")
    for attempt in range(1, BUILDKIT_PULL_ATTEMPTS + 1):
        print(f"BuildKit image pull attempt {attempt}/{BUILDKIT_PULL_ATTEMPTS}: {BUILDKIT_IMAGE}", flush=True)
        try:
            result = subprocess.run(["docker", "pull", BUILDKIT_IMAGE], cwd=ROOT, env=env,
                                    check=False, text=True, capture_output=True,
                                    timeout=BUILDKIT_PULL_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            reason = f"timed out after {BUILDKIT_PULL_TIMEOUT_SECONDS}s"
            retryable = True
        else:
            if result.returncode == 0:
                print(f"BuildKit image pull succeeded on attempt {attempt}", flush=True)
                return
            diagnostic = result.stderr or result.stdout or ""
            reason = next((line.strip() for line in reversed(diagnostic.splitlines()) if line.strip()),
                          f"docker pull exited {result.returncode} without diagnostics")[:300]
            retryable = any(marker in reason.lower() for marker in transient)
        if not retryable or attempt == BUILDKIT_PULL_ATTEMPTS:
            raise RuntimeError(f"BuildKit image pull failed on attempt {attempt}: {reason}")
        delay = min(2**attempt, 4)
        print(f"BuildKit image pull attempt {attempt} failed: {reason}; retrying in {delay}s", flush=True)
        time.sleep(delay)


def free_port() -> int:
    with socket.socket() as address:
        address.bind(("127.0.0.1", 0))
        return address.getsockname()[1]


def _profile_ports() -> list[int]:
    # KAFKA_EXTERNAL_PORT is also bound inside the container. A free
    # loopback port can still be its internal listener or KRaft controller.
    ports = []
    for _ in range(32):
        port = free_port()
        if port not in (9092, 9093) and port not in ports:
            ports.append(port)
            if len(ports) == 4:
                return ports
    raise RuntimeError("Could not allocate distinct test ports outside Kafka listeners")


def secret_file(run: Path, name: str, value: str) -> Path:
    path = run / name
    path.write_text(value, encoding="utf-8")
    return path


def certificates(run: Path) -> dict[str, Path]:
    """Create disposable CA and localhost certificates for the production profile."""
    now = datetime.now(UTC)
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "TASK-21 test CA")])
    ca = (x509.CertificateBuilder().subject_name(ca_name).issuer_name(ca_name)
          .public_key(ca_key.public_key()).serial_number(x509.random_serial_number())
          .not_valid_before(now - timedelta(minutes=5)).not_valid_after(now + timedelta(days=2))
          .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
          .sign(ca_key, hashes.SHA256()))
    ca_path = run / "ca.pem"
    ca_path.write_bytes(ca.public_bytes(serialization.Encoding.PEM))
    result = {"KAFKA_CA_FILE": ca_path}
    for service, names in (("kafka", ["localhost", "kafka"]),
                           ("web", ["localhost", "proxy"])):
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, names[0])])
        san = [x509.DNSName(item) for item in names]
        san.append(x509.IPAddress(ip_address("127.0.0.1")))
        certificate = (x509.CertificateBuilder().subject_name(name).issuer_name(ca_name)
                       .public_key(key.public_key()).serial_number(x509.random_serial_number())
                       .not_valid_before(now - timedelta(minutes=5))
                       .not_valid_after(now + timedelta(days=2))
                       .add_extension(x509.SubjectAlternativeName(san), critical=False)
                       .sign(ca_key, hashes.SHA256()))
        pem = certificate.public_bytes(serialization.Encoding.PEM)
        key_pem = key.private_bytes(serialization.Encoding.PEM,
                                    serialization.PrivateFormat.PKCS8,
                                    serialization.NoEncryption())
        if service == "kafka":
            result["KAFKA_BROKER_PEM_FILE"] = run / "kafka_broker.pem"
            result["KAFKA_BROKER_PEM_FILE"].write_bytes(pem + key_pem)
        else:
            result["WEB_CERTIFICATE_FILE"] = run / "web_certificate.pem"
            result["WEB_PRIVATE_KEY_FILE"] = run / "web_private_key.pem"
            result["WEB_CERTIFICATE_FILE"].write_bytes(pem)
            result["WEB_PRIVATE_KEY_FILE"].write_bytes(key_pem)
    return result


def oidc_certificates(run: Path) -> dict[str, Path]:
    """A provider-only CA and certificate; neither is trusted globally."""
    now = datetime.now(UTC)
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "OIDC smoke CA")])
    ca = (x509.CertificateBuilder().subject_name(ca_name).issuer_name(ca_name)
          .public_key(ca_key.public_key()).serial_number(x509.random_serial_number())
          .not_valid_before(now - timedelta(minutes=5)).not_valid_after(now + timedelta(days=2))
          .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
          .sign(ca_key, hashes.SHA256()))
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "oidc-idp")])
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(ca_name)
            .public_key(key.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(minutes=5)).not_valid_after(now + timedelta(days=2))
            .add_extension(x509.SubjectAlternativeName([x509.DNSName("oidc-idp")]), critical=False)
            .sign(ca_key, hashes.SHA256()))
    paths = {"OIDC_STUB_CA_FILE": run / "oidc_ca.pem",
             "OIDC_STUB_CERT_FILE": run / "oidc_cert.pem",
             "OIDC_STUB_KEY_FILE": run / "oidc_key.pem"}
    paths["OIDC_STUB_CA_FILE"].write_bytes(ca.public_bytes(serialization.Encoding.PEM))
    paths["OIDC_STUB_CERT_FILE"].write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    paths["OIDC_STUB_KEY_FILE"].write_bytes(key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption()))
    return paths


def inventory(env: dict[str, str]) -> dict:
    return {
        "containers": command(["docker", "ps", "-a", "--format", "{{.ID}} {{.Names}}"], env=env, capture=True).splitlines(),
        "networks": command(["docker", "network", "ls", "--format", "{{.ID}} {{.Name}}"], env=env, capture=True).splitlines(),
        "volumes": command(["docker", "volume", "ls", "--format", "{{.Name}}"], env=env, capture=True).splitlines(),
        "images": command(["docker", "image", "ls", "-a", "--no-trunc", "--format", "{{.ID}} {{.Repository}}:{{.Tag}}"], env=env, capture=True).splitlines(),
        "builders": sorted(set(command(["docker", "buildx", "ls", "--format", "{{.Name}}"], env=env, capture=True).splitlines())),
        "default_cache": sorted(
            item["ID"] for line in command(["docker", "buildx", "du", "--format", "json"], env=env, capture=True).splitlines()
            if (item := json.loads(line)).get("ID")
        ),
    }


def remove_new_images(before: dict, env: dict[str, str], project: str,
                      profile: str, builder_images: set[str] | None = None,
                      extra_allowed_tags: tuple[str, ...] = ()) -> None:
    prior = set(before["images"])
    prior_ids = {entry.split(" ", 1)[0] for entry in prior}
    allowed = (f"{project}-", "fluent/fluent-bit:4.2.3", "fluent/fluent-bit:5.2.1",
               "node:20.19.5-bookworm-slim",
               "mcr.microsoft.com/playwright:v1.63.0-noble",
               "python:3.12-slim", "node:20.19.5-alpine", "nginx:1.30.5-alpine",
               "postgres:18", "apache/kafka:4.2.0")
    if profile == "external-end-to-end":
        allowed += ("wazuh/wazuh-indexer:",)
    for entry in inventory(env)["images"]:
        if entry in prior:
            continue
        image_id, tag = entry.split(" ", 1)
        if image_id in prior_ids:
            continue
        if tag == BUILDKIT_IMAGE and image_id not in (builder_images or set()):
            raise RuntimeError(f"New image has unclear ownership: {tag}")
        if (not tag.startswith(allowed) and tag not in extra_allowed_tags
                and image_id not in (builder_images or set())):
            owned_dangling = False
            if tag == "<none>:<none>" and project:
                details = json.loads(command(["docker", "image", "inspect", image_id], env=env, capture=True))
                if isinstance(details, list) and len(details) == 1 and isinstance(details[0], dict):
                    image = details[0]
                    config = image.get("Config")
                    labels = config.get("Labels") if isinstance(config, dict) else None
                    owned_dangling = (image.get("Id") == image_id and isinstance(labels, dict)
                        and labels.get("com.docker.compose.project") == project)
            if not owned_dangling:
                raise RuntimeError(f"New image has unclear ownership: {tag}")
        attached = command(["docker", "ps", "-a", "--filter", f"ancestor={image_id}",
                            "--format", "{{.ID}}"], env=env, capture=True).strip()
        if attached:
            raise RuntimeError(f"New image is still attached to a container: {tag}")
        command(["docker", "image", "rm", image_id], env=env)


def builder_image_ids(builder: str, env: dict[str, str]) -> set[str]:
    """Identify the exact image used by this run's BuildKit container before removal."""
    name = f"buildx_buildkit_{builder}0"
    rows = command(["docker", "ps", "-a", "--filter", f"name=^/{name}$",
                    "--format", "{{.ID}} {{.Names}}"], env=env, capture=True).splitlines()
    result = set()
    for row in rows:
        container_id, actual_name = row.split(" ", 1)
        if actual_name != name:
            raise RuntimeError(f"Unexpected builder container: {actual_name}")
        result.add(command(["docker", "inspect", "--type", "container", "--format", "{{.Image}}",
                            container_id], env=env, capture=True).strip())
    return result


def restore_buildkit_image_tag(before: dict, env: dict[str, str], builder_images: set[str]) -> None:
    """Restore the prior tag after this run's builder pulled a replacement image."""
    original_ids = {image_id for entry in before["images"]
                    for image_id, tag in [entry.split(" ", 1)] if tag == BUILDKIT_IMAGE}
    if not original_ids:
        return
    if len(original_ids) != 1:
        raise RuntimeError(f"Ambiguous prior {BUILDKIT_IMAGE} image")
    original_id = original_ids.pop()
    current = [entry.split(" ", 1) for entry in inventory(env)["images"]]
    if original_id not in {image_id for image_id, _ in current}:
        raise RuntimeError(f"Prior {BUILDKIT_IMAGE} image is missing: {original_id}")
    tagged_ids = {image_id for image_id, tag in current if tag == BUILDKIT_IMAGE}
    if tagged_ids == {original_id}:
        return
    if tagged_ids and not tagged_ids <= builder_images:
        raise RuntimeError(f"Current {BUILDKIT_IMAGE} image has unclear ownership")
    command(["docker", "image", "tag", original_id, BUILDKIT_IMAGE], env=env)
    restored_ids = {image_id for entry in inventory(env)["images"]
                    for image_id, tag in [entry.split(" ", 1)] if tag == BUILDKIT_IMAGE}
    if restored_ids != {original_id}:
        raise RuntimeError(f"Could not restore prior {BUILDKIT_IMAGE} image")


def record_compose_volumes(project: str, env: dict[str, str], run: Path) -> None:
    """Retain volume-to-container ownership before ordinary down loses it."""
    path = run / "compose-volume-mounts.json"
    records = json.loads(path.read_text(encoding="utf-8")) if path.exists() else []
    ids = command(["docker", "ps", "-aq", "--filter", f"label=com.docker.compose.project={project}"],
                  env=env, capture=True).splitlines()
    if ids:
        containers = json.loads(command(["docker", "inspect", "--type", "container", *ids], env=env, capture=True))
        for container in containers:
            labels = container["Config"]["Labels"]
            if labels.get("com.docker.compose.project") != project:
                raise RuntimeError("Volume inventory encountered a foreign container")
            for mount in container["Mounts"]:
                if mount["Type"] == "volume":
                    record = {"project": project, "container": container["Id"],
                              "service": labels["com.docker.compose.service"],
                              "volume": mount["Name"], "destination": mount["Destination"]}
                    if record not in records:
                        records.append(record)
    path.write_text(json.dumps(records, indent=2), encoding="utf-8")


def remove_recorded_volumes(project: str, env: dict[str, str], run: Path, before: dict, *,
                            preserve=frozenset()) -> None:
    path = run / "compose-volume-mounts.json"
    records = json.loads(path.read_text(encoding="utf-8")) if path.exists() else []
    present = set(command(["docker", "volume", "ls", "--format", "{{.Name}}"], env=env, capture=True).splitlines())
    for record in records:
        if record["project"] != project:
            raise RuntimeError("Volume ownership record belongs to another project")
        name = record["volume"]
        if name not in present or name in preserve:
            continue
        if name in before["volumes"]:
            raise RuntimeError("Refusing to remove a volume present before the run")
        if command(["docker", "ps", "-aq", "--filter", f"volume={name}"], env=env, capture=True).strip():
            raise RuntimeError(f"Recorded volume is still attached: {name}")
        details = json.loads(command(["docker", "volume", "inspect", name], env=env, capture=True))[0]
        labels = details.get("Labels") or {}
        if (details["Name"] != name or (labels.get("com.docker.compose.project") != project
                and "com.docker.volume.anonymous" not in labels)):
            raise RuntimeError(f"Recorded volume labels differ: {name}")
        command(["docker", "volume", "rm", name], env=env)
        present.remove(name)


def ingest_matrix_volume_names(compose: list[str], project: str, env: dict[str, str]) -> set[str]:
    """Resolve the exact named volumes that a matrix reset may remove."""
    if env.get("COMPOSE_PROJECT_NAME") != project or project == "diploma":
        raise RuntimeError("Ingest matrix requires its unique Compose project")
    config = json.loads(command([*compose, "config", "--format", "json"], env=env, capture=True))
    if config.get("name") != project:
        raise RuntimeError("Ingest matrix Compose project changed")
    volumes = config.get("volumes", {})
    if not {"postgres_data", "kafka_data"}.issubset(volumes):
        raise RuntimeError("Ingest matrix requires isolated PostgreSQL and Kafka volumes")
    names = set()
    for logical, volume in volumes.items():
        name = volume.get("name")
        if volume.get("external") or name != f"{project}_{logical}":
            raise RuntimeError(f"Unexpected ingest matrix volume: {logical}")
        names.add(name)
    return names


def assert_ingest_matrix_project_absent(project: str, env: dict[str, str], volumes: set[str]) -> None:
    """Check runtime resources only; project images remain between measurements."""
    for kind, args in (
        ("containers", ["docker", "ps", "-aq", "--filter", f"label=com.docker.compose.project={project}"]),
        ("volumes", ["docker", "volume", "ls", "--filter", f"label=com.docker.compose.project={project}", "--format", "{{.Name}}"]),
        ("networks", ["docker", "network", "ls", "--filter", f"label=com.docker.compose.project={project}", "--format", "{{.Name}}"]),
        ("Fluent Bit agents", ["docker", "ps", "-aq", "--filter", f"label=task46.project={project}"]),
    ):
        found = command(args, env=env, capture=True).strip()
        if found:
            raise RuntimeError(f"Ingest matrix {kind} remain for {project}: {found}")
    present = set(command(["docker", "volume", "ls", "--format", "{{.Name}}"],
                          env=env, capture=True).splitlines())
    if present & volumes:
        raise RuntimeError(f"Ingest matrix named volumes remain: {sorted(present & volumes)}")


def remove_owned_ingest_agents(project: str, env: dict[str, str]) -> None:
    """Recover exact matrix-owned agents if a case failed during its cleanup."""
    ids = command(["docker", "ps", "-aq", "--no-trunc", "--filter", f"label=task46.project={project}"],
                  env=env, capture=True).splitlines()
    for container_id in ids:
        details = json.loads(command(["docker", "inspect", "--type", "container", container_id],
                                     env=env, capture=True))
        labels = details[0].get("Config", {}).get("Labels", {}) if len(details) == 1 else {}
        if len(details) != 1 or details[0].get("Id") != container_id or labels.get("task46.project") != project:
            raise RuntimeError(f"Unproven ingest agent ownership: {container_id}")
        command(["docker", "rm", "-f", container_id], env=env)


def reset_ingest_matrix_stand(compose: list[str], project: str, env: dict[str, str],
                              run: Path, before: dict, volumes: set[str]) -> None:
    """Remove only verified project data before the next no-build startup."""
    agents = command(["docker", "ps", "-aq", "--filter", f"label=task46.project={project}"],
                     env=env, capture=True).strip()
    if agents:
        raise RuntimeError(f"Ingest agents remain before matrix reset: {agents}")
    if ingest_matrix_volume_names(compose, project, env) != volumes:
        raise RuntimeError("Ingest matrix Compose volumes changed")
    record_compose_volumes(project, env, run)
    records = json.loads((run / "compose-volume-mounts.json").read_text(encoding="utf-8"))
    current = set(command(["docker", "ps", "-aq", "--no-trunc", "--filter",
                           f"label=com.docker.compose.project={project}"],
                          env=env, capture=True).splitlines())
    mounted = {record["volume"] for record in records if record["container"] in current}
    if not {f"{project}_postgres_data", f"{project}_kafka_data"}.issubset(mounted):
        raise RuntimeError("PostgreSQL or Kafka volume is not mounted by this matrix stand")
    present = set(command(["docker", "volume", "ls", "--format", "{{.Name}}"],
                          env=env, capture=True).splitlines())
    if not volumes.issubset(present):
        raise RuntimeError("A declared matrix volume is absent before reset")
    if set(before["volumes"]) & (volumes | mounted):
        raise RuntimeError("Refusing to reset a pre-existing volume")
    for name in volumes | mounted:
        if name not in present:
            raise RuntimeError(f"Recorded matrix volume disappeared: {name}")
        details = json.loads(command(["docker", "volume", "inspect", name],
                                     env=env, capture=True))
        if len(details) != 1 or details[0].get("Name") != name:
            raise RuntimeError(f"Unproven matrix volume: {name}")
        labels = details[0].get("Labels") or {}
        if name in volumes:
            owned = labels.get("com.docker.compose.project") == project
        else:
            owned = "com.docker.volume.anonymous" in labels and name in mounted
        if not owned:
            raise RuntimeError(f"Matrix volume has foreign labels: {name}")
        attached = command(["docker", "ps", "-aq", "--no-trunc", "--filter", f"volume={name}"],
                           env=env, capture=True).splitlines()
        if not attached or not set(attached).issubset(current):
            raise RuntimeError(f"Matrix volume has foreign or missing attachments: {name}")
    command([*compose, "down", "--volumes", "--remove-orphans"], env=env)
    remove_recorded_volumes(project, env, run, before)
    assert_ingest_matrix_project_absent(project, env, volumes)


def ingest_matrix_identity(metadata: dict) -> dict:
    required = {"api", "postgres", "kafka", "kafka-acls", "migrate", "wal-decoder",
                "wal-bootstrap", "provisioner", "proxy", "frontend", "fluent_bit"}
    images = metadata.get("images", {})
    limits = metadata.get("container_limits", {})
    if not required.issubset(images) or not required.issubset(limits):
        raise RuntimeError("Ingest matrix image or limit metadata is incomplete")
    ids = {name: images[name].get("id") for name in sorted(required)}
    if not metadata.get("code_fingerprint_sha256") or not all(ids.values()):
        raise RuntimeError("Ingest matrix image IDs or code fingerprint are missing")
    return {"revision": metadata.get("revision"),
            "code_fingerprint_sha256": metadata["code_fingerprint_sha256"],
            "archive_worker_image_id": metadata.get("archive_worker_image_id"),
            "image_ids": ids,
            "container_limits": {name: limits[name] for name in sorted(required)}}


def verify_ingest_matrix_volumes(volumes: set[str], project: str,
                                 env: dict[str, str], before: dict) -> None:
    present = set(command(["docker", "volume", "ls", "--format", "{{.Name}}"],
                          env=env, capture=True).splitlines())
    if not volumes.issubset(present) or set(before["volumes"]) & volumes:
        raise RuntimeError("Ingest matrix data volumes are missing or pre-existing")
    for name in volumes:
        details = json.loads(command(["docker", "volume", "inspect", name],
                                     env=env, capture=True))
        if (len(details) != 1 or details[0].get("Name") != name
                or (details[0].get("Labels") or {}).get("com.docker.compose.project") != project):
            raise RuntimeError(f"Ingest matrix volume ownership differs: {name}")


def run_pipeline_cases(compose, project, env, run, before, services, mode, seed, rate):
    import shutil

    from managed_installed_https_scenarios import run_installed_https_smoke

    if mode == "finding-controls":
        from pipeline_findings import controls
        verify_api_metadata(compose, env)
        smoke_http(env, False)
        controls(env, run, command)
        return
    if mode == "findings":
        from pipeline_findings import synthetic
        verify_api_metadata(compose, env)
        synthetic(env, run, command)
        return
    if mode in ("prefix-probe", "analysis"):
        from pipeline_performance import run_history
        verify_kafka_metadata(compose, env)
        verify_api_metadata(compose, env)
        run_history(env, run, compose, command, mode)
        return
    cases = {"matrix-probe": ("restore-probe", "joint-probe"),
             "matrix": ("database", "archive", "mixed", "moving")}.get(mode, (mode,))
    failures = {}
    baseline = None
    for index, case in enumerate(cases):
        if index:
            volumes = ingest_matrix_volume_names(compose, project, env)
            verify_ingest_matrix_volumes(volumes, project, env, before)
            pg = project + "_postgres_data"
            if not seed or pg not in volumes:
                raise RuntimeError("Matrix PostgreSQL volume missing")
            record_compose_volumes(project, env, run)
            command([*compose, "down", "--remove-orphans"], env=env)
            remove_recorded_volumes(project, env, run, before, preserve={pg})
            verify_ingest_matrix_volumes({pg}, project, env, before)
            present = set(command(["docker","volume","ls","--format","{{.Name}}"],
                                  env=env,capture=True).splitlines())
            if (volumes-{pg}) & present:
                raise RuntimeError("Kafka or archive volume survived reset")
            check_config(compose, project, env, run)
            command([*compose, "up", "--no-build", "-d", "--wait", "postgres"], env=env)
            seed.reset()
            command([*compose, "up", "--no-build", "-d", "--wait", *services], env=env)
        verify_kafka_metadata(compose, env)
        verify_api_metadata(compose, env)
        target = run / ("pipeline-" + case)
        target.mkdir()
        shutil.copyfile(run / "ca.pem", target / "ca.pem")
        print("Pipeline case", case, "events/s", rate, flush=True)
        result = run_installed_https_smoke(env, project, target, production=False,
            compose=compose, command=command, pipeline=case, pipeline_rate=rate)
        if result is not None:
            checks, signatures = result
            if baseline is None:
                baseline = signatures
            if signatures != baseline:
                checks.append("different storage, points or detector results")
            if checks:
                failures[case] = checks
    if failures:
        raise RuntimeError(f"Pipeline gates failed {failures}")


def run_ingest_matrix(compose: list[str], project: str, env: dict[str, str], run: Path,
                      before: dict, services: list[str],
                      cases: tuple = INGEST_MATRIX_CASES) -> None:
    """Run fresh-data measurements with one build and identical images."""
    from ingest_baseline import _is_drained, _version_metadata, run_ingest_baseline

    volumes = ingest_matrix_volume_names(compose, project, env)
    verify_ingest_matrix_volumes(volumes, project, env, before)
    baseline_identity = None
    results = []
    storage_reports = []
    for index, selected in enumerate(cases, start=1):
        case, archive_enabled = selected if isinstance(selected, tuple) else (selected, False)
        case_services = [*services, *(["archive-worker"] if archive_enabled else [])]
        if index == 1 and archive_enabled:
            command([*compose, "up", "-d", "--no-build", "--wait", "archive-worker"], env=env)
        if index > 1:
            reset_ingest_matrix_stand(compose, project, env, run, before, volumes)
            check_config(compose, project, env, run)
            command([*compose, "up", "-d", "--no-build", "--wait", *case_services], env=env)
            verify_ingest_matrix_volumes(volumes, project, env, before)
            verify_kafka_metadata(compose, env)
            verify_api_metadata(compose, env)
            verify_agent_metadata(compose, project, env)
            smoke_http(env, False)
            current_identity = ingest_matrix_identity(_version_metadata(compose, [], env, command))
            if current_identity != baseline_identity:
                raise RuntimeError(f"Ingest matrix images, code or limits changed before case {index}")
        case_run = run / f"ingest-case-{index:02d}-{case}-{'archive' if archive_enabled else 'control'}"
        case_run.mkdir(exist_ok=False)
        case_env = {**env, "TEMP": str(case_run), "TMP": str(case_run), "TMPDIR": str(case_run),
                    "INGEST_ARCHIVE_ENABLED": "1" if archive_enabled else "0",
                    "INGEST_ARCHIVE_RESTART": "1" if archive_enabled and index == 2
                    and env.get("INGEST_ARCHIVE_STORAGE") != "1" else "0"}
        print(f"Ingest matrix case {index}/{len(cases)}: {case}; archive={archive_enabled}", flush=True)
        report = run_ingest_baseline(compose, project, case_env, case_run, command, case, False)
        identity = ingest_matrix_identity(report["versions_and_limits"])
        if archive_enabled:
            worker_limit = report["versions_and_limits"]["container_limits"].get("archive-worker")
            if worker_limit != {"memory_bytes": 512 * 1024 * 1024, "nano_cpus": 1_000_000_000}:
                raise RuntimeError(f"Archive worker resource limit changed: {worker_limit}")
        if baseline_identity is None:
            baseline_identity = identity
        elif identity != baseline_identity:
            raise RuntimeError(f"Ingest matrix images, code or limits changed during case {index}")
        reconciliation = report.get("reconciliation") or {}
        api_errors = sum(report.get("api_observation_errors", {}).values())
        residual = {name: {key: state[key] for key in (
            "agent_or_delivery_pending", "kafka_not_durable",
            "durable_not_acknowledged", "unexplained_residual")}
            for name, state in reconciliation.items()}
        unexplained = sum(item["unexplained_residual"] for item in residual.values())
        fully_drained = _is_drained(reconciliation) if reconciliation else False
        throughput = case in INGEST_THROUGHPUT_CASES
        comparable = (report["status"] == "measured" and report.get("input_profile_valid") is True
                      and api_errors == 0 and unexplained == 0
                      and (fully_drained if env.get("INGEST_ARCHIVE_STORAGE") == "1"
                           else throughput or fully_drained))
        if env.get("INGEST_ARCHIVE_STORAGE") == "1":
            if not comparable or not report.get("storage_after_observation"):
                raise RuntimeError(f"Storage comparison case {index} did not finish comparably")
            storage_reports.append(report)
        results.append({"index": index, "case": case, "archive_enabled": archive_enabled,
                        "status": report["status"],
                        "input_profile_valid": report.get("input_profile_valid"),
                        "api_observation_error_count": api_errors,
                        "residual": residual, "fully_drained": fully_drained,
                        "comparable": comparable})
    print("INGEST_BASELINE_MATRIX " + json.dumps({"project": project, "cases": results,
        "comparable_cases": sum(item["comparable"] for item in results),
        "code_fingerprint_sha256": baseline_identity["code_fingerprint_sha256"],
        "image_ids": baseline_identity["image_ids"]}, separators=(",", ":")), flush=True)
    if env.get("INGEST_ARCHIVE_STORAGE") == "1":
        control, archived = storage_reports
        control_ids = control["event_identities"]
        archive_ids = archived["event_identities"]
        if ({name: (info["complete_ecs_count"], info["rid_sha256"])
             for name, info in control_ids.items()} !=
                {name: (info["complete_ecs_count"], info["rid_sha256"])
                 for name, info in archive_ids.items()}):
            raise RuntimeError("Control and archive have different accessible ECS identities")
        first = control["storage_after_observation"]
        second = archived["storage_after_observation"]
        print("INGEST_STORAGE_COMPARISON " + json.dumps({
            "project": project,
            "case": control["case"],
            "event_identities": control_ids,
            "control": first,
            "archive": second,
            "combined_delta_bytes": second["combined_volume_bytes"] - first["combined_volume_bytes"],
            "database_delta_bytes": second["database_bytes"] - first["database_bytes"],
            "archive_file_compression_ratio": (
                round(second["archive_catalog"]["uncompressed_bytes"] /
                      second["archive_catalog"]["file_bytes"], 3)
                if second["archive_catalog"]["file_bytes"] else None),
        }, separators=(",", ":"), default=str), flush=True)


def compare_inventory(before: dict, after: dict, project: str) -> None:
    for kind in ("containers", "volumes", "images", "builders", "default_cache"):
        added = set(after[kind]) - set(before[kind])
        if added:
            raise RuntimeError(f"Resources remain after {project}: {kind}={sorted(added)[:8]}")
    builtin_networks = {"bridge", "host", "none"}
    before_networks = {
        item for item in before["networks"] if item.split(" ", 1)[1] not in builtin_networks
    }
    after_networks = {
        item for item in after["networks"] if item.split(" ", 1)[1] not in builtin_networks
    }
    added_networks = after_networks - before_networks
    if added_networks:
        raise RuntimeError(
            f"Resources remain after {project}: networks={sorted(added_networks)[:8]}"
        )


def frontend_artifact_snapshot() -> dict[str, tuple[int, str]]:
    frontend = ROOT / "frontend"
    paths = (
        frontend / "dist",
        frontend / "tsconfig.tsbuildinfo",
        frontend / "node_modules" / ".vite",
        frontend / "node_modules" / ".vite-temp",
        frontend / "node_modules" / ".cache",
        frontend / "test-results",
        frontend / "coverage",
    )
    snapshot: dict[str, tuple[int, str]] = {}
    for path in paths:
        if not path.exists():
            continue
        files = [path] if path.is_file() else sorted(
            item for item in path.rglob("*") if item.is_file()
        )
        for item in files:
            relative = str(item.relative_to(frontend))
            snapshot[relative] = (
                item.stat().st_size,
                hashlib.sha256(item.read_bytes()).hexdigest(),
            )
    return snapshot


def oidc_compose_overlay(run: Path, env: dict[str, str], project: str) -> Path:
    """Build a temporary IdP image and keep its listener on an internal project network."""
    context = run / "oidc-idp"
    context.mkdir()
    (context / "oidc_proxy_stub.py").write_bytes(
        (ROOT / "backend/tests/oidc_proxy_stub.py").read_bytes()
    )
    versions = subprocess.run(
        [sys.executable, "-c", (
            "import importlib.metadata as m; "
            "print(m.version('cryptography')); print(m.version('joserfc'))"
        )],
        cwd=ROOT, env=env, check=True, text=True, capture_output=True,
    ).stdout.splitlines()
    if len(versions) != 2:
        raise RuntimeError("Unable to resolve the pinned synthetic IdP dependencies")
    (context / "Dockerfile").write_text(
        "FROM python:3.12-slim\n"
        f"RUN python -m pip install --timeout 120 --retries 10 --no-cache-dir cryptography=={versions[0]} joserfc=={versions[1]}\n"
        "WORKDIR /app\nCOPY oidc_proxy_stub.py ./oidc_proxy_stub.py\n"
        "CMD [\"python\", \"/app/oidc_proxy_stub.py\"]\n",
        encoding="utf-8",
    )
    dev_http = env.get("OIDC_STUB_SCHEME") == "http"
    overlay = {
        "services": {
            "oidc-idp": {
                "image": f"{project}-oidc-idp",
                "build": {"context": str(context), "dockerfile": "Dockerfile"},
                "environment": {
                    "OIDC_STUB_PORT": env["OIDC_STUB_PORT"],
                    "OIDC_STUB_HOST": "oidc-idp",
                    "OIDC_STUB_BROWSER_HOST": "oidc-idp",
                    "OIDC_STUB_REALM_PATH": "/realms/master" if dev_http else "",
                    **({"OIDC_STUB_PUBLIC_ISSUER": env["OIDC_DEV_HTTP_ISSUER"]} if dev_http else {}),
                    **({} if dev_http else {
                        "OIDC_STUB_CERT_FILE": "/run/oidc/cert.pem",
                        "OIDC_STUB_KEY_FILE": "/run/oidc/key.pem",
                    }),
                },
                "volumes": [] if dev_http else [
                    f"{Path(env['OIDC_STUB_CERT_FILE']).resolve()}:/run/oidc/cert.pem:ro",
                    f"{Path(env['OIDC_STUB_KEY_FILE']).resolve()}:/run/oidc/key.pem:ro",
                ],
                **({"ports": [f"127.0.0.1:{env['OIDC_STUB_PUBLIC_PORT']}:{env['OIDC_STUB_PORT']}"]}
                   if dev_http else {}),
                "networks": ({"oidc-private": {"aliases": ["host.docker.internal"]},
                              "oidc-browser": {}}
                             if dev_http else ["oidc-private"]),
                "healthcheck": {
                    "test": ["CMD", "python", "-c",
                             f"import socket; s=socket.create_connection(('127.0.0.1',{env['OIDC_STUB_PORT']}),3); s.close()"],
                    "interval": "1s", "timeout": "3s", "retries": 30,
                },
                "mem_limit": "256m", "cpus": 1.0,
                "restart": "no",
            },
            "api": {
                "depends_on": {"oidc-idp": {"condition": "service_healthy"}},
                "networks": ["internal", "oidc-private"],
            },
            "proxy": {
                "networks": {
                    "internal": {"ipv4_address": env["PROXY_IP"]},
                    "oidc-private": {},
                },
            },
        },
        "networks": {"oidc-private": {"driver": "bridge", "internal": True},
                     **({"oidc-browser": {"driver": "bridge"}} if dev_http else {})},
    }
    path = run / "oidc-compose.json"
    path.write_text(json.dumps(overlay, indent=2) + "\n", encoding="utf-8")
    return path


def wazuh_compose_overlay(run: Path, env: dict[str, str]) -> Path:
    """Attach the pinned Wazuh Indexer to the same isolated Compose project."""
    source = ROOT / "backend" / "tests" / "opensearch-wazuh5"
    image = "wazuh/wazuh-indexer@sha256:70d7c42518e4e295a73947ef916fc26e67f81658dd0c892d7032018b296607ce"
    config = run / "wazuh-opensearch.yml"
    config.write_bytes((source / "opensearch.yml").read_bytes())
    password_file = Path(env["WAZUH_TEST_ADMIN_PASSWORD_FILE"])
    password_hash = command([
        "docker", "run", "--rm", "--entrypoint", "sh",
        "-v", f"{password_file.resolve()}:/tmp/admin-password:ro", image,
        "-c", ("OPENSEARCH_JAVA_HOME=/usr/share/wazuh-indexer/jdk "
               "/usr/share/wazuh-indexer/plugins/opensearch-security/tools/hash.sh "
               "-p \"$(cat /tmp/admin-password)\""),
    ], env=env, capture=True, timeout=60).strip()
    if not password_hash.startswith(("$2a$", "$2y$")):
        raise RuntimeError("Wazuh did not return a bcrypt admin hash")
    users = run / "wazuh-internal-users.yml"
    users.write_text(
        "_meta:\n  type: internalusers\n  config_version: 2\n"
        f"admin:\n  hash: '{password_hash}'\n  reserved: true\n"
        "  backend_roles:\n    - admin\n",
        encoding="utf-8",
    )
    overlay = {
        "services": {
            "postgres": {"ports": [env["POSTGRES_BIND"]]},
            "indexer": {
                "image": image,
                "environment": {
                    "OPENSEARCH_JAVA_OPTS": "-Xms1g -Xmx1g",
                },
                "ports": [f"127.0.0.1:{env['WAZUH_TEST_PORT']}:9200"],
                "volumes": [
                    f"{config.resolve()}:/usr/share/wazuh-indexer/config/opensearch.yml:ro",
                    f"{(Path(env['WAZUH_TEST_RUNTIME']) / 'certs').resolve()}:/usr/share/wazuh-indexer/config/certs:ro",
                    f"{users.resolve()}:/usr/share/wazuh-indexer/config/opensearch-security/internal_users.yml:ro",
                    "indexer_data:/var/lib/wazuh-indexer",
                ],
                "ulimits": {"memlock": {"soft": -1, "hard": -1}},
                "healthcheck": {
                    "test": ["CMD-SHELL", "test \"$(curl --silent --output /dev/null --write-out '%{http_code}' --cacert /usr/share/wazuh-indexer/config/certs/root-ca.pem https://localhost:9200/)\" = 401"],
                    "interval": "10s", "timeout": "5s", "retries": 18,
                    "start_period": "90s",
                },
                "mem_limit": "2g", "cpus": 2.0, "restart": "no",
                "networks": ["internal"],
            },
        },
        "volumes": {"indexer_data": {}},
    }
    path = run / "wazuh-compose.json"
    path.write_text(json.dumps(overlay, indent=2) + "\n", encoding="utf-8")
    return path


def prepare(run: Path, profile: str, *, include_oidc=True) -> tuple[dict[str, str], list[str], str]:
    suffix = uuid4().hex[:10]
    project = f"diploma_t21_{suffix}"
    db_port, kafka_port, proxy_port, https_port = _profile_ports()
    subnet = f"172.31.{100 + int(suffix[:2], 16) % 100}.0/24"
    db_password = secrets.token_urlsafe(24)
    wal_password = secrets.token_urlsafe(24)
    files = {
        "POSTGRES_PASSWORD_FILE": secret_file(run, "postgres_password", db_password),
        "KAFKA_ADMIN_PASSWORD_FILE": secret_file(run, "kafka_admin_password", secrets.token_urlsafe(32)),
        "KAFKA_READER_PASSWORD_FILE": secret_file(run, "kafka_reader_password", secrets.token_urlsafe(32)),
        "KAFKA_INGEST_PASSWORD_FILE": secret_file(run, "kafka_ingest_password", secrets.token_urlsafe(32)),
        "AGENT_CREDENTIALS_KEY_FILE": secret_file(run, "agent_credentials_key", Fernet.generate_key().decode()),
        "WAL_READER_PASSWORD_FILE": secret_file(run, "wal_reader_password", wal_password),
    }
    production = profile in {"smoke-production", "external-end-to-end", "managed-production"}
    files.update(certificates(run))
    if profile in {"smoke-development", "smoke-production"}:
        files.update(oidc_certificates(run))
    if production:
        files.update({
            "DATABASE_URL_FILE": secret_file(
                run, "database_url",
                f"postgresql+psycopg://diploma_user:{db_password}@postgres:5432/diploma_test",
            ),
            "WAL_DATABASE_URL_FILE": secret_file(
                run, "wal_database_url",
                f"postgresql+psycopg://diploma_wal_reader:{wal_password}@postgres:5432/diploma_test",
            ),
            "OIDC_STATE_SECRET_FILE": secret_file(run, "oidc_state_secret", secrets.token_urlsafe(40)),
            "OIDC_CLIENT_SECRET_FILE": secret_file(run, "oidc_client_secret", secrets.token_urlsafe(40)),
            "EXTERNAL_SECRET_KEY_FILE": secret_file(run, "external_secret_key", Fernet.generate_key().decode()),
        })
    env = {**os.environ, **{name: str(path) for name, path in files.items()},
           "COMPOSE_PROJECT_NAME": project, "POSTGRES_PASSWORD": db_password,
           "WAL_READER_PASSWORD": wal_password,
           "POSTGRES_DB": "diploma_test", "POSTGRES_BIND": f"127.0.0.1:{db_port}:5432",
           "KAFKA_BIND_ADDRESS": "127.0.0.1", "KAFKA_PUBLIC_HOST": "127.0.0.1",
           "KAFKA_HOST_PORT": str(kafka_port), "KAFKA_EXTERNAL_PORT": str(kafka_port),
           "PROXY_BIND": f"127.0.0.1:{proxy_port}:8080",
           "PUBLIC_ORIGIN": f"http://localhost:{proxy_port}",
           "COMPOSE_SUBNET": subnet, "COMPOSE_IP_RANGE": subnet.replace(".0/24", ".128/25"),
           "PROXY_IP": subnet.replace(".0/24", ".10"),
           "TEMP": str(run), "TMP": str(run), "TMPDIR": str(run),
           "PYTHONDONTWRITEBYTECODE": "1", "PIP_CACHE_DIR": str(run / "pip-cache"),
           "npm_config_cache": str(run / "npm-cache"),
           "PYTEST_ADDOPTS": pytest_addopts(run),
           "TEST_DATABASE_URL": f"postgresql+psycopg://diploma_user:{db_password}@127.0.0.1:{db_port}/diploma_test",
           "KAFKA_TEST_BOOTSTRAP_SERVERS": f"127.0.0.1:{kafka_port}",
           "KAFKA_TEST_SECURITY_PROTOCOL": "SASL_PLAINTEXT",
           "KAFKA_TEST_READER_PASSWORD_FILE": str(files["KAFKA_READER_PASSWORD_FILE"]),
           "KAFKA_TEST_ADMIN_PASSWORD_FILE": str(files["KAFKA_ADMIN_PASSWORD_FILE"]),
           "KAFKA_TEST_DEV_ALLOWED_BOOTSTRAP_SERVERS": f"127.0.0.1:{kafka_port},kafka:9092",
           }
    if profile == "external-end-to-end":
        indexer_port = free_port()
        runtime = run / "wazuh-runtime"
        env.update({"WAZUH_TEST_RUNTIME": str(runtime),
                    "WAZUH_TEST_PORT": str(indexer_port),
                    "WAZUH_TEST_BASE_URL": f"https://localhost:{indexer_port}",
                    "WAZUH_TEST_ADMIN_PASSWORD_FILE": str(secret_file(
                        run, "wazuh_initial_admin_password", "Aa1!" + secrets.token_urlsafe(28))),
                    "WAZUH_SMOKE_URL": f"https://localhost:{indexer_port}",
                    "WAZUH_SMOKE_CA": str(runtime / "certs" / "root-ca.pem")})
        command([sys.executable, str(ROOT / "backend" / "tests" / "opensearch-wazuh5" / "generate_certs.py")],
                env=env)
    if profile in {"smoke-development", "smoke-production"}:
        env.update({"OIDC_STUB_PORT": "19095", "OIDC_STUB_HOST": "oidc-idp",
                    "OIDC_STUB_BROWSER_HOST": "oidc-idp",
                    "OIDC_STUB_SCHEME": "https" if production else "http"})
    if profile == "smoke-development":
        env["EXTERNAL_SECRET_KEY"] = Fernet.generate_key().decode()
        env["OIDC_STUB_PUBLIC_PORT"] = str(free_port())
        env["OIDC_STUB_PORT"] = env["OIDC_STUB_PUBLIC_PORT"]
        env["OIDC_DEV_HTTP_ISSUER"] = f"http://localhost:{env['OIDC_STUB_PUBLIC_PORT']}/realms/master"
    else:
        env["OIDC_DEV_HTTP_ISSUER"] = ""
    if profile == "managed-development":
        env["DEV_HTTPS_BIND"] = f"127.0.0.1:{https_port}:8443"
    if production:
        env.update({
            "KAFKA_PUBLIC_HOST": "127.0.0.1",
            "PUBLIC_HOST": "localhost",
            "HTTP_BIND": f"127.0.0.1:{proxy_port}:80",
            "HTTPS_BIND": f"127.0.0.1:{https_port}:443",
            "PUBLIC_ORIGIN": f"https://localhost:{https_port}",
            "KAFKA_TEST_BOOTSTRAP_SERVERS": f"127.0.0.1:{kafka_port}",
            "KAFKA_TEST_SECURITY_PROTOCOL": "SASL_SSL",
            "KAFKA_TEST_CA_FILE": str(files["KAFKA_CA_FILE"]),
        })
        env.pop("KAFKA_TEST_DEV_ALLOWED_BOOTSTRAP_SERVERS", None)
    limits = run / "compose-limits.yml"
    limits.write_text("services:\n" + "".join(
        f"  {service}:\n    mem_limit: {memory}\n    cpus: 2.0\n"
        + ("    build:\n      network: host\n" if service in {"kafka", "kafka-acls"} else "")
        for service, memory in {
            "postgres": "768m", "kafka": "2g", "kafka-acls": "512m",
            "migrate": "512m", "api": "1g", "provisioner": "768m",
            "wal-bootstrap": "512m", "wal-decoder": "512m", "aggregate-worker": "768m", "detector-worker": "1g",
            "proxy": "256m", "frontend": "2g",
        }.items() if not production or service != "frontend"
    ), encoding="utf-8")
    compose = [*COMPOSE, "-f", str(ROOT / ("docker-compose.prod.yml" if production else "docker-compose.dev.yml"))]
    compose += ["-f", str(limits), "-p", project]
    if profile in {"managed-production", "external-end-to-end", "smoke-production"}:
        # Host-side assertions inspect the disposable database. Production
        # itself keeps PostgreSQL private; only this profile binds loopback.
        probe_ports = run / "managed-db-port.yml"
        probe_ports.write_text(
            "services:\n  postgres:\n    ports:\n      - '${POSTGRES_BIND}'\n",
            encoding="utf-8",
        )
        compose += ["-f", str(probe_ports)]
    if profile in {"smoke-development", "smoke-production"} and include_oidc:
        compose += ["-f", str(oidc_compose_overlay(run, env, project))]
    return env, compose, project


def check_config(compose: list[str], project: str, env: dict[str, str], run: Path):
    config = json.loads(command([*compose, "config", "--format", "json"], env=env, capture=True))
    if config["name"] != project:
        raise RuntimeError("Compose project name is not isolated")
    for name, volume in config.get("volumes", {}).items():
        if volume.get("external") or (volume.get("name") and not volume["name"].startswith(project + "_")):
            raise RuntimeError(f"Unsafe Compose volume {name}")
    for name, network in config.get("networks", {}).items():
        if network.get("external") or not network.get("name", "").startswith(project + "_"):
            raise RuntimeError(f"Unsafe Compose network {name}")
    if "oidc-idp" in config.get("services", {}):
        private = config.get("networks", {}).get("oidc-private", {})
        if not private.get("internal"):
            raise RuntimeError("Synthetic OIDC network is not marked internal")
        idp = config["services"]["oidc-idp"]
        expected_networks = ({"oidc-private": {"aliases": ["host.docker.internal"]},
                              "oidc-browser": {}}
                             if env.get("OIDC_STUB_SCHEME") == "http" else {"oidc-private": None})
        if idp.get("network_mode") or idp.get("networks") != expected_networks:
            raise RuntimeError(
                f"Synthetic OIDC provider networks differ from the profile: "
                f"actual={idp.get('networks')!r}, expected={expected_networks!r}"
            )
        expected_ports = ([{"mode": "ingress", "target": int(env["OIDC_STUB_PORT"]),
                            "published": env["OIDC_STUB_PUBLIC_PORT"],
                            "protocol": "tcp", "host_ip": "127.0.0.1"}]
                          if env.get("OIDC_STUB_SCHEME") == "http" else [])
        if idp.get("ports", []) != expected_ports:
            raise RuntimeError("Synthetic OIDC provider port binding differs from the profile")
        if "oidc-private" not in config["services"]["api"].get("networks", {}):
            raise RuntimeError("API cannot reach the isolated synthetic OIDC provider")
        if "oidc-private" not in config["services"]["proxy"].get("networks", {}):
            raise RuntimeError("Browser smoke network cannot reach the synthetic OIDC provider")
    for name, secret in config.get("secrets", {}).items():
        if not secret.get("file") or not Path(secret["file"]).resolve().is_relative_to(run):
            raise RuntimeError(f"Secret {name} is not isolated to this run")
    for name, service in config.get("services", {}).items():
        if service.get("privileged") or service.get("devices") or service.get("network_mode") or service.get("pid"):
            raise RuntimeError(f"Unsafe container privileges for {name}")
        if not service.get("mem_limit") or not service.get("cpus"):
            raise RuntimeError(f"Missing resource limit for {name}")
        if service.get("build"):
            context = Path(service["build"]["context"]).resolve()
            if (context not in {ROOT, ROOT / "backend", ROOT / "frontend", ROOT / "kafka"}
                    and not context.is_relative_to(run.resolve())):
                raise RuntimeError(f"Unexpected build context for {name}")
        for port in service.get("ports", []):
            if port.get("host_ip") not in {"127.0.0.1", "::1"}:
                raise RuntimeError(f"Port for {name} is not bound to loopback")
        for mount in service.get("volumes", []):
            if mount["type"] == "bind":
                source = Path(mount["source"]).resolve()
                if "docker.sock" in str(source).lower():
                    raise RuntimeError("Docker socket mount is forbidden")
                if (
                    source.is_relative_to(run)
                    or source == ROOT / "frontend" and name == "frontend"
                    or source in {ROOT / "nginx" / "dev.conf", ROOT / "nginx" / "prod.conf"}
                    and mount.get("read_only")
                ):
                    pass
                else:
                    raise RuntimeError(f"Unexpected bind mount for {name}: {source}")
            elif mount["type"] == "volume" and mount.get("source") not in config.get("volumes", {}):
                raise RuntimeError(f"Unknown Compose volume for {name}")


def host_kafka_metadata(options: dict[str, str]):
    """Allow Docker's published listener to become reachable after container health."""
    transient = {KafkaError._TRANSPORT, KafkaError._ALL_BROKERS_DOWN, KafkaError._TIMED_OUT}
    for attempt in range(5):
        try:
            return AdminClient(options).list_topics(timeout=15)
        except KafkaException as exc:
            error = exc.args[0] if exc.args else None
            if (not isinstance(error, KafkaError) or error.code() not in transient
                    or attempt == 4):
                raise
            time.sleep(2)
    raise AssertionError("Kafka metadata retry ended without a result")


def verify_kafka_metadata(compose: list[str], env: dict[str, str]) -> None:
    """Check the advertised external and internal listeners before live tests."""
    host = env["KAFKA_TEST_BOOTSTRAP_SERVERS"]
    options = {
        "bootstrap.servers": host,
        "security.protocol": env["KAFKA_TEST_SECURITY_PROTOCOL"],
        "sasl.mechanisms": "SCRAM-SHA-512",
        "sasl.username": "diploma-kafka-admin",
        "sasl.password": Path(env["KAFKA_TEST_ADMIN_PASSWORD_FILE"]).read_text(encoding="utf-8").strip(),
    }
    if env.get("KAFKA_TEST_CA_FILE"):
        options["ssl.ca.location"] = env["KAFKA_TEST_CA_FILE"]
    external = host_kafka_metadata(options)
    if not external.cluster_id or not external.brokers:
        raise RuntimeError("External Kafka metadata has no cluster ID or brokers")
    advertised = {(broker.host, broker.port) for broker in external.brokers.values()}
    expected_host, expected_port = host.rsplit(":", 1)
    if (expected_host, int(expected_port)) not in advertised:
        raise RuntimeError(f"Kafka advertises {advertised} instead of {host}")
    internal = command(
        [*compose, "exec", "-T", "kafka", "/opt/kafka/bin/kafka-cluster.sh",
         "cluster-id", "--bootstrap-server", "kafka:9092", "--command-config",
         "/tmp/diploma-kafka-admin.properties"], env=env, capture=True,
    )
    if external.cluster_id not in internal:
        raise RuntimeError("Internal and external Kafka listeners disagree on cluster ID")
    print(f"Kafka metadata verified: cluster={external.cluster_id}, external={host}, internal=kafka:9092", flush=True)


def private_kafka_topics(compose: list[str], env: dict[str, str]) -> set[str]:
    """List production topics through the isolated Kafka network."""
    output = command(
        [*compose, "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh",
         "--bootstrap-server", "kafka:9092", "--command-config",
         "/tmp/diploma-kafka-admin.properties", "--list"],
        env=env, capture=True,
    )
    return set(output.splitlines())


def verify_private_kafka_metadata(compose: list[str], env: dict[str, str]) -> None:
    """Confirm production Kafka is private and API can reach its internal listener."""
    container = command([*compose, "ps", "-q", "kafka"], env=env, capture=True).strip()
    if not container:
        raise RuntimeError("Private Kafka container is unavailable")
    details = json.loads(command(["docker", "inspect", container], env=env, capture=True))[0]
    if details["HostConfig"]["PortBindings"]:
        raise RuntimeError("Production Kafka unexpectedly publishes a host port")
    cluster = command(
        [*compose, "exec", "-T", "kafka", "/opt/kafka/bin/kafka-cluster.sh",
         "cluster-id", "--bootstrap-server", "kafka:9092", "--command-config",
         "/tmp/diploma-kafka-admin.properties"],
        env=env, capture=True,
    )
    script = (
        "import os,pathlib; from confluent_kafka.admin import AdminClient; "
        "c={'bootstrap.servers':'kafka:9092','security.protocol':os.environ['KAFKA_SECURITY_PROTOCOL'],"
        "'sasl.mechanisms':'SCRAM-SHA-512','sasl.username':os.environ['KAFKA_RUNTIME_USERNAME'],"
        "'sasl.password':pathlib.Path(os.environ['KAFKA_RUNTIME_PASSWORD_FILE']).read_text().strip()}; "
        "m=AdminClient(c).list_topics(timeout=15); print(m.cluster_id)"
    )
    api_cluster = command([*compose, "exec", "-T", "api", "python", "-c", script],
                          env=env, capture=True).strip()
    if not api_cluster or api_cluster not in cluster:
        raise RuntimeError("Production API and private Kafka disagree on cluster ID")
    private_kafka_topics(compose, env)
    print(f"Private Kafka metadata verified: cluster={api_cluster}, no published port", flush=True)


def verify_api_metadata(compose: list[str], env: dict[str, str]) -> None:
    script = (
        "import os,pathlib; from confluent_kafka.admin import AdminClient; "
        "c={'bootstrap.servers':'kafka:9092','security.protocol':os.environ['KAFKA_SECURITY_PROTOCOL'],"
        "'sasl.mechanisms':'SCRAM-SHA-512','sasl.username':os.environ['KAFKA_RUNTIME_USERNAME'],"
        "'sasl.password':pathlib.Path(os.environ['KAFKA_RUNTIME_PASSWORD_FILE']).read_text().strip()}; "
        "ca=os.environ.get('KAFKA_CA_FILE'); "
        "c.update({'ssl.ca.location':ca}) if ca else None; "
        "m=AdminClient(c).list_topics(timeout=15); print(m.cluster_id)"
    )
    internal = command([*compose, "exec", "-T", "api", "python", "-c", script], env=env, capture=True).strip()
    options = {
        "bootstrap.servers": env["KAFKA_TEST_BOOTSTRAP_SERVERS"],
        "security.protocol": env["KAFKA_TEST_SECURITY_PROTOCOL"],
        "sasl.mechanisms": "SCRAM-SHA-512",
        "sasl.username": "diploma-kafka-admin",
        "sasl.password": Path(env["KAFKA_TEST_ADMIN_PASSWORD_FILE"]).read_text(encoding="utf-8").strip(),
    }
    if env.get("KAFKA_TEST_CA_FILE"):
        options["ssl.ca.location"] = env["KAFKA_TEST_CA_FILE"]
    external = host_kafka_metadata(options)
    if internal != external.cluster_id:
        raise RuntimeError("API and external Kafka clients disagree on cluster ID")
    print(f"API metadata verified: cluster={internal}, internal=kafka:9092", flush=True)


def verify_agent_metadata(compose: list[str], project: str, env: dict[str, str]) -> None:
    kafka_container = command([*compose, "ps", "-q", "kafka"], env=env, capture=True).strip()
    if not kafka_container:
        raise RuntimeError("Kafka container is unavailable for agent metadata")
    script = (
        "import os,pathlib; from confluent_kafka.admin import AdminClient; "
        "c={'bootstrap.servers':os.environ['KAFKA_TEST_BOOTSTRAP_SERVERS'],"
        "'security.protocol':os.environ['KAFKA_TEST_SECURITY_PROTOCOL'],"
        "'sasl.mechanisms':'SCRAM-SHA-512','sasl.username':'diploma-kafka-admin',"
        "'sasl.password':pathlib.Path('/test/admin').read_text().strip()}; "
        "c.update({'ssl.ca.location':'/test/ca'}) if os.path.exists('/test/ca') else None; "
        "m=AdminClient(c).list_topics(timeout=15); print(m.cluster_id)"
    )
    args = ["docker", "run", "--rm", "--memory", "512m", "--cpus", "1",
            "--network", f"container:{kafka_container}",
            "-v", f"{Path(env['KAFKA_TEST_ADMIN_PASSWORD_FILE']).resolve()}:/test/admin:ro",
            "-e", "KAFKA_TEST_BOOTSTRAP_SERVERS", "-e", "KAFKA_TEST_SECURITY_PROTOCOL"]
    if env.get("KAFKA_TEST_CA_FILE"):
        args += ["-v", f"{Path(env['KAFKA_TEST_CA_FILE']).resolve()}:/test/ca:ro"]
    agent_cluster = command([*args, f"{project}-api", "python", "-c", script], env=env, capture=True).strip()
    host_options = {
        "bootstrap.servers": env["KAFKA_TEST_BOOTSTRAP_SERVERS"],
        "security.protocol": env["KAFKA_TEST_SECURITY_PROTOCOL"],
        "sasl.mechanisms": "SCRAM-SHA-512", "sasl.username": "diploma-kafka-admin",
        "sasl.password": Path(env["KAFKA_TEST_ADMIN_PASSWORD_FILE"]).read_text(encoding="utf-8").strip(),
    }
    if env.get("KAFKA_TEST_CA_FILE"):
        host_options["ssl.ca.location"] = env["KAFKA_TEST_CA_FILE"]
    if agent_cluster != host_kafka_metadata(host_options).cluster_id:
        raise RuntimeError("Test agent and host Kafka cluster IDs disagree")
    print(f"Test agent metadata verified: cluster={agent_cluster}, external={env['KAFKA_TEST_BOOTSTRAP_SERVERS']}", flush=True)


def smoke_http(env: dict[str, str], production: bool) -> None:
    bind = env["HTTPS_BIND"] if production else env["PROXY_BIND"]
    port = bind.split(":")[1]
    url = f"{'https' if production else 'http'}://localhost:{port}"
    context = ssl.create_default_context(cafile=env["KAFKA_CA_FILE"]) if production else None
    deadline = time.monotonic() + 35
    while True:
        try:
            with urllib.request.urlopen(url + "/api/v1/health/ready", context=context, timeout=5) as response:
                if response.status == 200 and json.load(response).get("status") == "ok":
                    break
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError):
            pass
        if time.monotonic() >= deadline:
            raise RuntimeError("API readiness through proxy failed")
        time.sleep(1)
    if production:
        import re
        def response(path: str):
            try:
                with urllib.request.urlopen(url + path, context=context, timeout=15) as result:
                    return result.status, result.headers, result.read()
            except urllib.error.HTTPError as error:
                return error.code, error.headers, error.read()

        status, headers, html = response("/login")
        if status != 200 or "text/html" not in headers.get("Content-Type", "") or b"/assets/" not in html:
            raise RuntimeError("Production login route did not serve React HTML")
        for path in ("/", "/agents", "/events", "/administration", "/normalizers/new",
                     "/external-connections", "/external-sources", "/sources",
                     "/findings", "/detectors", "/detectors/new", "/detectors/00000000-0000-4000-8000-000000000001"):
            route_status, route_headers, _ = response(path)
            if route_status != 200 or "text/html" not in route_headers.get("Content-Type", ""):
                raise RuntimeError(f"Production UI route failed: {path}")
        assets = re.findall(rb'(?:src|href)="(/assets/[^\"]+)"', html)
        if not assets or not any(asset.endswith(b".js") for asset in assets):
            raise RuntimeError("Production HTML has no JavaScript assets")
        for asset in assets:
            asset_status, asset_headers, asset_body = response(asset.decode("ascii"))
            if asset_status != 200 or not asset_body or "text/html" in asset_headers.get("Content-Type", ""):
                raise RuntimeError(f"Production asset failed: {asset.decode('ascii')}")
        for path in ("/api", "/api/v1/does-not-exist", "/assets/missing.js", "/docs", "/redoc", "/openapi.json"):
            error_status, _, error_body = response(path)
            if error_status < 400 or b'<div id="root"' in error_body:
                raise RuntimeError(f"Production route unexpectedly served React: {path}")
    else:
        with urllib.request.urlopen(url + "/agents", timeout=15) as response:
            if response.status != 200 or "text/html" not in response.headers.get("Content-Type", ""):
                raise RuntimeError("Frontend route through proxy failed")
    print(f"Proxy smoke passed: {url} (API and frontend)", flush=True)


def oidc_administration_smoke(compose: list[str], env: dict[str, str], production: bool, keep_active=False) -> None:
    """Exercise managed OIDC through the same proxy and database as the smoke profile."""
    port = (env["HTTPS_BIND"] if production else env["PROXY_BIND"]).split(":")[1]
    base = f"{'https' if production else 'http'}://localhost:{port}"
    context = ssl.create_default_context()
    if production:
        context.load_verify_locations(cafile=env["OIDC_STUB_CA_FILE"])
        context.load_verify_locations(cafile=env["KAFKA_CA_FILE"])
    class FixtureHTTPSConnection(http.client.HTTPSConnection):
        def __init__(self, host, **kwargs):
            super().__init__(host, **kwargs)
            original_connect = self._create_connection

            def mapped_connect(address, *args, **kwargs):
                if address[0] == "oidc-idp":
                    address = ("127.0.0.1", address[1])
                return original_connect(address, *args, **kwargs)

            self._create_connection = mapped_connect

    class FixtureHTTPSHandler(urllib.request.HTTPSHandler):
        def https_open(self, request):
            return self.do_open(FixtureHTTPSConnection, request, context=self._context)

    jar = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}),
                                         urllib.request.HTTPCookieProcessor(jar),
                                         FixtureHTTPSHandler(context=context))
    password = secrets.token_urlsafe(24)
    create = (
        "import os,app.cli as cli; "
        "cli.getpass.getpass=lambda prompt: os.environ['TASK27_ADMIN_PASSWORD']; "
        "raise SystemExit(cli.create_admin('task27admin','OIDC smoke admin'))"
    )
    command([*compose, "exec", "-T", "-e", f"TASK27_ADMIN_PASSWORD={password}",
             "api", "python", "-c", create], env=env)

    def call(path: str, method="GET", payload=None, csrf=None, content_type="application/json"):
        headers = {"Content-Type": content_type} if payload is not None else {}
        if csrf:
            headers["X-CSRF-Token"] = csrf
        data = (json.dumps(payload).encode() if content_type == "application/json"
                else payload) if payload is not None else None
        request = urllib.request.Request(base + path, data=data, headers=headers, method=method)
        try:
            with opener.open(request, timeout=20) as response:
                body = response.read()
                return response.status, json.loads(body) if response.headers.get_content_type() == "application/json" else None
        except urllib.error.HTTPError as error:
            body = error.read()
            try:
                return error.code, json.loads(body)
            except ValueError:
                return error.code, None

    status, local = call("/api/v1/auth/local/login", "POST", {
        "username": "task27admin", "password": password,
    })
    if status != 200 or not local.get("csrf_token"):
        raise RuntimeError("OIDC smoke local admin login failed")
    csrf = local["csrf_token"]
    status, current = call("/api/v1/oidc-provider")
    if status != 200 or current["mode"] != "env":
        raise RuntimeError("OIDC smoke initial configuration invalid")
    if production:
        status, refused = call("/api/v1/oidc-provider/draft", "PUT", {
            "version": current["version"],
            "issuer_url": "http://oidc-idp:19095/realms/master",
            "client_id": "smoke-client",
            "client_secret": "synthetic-smoke-secret",
            "redirect_uri": base + "/api/v1/auth/oidc/callback",
            "scopes": ["openid"],
        }, csrf)
        if status != 422 or refused["code"] != "oidc_https_required":
            raise RuntimeError("Production accepted a development HTTP issuer")
    dev_http = not production
    issuer = (env["OIDC_DEV_HTTP_ISSUER"] if dev_http
              else f"https://oidc-idp:{env['OIDC_STUB_PORT']}")
    status, saved = call("/api/v1/oidc-provider/draft", "PUT", {
        "version": current["version"], "issuer_url": issuer, "client_id": "smoke-client",
        "client_secret": "synthetic-smoke-secret",
        "redirect_uri": base + "/api/v1/auth/oidc/callback",
        "scopes": ["openid", "profile", "email"],
    }, csrf)
    if status != 200 or not saved["draft"]["has_secret"]:
        raise RuntimeError("OIDC smoke draft save failed")
    status, failure = call("/api/v1/oidc-provider/draft/check", "POST", {"version": saved["version"]}, csrf)
    if production and (status != 422 or failure["code"] not in {"oidc_tls_invalid", "oidc_hostname_mismatch"}):
        if isinstance(failure, dict) and failure.get("code") == "oidc_unreachable":
            diagnostic = (
                "import socket; h='oidc-idp'; p=" + env["OIDC_STUB_PORT"] + "; "
                "print('DNS', socket.getaddrinfo(h,p,type=socket.SOCK_STREAM)); "
                "s=socket.create_connection((h,p),timeout=5); print('TCP connected'); s.close()"
            )
            result = subprocess.run([*compose, "exec", "-T", "api", "python", "-c", diagnostic],
                                    env=env, text=True, capture_output=True, check=False)
            print(f"OIDC route diagnostic: exit={result.returncode}; stdout={result.stdout[-1200:]}; stderr={result.stderr[-1200:]}", flush=True)
        raise RuntimeError(f"OIDC smoke untrusted CA refusal: HTTP {status}, code {failure.get('code') if isinstance(failure, dict) else None}")
    if production:
        ca = Path(env["OIDC_STUB_CA_FILE"]).read_bytes()
        status, saved = call(f"/api/v1/oidc-provider/draft/ca?version={saved['version']}",
                             "PUT", ca, csrf, "application/x-pem-file")
        if status != 200 or not saved["draft"]["has_ca"]:
            raise RuntimeError("OIDC smoke CA upload failed")
    elif status != 200 or not failure.get("checked"):
        raise RuntimeError(f"OIDC smoke dev discovery failed: HTTP {status}, response={failure!r}")
    idp_ip = command([*compose, "exec", "-T", "api", "python", "-c",
                      "import socket; print(socket.gethostbyname('oidc-idp'))"],
                     env=env, capture=True).strip()
    status, wrong_host = call("/api/v1/oidc-provider/draft", "PUT", {
        "version": saved["version"],
        "issuer_url": f"{'http' if dev_http else 'https'}://{idp_ip}:{env['OIDC_STUB_PORT']}" + ("/realms/master" if dev_http else ""),
        "client_id": "smoke-client",
        "redirect_uri": base + "/api/v1/auth/oidc/callback",
        "scopes": ["openid", "profile", "email"],
    }, csrf)
    if dev_http:
        if status != 422 or wrong_host["code"] != "oidc_https_required":
            raise RuntimeError("OIDC smoke foreign HTTP issuer was accepted")
        restore_version = saved["version"]
    else:
        if status != 200:
            raise RuntimeError("OIDC smoke hostname setup failed")
        status, failure = call("/api/v1/oidc-provider/draft/check", "POST", {"version": wrong_host["version"]}, csrf)
        if status != 422 or failure["code"] != "oidc_hostname_mismatch":
            raise RuntimeError(f"OIDC smoke wrong hostname refusal: HTTP {status}, code {failure.get('code') if isinstance(failure, dict) else None}")
        restore_version = wrong_host["version"]
    status, saved = call("/api/v1/oidc-provider/draft", "PUT", {
        "version": restore_version, "issuer_url": issuer,
        "client_id": "smoke-client",
        "redirect_uri": base + "/api/v1/auth/oidc/callback",
        "scopes": ["openid", "profile", "email"],
    }, csrf)
    if status != 200:
        raise RuntimeError("OIDC smoke valid issuer restore failed")
    status, checked = call("/api/v1/oidc-provider/draft/check", "POST", {"version": saved["version"]}, csrf)
    if status != 200 or not checked["checked"]:
        raise RuntimeError("OIDC smoke discovery check failed")
    oidc_browser_trial(compose, env, production, password)
    status, tried = call("/api/v1/oidc-provider")
    if status != 200 or tried["mode"] != "managed":
        raise RuntimeError("OIDC smoke activation did not persist")
    status, session = call("/api/v1/auth/session")
    if status != 200 or session["user"]["username"] != "task27admin":
        raise RuntimeError("OIDC trial replaced local admin session")
    if call("/api/v1/auth/methods")[1]["oidc_enabled"] is not True:
        raise RuntimeError("OIDC smoke runtime method did not update")
    if keep_active:
        return
    call("/api/v1/auth/logout", "POST", {}, csrf)
    status, local = call("/api/v1/auth/local/login", "POST", {
        "username": "task27admin", "password": password,
    })
    if status != 200:
        raise RuntimeError("OIDC smoke local fallback failed")
    status, disabled = call("/api/v1/oidc-provider/disable", "POST", {"version": checked["version"]}, local["csrf_token"])
    if status != 200 or disabled["mode"] != "disabled":
        raise RuntimeError("OIDC smoke disable failed")
    command([*compose, "restart", "api"], env=env)
    deadline = time.monotonic() + 60
    while True:
        try:
            status, methods = call("/api/v1/auth/methods")
        except urllib.error.URLError:
            status, methods = 0, None
        if status == 200 and isinstance(methods, dict):
            if methods["oidc_enabled"] is not False:
                raise RuntimeError("OIDC smoke disabled state did not survive restart")
            break
        if time.monotonic() >= deadline:
            raise RuntimeError(f"OIDC smoke API did not recover after restart: HTTP {status}")
        time.sleep(1)
    print(f"OIDC administration smoke passed: {base} with isolated IdP {issuer}", flush=True)


def oidc_browser_trial(compose: list[str], env: dict[str, str], production: bool,
                       password: str) -> None:
    """Verify trial and active login in Chromium; trust the test CA only in production."""
    run = Path(env["TEMP"])
    if not production:
        chrome = next((candidate for candidate in (
            r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
        ) if Path(candidate).is_file()), None)
        if chrome is None:
            raise RuntimeError("Development OIDC smoke requires local Chrome or Edge")
        browser_env = {**env, "TASK27_ADMIN_PASSWORD": password,
                       "PLAYWRIGHT_BASE_URL": f"http://localhost:{env['PROXY_BIND'].split(':')[1]}",
                       "PLAYWRIGHT_CHROME_PATH": chrome}
        command([NPM, "run", "test:browser", "--", "oidc.trial.spec.ts",
                 "--output", str(run / "oidc-browser-results")],
                env=browser_env, cwd=ROOT / "frontend", timeout=300)
        return
    context = run / "oidc-browser-context"
    context.mkdir()
    source = ROOT / "frontend"
    locked = json.loads((source / "package-lock.json").read_text(encoding="utf-8"))
    packages = locked["packages"]
    browser_packages = (
        "node_modules/@playwright/test", "node_modules/playwright",
        "node_modules/playwright-core",
    )
    version = packages[browser_packages[0]]["version"]
    if version != "1.63.0":
        raise RuntimeError(
            f"Update the pinned Playwright browser image with package version {version}"
        )
    manifest = {
        "name": "diploma-oidc-browser-smoke", "version": "1.0.0",
        "private": True, "type": "module",
        "devDependencies": {"@playwright/test": version},
    }
    browser_lock = {
        "name": manifest["name"], "version": manifest["version"],
        "lockfileVersion": 3, "requires": True,
        "packages": {"": manifest, **{name: packages[name] for name in browser_packages}},
    }
    (context / "package.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    (context / "package-lock.json").write_text(
        json.dumps(browser_lock, indent=2) + "\n", encoding="utf-8"
    )
    (context / "playwright.config.ts").write_bytes((source / "playwright.config.ts").read_bytes())
    browser_dir = context / "browser"
    browser_dir.mkdir()
    (browser_dir / "oidc.trial.spec.ts").write_bytes(
        (source / "browser" / "oidc.trial.spec.ts").read_bytes()
    )
    project = env["COMPOSE_PROJECT_NAME"]
    image = "mcr.microsoft.com/playwright:v1.63.0-noble"
    proxy = command([*compose, "ps", "-q", "proxy"], env=env, capture=True).strip()
    if not proxy:
        raise RuntimeError("OIDC browser smoke proxy is unavailable")
    results = run / "oidc-browser-results"
    results.mkdir()
    script = [
        "set -e",
        "apt-get update >/dev/null",
        "apt-get install -y --no-install-recommends libnss3-tools socat >/dev/null",
        "npm ci --ignore-scripts --no-audit --no-fund",
    ]
    mounts = []
    if production:
        mounts += ["-v", f"{Path(env['OIDC_STUB_CA_FILE']).resolve()}:/tmp/oidc-ca.pem:ro",
                   "-v", f"{Path(env['KAFKA_CA_FILE']).resolve()}:/tmp/proxy-ca.pem:ro"]
        script += [
            "mkdir -p /usr/local/share/ca-certificates /root/.pki/nssdb",
            "cp /tmp/oidc-ca.pem /usr/local/share/ca-certificates/oidc-smoke.crt",
            "cp /tmp/proxy-ca.pem /usr/local/share/ca-certificates/proxy-smoke.crt",
            "update-ca-certificates >/dev/null",
            "certutil -d sql:/root/.pki/nssdb -N --empty-password",
            "certutil -d sql:/root/.pki/nssdb -A -t 'C,,' -n oidc-smoke -i /tmp/oidc-ca.pem",
            "certutil -d sql:/root/.pki/nssdb -A -t 'C,,' -n proxy-smoke -i /tmp/proxy-ca.pem",
        ]
    public_port = (env["HTTPS_BIND"] if production else env["PROXY_BIND"]).split(":")[1]
    proxy_port = "443" if production else "8080"
    script.append(
        f"socat TCP-LISTEN:{public_port},bind=127.0.0.1,reuseaddr,fork "
        f"TCP:127.0.0.1:{proxy_port} & npx playwright test browser/oidc.trial.spec.ts --output /results"
    )
    command(["docker", "run", "--rm", "--name", f"{project}-oidc-browser-smoke",
             "--user", "0:0", "--memory", "2g", "--cpus", "2", "--network", f"container:{proxy}",
             "--label", f"task27.project={project}", *mounts,
             "-w", "/test", "-v", f"{context.resolve()}:/test",
             "-v", f"{results.resolve()}:/results",
             "-e", f"TASK27_ADMIN_PASSWORD={password}",
             "-e", f"PLAYWRIGHT_BASE_URL={'https://localhost:443' if production else 'http://localhost:8080'}",
             image, "sh", "-c", "; ".join(script)], env=env, timeout=600)


def systemd_filter_smoke(env: dict[str, str], run: Path) -> None:
    """Run the exact inline Lua callback from the generated template on a synthetic journal record."""
    source = (ROOT / "frontend/src/features/agents/fluentBitConfig.ts").read_text(encoding="utf-8")
    code_line = next(
        (line.strip().rstrip(",") for line in source.splitlines()
         if 'Code function diploma_systemd_envelope(' in line),
        None,
    )
    if code_line is None:
        raise RuntimeError("Generated systemd inline Code callback was not found")
    code = ast.literal_eval(code_line)[len("    Code "):]
    config = "\n".join([
        "[SERVICE]", "    Flush 1", "    Log_Level info", "",
        "[INPUT]", "    Name dummy", "    Tag diploma.agent.systemd-smoke",
        '    Dummy {"MESSAGE":"synthetic journal message","_SYSTEMD_UNIT":"sample.service","PRIORITY":"6","_PID":"42","SYSLOG_IDENTIFIER":"sample"}',
        "    Start_time_sec 946684800",  # 2000-01-01: deliberately older than processing time
        "    Samples 1", "",
        "[FILTER]", "    Name lua", "    Match diploma.agent.systemd-smoke",
        "    Call diploma_systemd_envelope", f"    Code {code}", "",
        "[OUTPUT]", "    Name stdout", "    Match diploma.agent.systemd-smoke", "    Format json_lines", "",
        "    Json_Date_Key timestamp", "    Json_Date_Format iso8601", "",
    ])
    config_path = run / "systemd-filter-smoke.conf"
    config_path.write_text(config, encoding="utf-8")
    container = env["COMPOSE_PROJECT_NAME"] + "_systemd_smoke"
    command([
        "docker", "run", "-d", "--name", container, "--label",
        f"task21.project={env['COMPOSE_PROJECT_NAME']}", "--memory", "128m", "--cpus", "1",
        "-v", f"{config_path.resolve()}:/test/fluent-bit.conf:ro",
        "fluent/fluent-bit:4.2.3", "-c", "/test/fluent-bit.conf",
    ], env=env)
    result = ""
    try:
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            result = command(["docker", "logs", container], env=env, capture=True)
            if '"log"' in result:
                break
            time.sleep(0.5)
    finally:
        command(["docker", "rm", "-f", container], env=env)
    records = []
    for line in result.splitlines():
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(record, dict) and "log" in record:
            records.append(record)
    if len(records) != 1 or not isinstance(records[0].get("log"), str):
        raise RuntimeError("Fluent Bit systemd callback did not emit one string log record")
    if set(records[0]) != {"timestamp", "log"} or not isinstance(records[0]["timestamp"], str):
        raise RuntimeError("Fluent Bit systemd callback did not emit the {timestamp, log} envelope")
    envelope_time = datetime.fromisoformat(records[0]["timestamp"].replace("Z", "+00:00"))
    now = datetime.now(UTC)
    if not now - timedelta(seconds=30) <= envelope_time <= now + timedelta(seconds=5):
        raise RuntimeError("Fluent Bit systemd envelope timestamp is not processing time")
    log = records[0]["log"]
    for value in ("synthetic journal message", "sample.service", "priority=6", "pid=42", "identifier=sample", "journal_time=2000-01-01T00:00:00Z"):
        if value not in log:
            raise RuntimeError(f"Fluent Bit systemd callback omitted expected field: {value}")
    print("Fluent Bit 4.2.3 systemd inline Lua smoke passed on synthetic journald input", flush=True)


def end_to_end(compose: list[str], project: str, env: dict[str, str], run: Path,
               archive_only: bool = False, services: list[str] | None = None) -> None:
    """Use current UI, the legacy Kafka API, Fluent Bit and PostgreSQL in isolated Compose."""
    password = secrets.token_urlsafe(24)
    topic = "task21-" + uuid4().hex[:12]
    profile_env = {**env, "TASK21_ADMIN_PASSWORD": password, "TASK21_TOPIC": topic,
                   "TASK21_RUN_DIR": str(run), "TASK21_PHASE": "setup",
                   "PLAYWRIGHT_BASE_URL": f"http://127.0.0.1:{env['PROXY_BIND'].split(':')[1]}",
                   "DATABASE_URL": env["TEST_DATABASE_URL"], "ENVIRONMENT": "development"}
    if not profile_env.get("PLAYWRIGHT_CHROME_PATH"):
        for candidate in (r"C:\Program Files\Google\Chrome\Application\chrome.exe",
                          r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"):
            if Path(candidate).is_file():
                profile_env["PLAYWRIGHT_CHROME_PATH"] = candidate
                break
    create = (
        "import os,app.cli as cli; "
        "cli.getpass.getpass=lambda prompt: os.environ['TASK21_ADMIN_PASSWORD']; "
        "raise SystemExit(cli.create_admin('task21admin','Task 21 admin'))"
    )
    command([sys.executable, "-c", create], env=profile_env, cwd=ROOT / "backend")
    systemd_filter_smoke(env, run)

    from sqlalchemy import create_engine
    from sqlalchemy import text as sql_text

    home_engine = create_engine(env["TEST_DATABASE_URL"])
    try:
        with home_engine.connect() as connection:
            guest_permissions = connection.execute(sql_text(
                "SELECT permissions FROM app.roles "
                "WHERE id = '00000000-0000-4000-8000-000000000002'"
            )).scalar_one()
            if "users.read" in guest_permissions or not ("events.read" in guest_permissions or "settings.read" in guest_permissions):
                raise RuntimeError("The migrated Guest role does not preserve read-only permissions without users.read")
    finally:
        home_engine.dispose()
    command([NPM, "run", "test:browser", "--", "administration.live.spec.ts", "--output", str(run / "administration-playwright")],
            env=profile_env, cwd=ROOT / "frontend")
    command([NPM, "run", "test:browser", "--", "agents.live.spec.ts", "--output", str(run / "playwright")],
            env=profile_env, cwd=ROOT / "frontend")
    home_engine = create_engine(env["TEST_DATABASE_URL"])
    try:
        with home_engine.begin() as connection:
            guest_permissions = connection.execute(sql_text(
                "UPDATE app.roles SET permissions = '[]'::jsonb WHERE id = "
                "'00000000-0000-4000-8000-000000000002'"
            ))
            if guest_permissions.rowcount != 1:
                raise RuntimeError("The isolated Guest role was not prepared for the home smoke")
            external_id = connection.execute(sql_text(
                "INSERT INTO app.external_connections "
                "(name, base_url, username, encrypted_password) "
                "VALUES (:name, 'https://indexer.example.test:9200', 'reader', 'synthetic-unreadable') "
                "RETURNING id"
            ), {"name": f"Home synthetic indexer {project}"}).scalar_one()
            connection.execute(sql_text(
                "INSERT INTO app.sources (name, source_type, external_connection_id, "
                "target_type, index_name, is_enabled) "
                "VALUES (:name, 'external', :external_id, 'index', 'home-events', false)"
            ), {"name": f"Home synthetic ECS {project}", "external_id": external_id})
    finally:
        home_engine.dispose()
    command([NPM, "run", "test:browser", "--", "home.live.spec.ts", "--output", str(run / "home-playwright")],
            env=profile_env, cwd=ROOT / "frontend")
    agent = json.loads((run / "agent.json").read_text(encoding="utf-8"))
    if agent["topic"] != topic:
        raise RuntimeError("Agent topic differs from the isolated test topic")
    rendered = (run / "fluent-bit.conf").read_text(encoding="utf-8")
    expected = f"Brokers {env['KAFKA_PUBLIC_HOST']}:{env['KAFKA_HOST_PORT']}"
    if expected not in rendered:
        raise RuntimeError("Agent configuration does not use the advertised external listener")
    (run / "input.log").write_text("task21 smoke event\n", encoding="utf-8")
    (run / "input-2.log").write_text("", encoding="utf-8")
    state_dir = run / "fluent-bit-state"
    state_dir.mkdir()
    kafka_container = command([*compose, "ps", "-q", "kafka"], env=env, capture=True).strip()
    if not kafka_container:
        raise RuntimeError("Kafka container is unavailable for the external-listener agent check")
    image = "fluent/fluent-bit:4.2.3"
    common = ["docker", "run", "--rm", "--memory", "256m", "--cpus", "1",
              "--network", f"container:{kafka_container}",
              "-v", f"{(run / 'fluent-bit.conf').resolve()}:/test/fluent-bit.conf:ro",
              "-v", f"{(run / 'input.log').resolve()}:/REPLACE/WITH/SERVICE_1.log:ro",
              "-v", f"{(run / 'input-2.log').resolve()}:/REPLACE/WITH/SERVICE_2.log:ro",
              "-v", f"{state_dir.resolve()}:/var/lib/fluent-bit",
              image, "-c", "/test/fluent-bit.conf"]
    command([*common, "-D"], env=env)
    container = project + "_fluentbit"
    try:
        command(["docker", "run", "-d", "--name", container, "--label", f"task21.project={project}",
                 "--memory", "256m", "--cpus", "1", "--network", f"container:{kafka_container}",
                 "-v", f"{(run / 'fluent-bit.conf').resolve()}:/test/fluent-bit.conf:ro",
                 "-v", f"{(run / 'input.log').resolve()}:/REPLACE/WITH/SERVICE_1.log:ro",
                 "-v", f"{(run / 'input-2.log').resolve()}:/REPLACE/WITH/SERVICE_2.log:ro",
                 "-v", f"{state_dir.resolve()}:/var/lib/fluent-bit",
                 image, "-c", "/test/fluent-bit.conf"], env=env)
        options = {
            "bootstrap.servers": env["KAFKA_TEST_BOOTSTRAP_SERVERS"],
            "security.protocol": "SASL_PLAINTEXT",
            "sasl.mechanisms": "SCRAM-SHA-512",
            "sasl.username": "diploma-reader",
            "sasl.password": Path(env["KAFKA_TEST_READER_PASSWORD_FILE"]).read_text(encoding="utf-8").strip(),
            "group.id": "diploma-source-" + project + "-smoke", "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
        consumer = Consumer(options)
        try:
            consumer.subscribe([topic])
            deadline = time.monotonic() + 40
            while time.monotonic() < deadline:
                message = consumer.poll(2)
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(f"Kafka consumer failed: {message.error().code()}")
                payload = json.loads(message.value())
                if payload.get("log", "").strip() == "task21 smoke event" and payload.get("timestamp"):
                    break
            else:
                diagnostic = subprocess.run(
                    ["docker", "logs", container], cwd=ROOT, env=env,
                    check=False, text=True, capture_output=True,
                )
                agent_password = next(
                    (line.strip().partition(" ")[2] for line in rendered.splitlines()
                     if line.strip().startswith("rdkafka.sasl.password ")),
                    "",
                )
                agent_logs = (diagnostic.stdout + diagnostic.stderr).replace(
                    agent_password, "[REDACTED]",
                ) if agent_password else diagnostic.stdout + diagnostic.stderr
                print("Fluent Bit container log (secrets redacted):\n" + agent_logs[-12000:], file=sys.stderr)
                raise RuntimeError("Fluent Bit record did not reach the assigned Kafka topic")
        finally:
            consumer.close()
    finally:
        subprocess.run(["docker", "rm", "-f", container], cwd=ROOT, env=env,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
    print("Fluent Bit produced {timestamp, log} to the assigned topic", flush=True)
    fields = {}
    for line in rendered.splitlines():
        if line.strip().startswith("rdkafka.sasl."):
            key, _, value = line.strip().partition(" ")
            fields[key] = value.strip()
    agent_options = {
        "bootstrap.servers": env["KAFKA_TEST_BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanisms": "SCRAM-SHA-512",
        "sasl.username": fields["rdkafka.sasl.username"],
        "sasl.password": fields["rdkafka.sasl.password"],
    }
    foreign = "task21-foreign-" + uuid4().hex[:12]
    admin = AdminClient({**agent_options, "sasl.username": "diploma-kafka-admin",
                         "sasl.password": Path(env["KAFKA_TEST_ADMIN_PASSWORD_FILE"]).read_text(encoding="utf-8").strip()})
    admin.create_topics([NewTopic(foreign, num_partitions=1, replication_factor=1)])[foreign].result(15)
    delivery = []
    producer = Producer({**agent_options, "message.timeout.ms": 7000})
    producer.produce(foreign, b"must-be-denied", callback=lambda error, _: delivery.append(error))
    producer.flush(10)
    if len(delivery) != 1 or delivery[0] is None or delivery[0].code() != KafkaError.TOPIC_AUTHORIZATION_FAILED:
        raise RuntimeError("Agent was not denied write to an unassigned topic")
    unknown = AdminClient({**agent_options, "sasl.username": "task21-unknown",
                           "sasl.password": "not-a-real-password"})
    try:
        unknown.list_topics(timeout=7)
    except KafkaException:
        pass
    else:
        raise RuntimeError("Unknown agent authenticated to Kafka")
    del unknown, producer, admin
    print("Kafka denied an unknown agent and cross-topic write", flush=True)

    profile_env["TASK21_PHASE"] = "configure"
    command([NPM, "run", "test:browser", "--", "agents.live.spec.ts", "--output", str(run / "configure-playwright")],
            env=profile_env, cwd=ROOT / "frontend")
    agent_artifact = json.loads((run / "agent.json").read_text(encoding="utf-8"))
    source = agent["sourceId"]
    normalizer_id = agent_artifact["normalizerId"]
    from sqlalchemy import create_engine
    from sqlalchemy import text as sql_text
    engine = create_engine(env["TEST_DATABASE_URL"])
    try:
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            with engine.connect() as connection:
                record = connection.execute(sql_text(
                    "SELECT id, raw, ecs_data->>'message' AS message, kafka_topic, "
                    "kafka_partition, kafka_offset, source_id, connection_id, "
                    "normalizer_id, processed_record_id FROM logs.parsed_logs "
                    "WHERE source_id=:id ORDER BY backend_processed_at DESC LIMIT 1"
                ), {"id": source}).mappings().one_or_none()
            if record and record["message"] == "task21 smoke event":
                break
            time.sleep(1)
        else:
            raise RuntimeError("The source did not persist the normalized event in PostgreSQL")
        if (record["raw"] != "task21 smoke event" or record["kafka_topic"] != topic
                or record["kafka_partition"] < 0 or record["kafka_offset"] < 0
                or str(record["source_id"]) != source or not record["connection_id"]
                or str(record["normalizer_id"]) != normalizer_id
                or not record["processed_record_id"]):
            raise RuntimeError("The stored ECS event lost its raw log or Kafka provenance")
        with engine.connect() as connection:
            saved_count = connection.execute(sql_text(
                "SELECT count(*) FROM logs.parsed_logs WHERE source_id=:id AND raw=:raw"
            ), {"id": source, "raw": "task21 smoke event"}).scalar_one()
        if saved_count != 1:
            raise RuntimeError("The synthetic Kafka record was duplicated before restart")
        if archive_only:
            from archive_test_scenarios import verify_archive_lifecycle
            verify_archive_lifecycle(compose, project, env, run, source, record["id"], command,
                                     password=password, raw="task21 smoke event",
                                     production=False, services=services,
                                     record_volumes=record_compose_volumes)
            return
        diagnostic_delivery = []
        diagnostic_producer = Producer({**agent_options, "message.timeout.ms": 10000})
        diagnostic_producer.produce(topic, b"task23-invalid-envelope", callback=lambda error, _: diagnostic_delivery.append(error))
        diagnostic_producer.flush(15)
        if diagnostic_delivery != [None]:
            raise RuntimeError("The synthetic malformed Kafka record was not delivered")
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            with engine.connect() as connection:
                error_count = connection.execute(sql_text(
                    "SELECT count(*) FROM logs.processing_errors WHERE source_identity=:id AND stage='decode'"
                ), {"id": source}).scalar_one()
            if error_count:
                break
            time.sleep(1)
        else:
            raise RuntimeError("The malformed Kafka record did not produce a saved decode error")
        with engine.begin() as connection:
            inserted = connection.execute(sql_text(
                "INSERT INTO logs.kafka_operational_events "
                "(kind, reason_code, source_id, source_identity, source_name, connection_id, "
                "connection_identity, connection_name, cluster_identity, topic_name, "
                "old_topic_identity, kafka_partition, offset_start, offset_end) "
                "SELECT 'retention_gap', 'retention_gap_detected', s.id, s.id, s.name, "
                "s.connection_id, s.connection_id, c.name, a.cluster_identity, s.topic_name, "
                "s.kafka_topic_identity, 0, 1000000, 1000002 "
                "FROM app.sources s JOIN app.kafka_connections c ON c.id=s.connection_id "
                "JOIN app.fluentbit_agents a ON a.id=:agent_id WHERE s.id=:source_id"
            ), {"agent_id": agent["agentId"], "source_id": source})
            if inserted.rowcount != 1:
                raise RuntimeError("The synthetic Kafka history event was not saved")
    finally:
        engine.dispose()
    command([*compose, "restart", "api"], env=env)
    command([*compose, "up", "-d", "--wait", "api"], env=env)
    time.sleep(3)
    engine = create_engine(env["TEST_DATABASE_URL"])
    try:
        with engine.connect() as connection:
            after_restart = connection.execute(sql_text(
                "SELECT count(*) FROM logs.parsed_logs WHERE source_id=:id AND raw=:raw"
            ), {"id": source, "raw": "task21 smoke event"}).scalar_one()
        if after_restart != saved_count:
            raise RuntimeError("Backend restart duplicated the saved Kafka record")
    finally:
        engine.dispose()
    print("Backend restart recovered the source without duplicating the stored event", flush=True)
    profile_env["TASK21_PHASE"] = "verify"
    profile_env["TASK23_DIAGNOSTIC_FIXTURES"] = "1"
    command([NPM, "run", "test:browser", "--", "agents.live.spec.ts", "--output", str(run / "playwright")],
            env=profile_env, cwd=ROOT / "frontend")
    print("UI Events page shows the normalized PostgreSQL record", flush=True)


def tls_agent_smoke(compose: list[str], project: str, env: dict[str, str], run: Path,
                    *, archive_only: bool = False,
                    session_only: bool = False) -> tuple[str, str]:
    """Check the HTTPS browser session, optionally followed by legacy Kafka TLS delivery."""
    password = secrets.token_urlsafe(24)
    topic = "task21-tls-" + uuid4().hex[:12]
    profile_env = {**env, "TASK21_ADMIN_PASSWORD": password, "TASK21_TOPIC": topic,
                   "TASK21_RUN_DIR": str(run),
                   "PLAYWRIGHT_BASE_URL": f"https://localhost:{env['HTTPS_BIND'].split(':')[1]}",
                   "TASK21_SECURE_COOKIE": "true",
                   "DATABASE_URL": env["TEST_DATABASE_URL"], "ENVIRONMENT": "test"}
    if not profile_env.get("PLAYWRIGHT_CHROME_PATH"):
        for candidate in (r"C:\Program Files\Google\Chrome\Application\chrome.exe",
                          r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"):
            if Path(candidate).is_file():
                profile_env["PLAYWRIGHT_CHROME_PATH"] = candidate
                break
    profile_env.pop("DATABASE_URL_FILE", None)
    create = (
        "import os,app.cli as cli; "
        "cli.getpass.getpass=lambda prompt: os.environ['TASK21_ADMIN_PASSWORD']; "
        "raise SystemExit(cli.create_admin('task21admin','Task 21 admin'))"
    )
    command([*compose, "exec", "-T", "-e", f"TASK21_ADMIN_PASSWORD={password}",
             "api", "python", "-c", create], env=profile_env)
    proxy_container = command([*compose, "ps", "-q", "proxy"], env=profile_env, capture=True).strip()
    if not proxy_container:
        raise RuntimeError("Production proxy is unavailable for the browser smoke")
    browser_result = run / "production-session-playwright"
    browser_result.mkdir()
    source = ROOT / "frontend"
    browser_context = run / "browser-context"
    browser_context.mkdir()
    for name in ("package.json", "package-lock.json", "playwright.config.ts"):
        (browser_context / name).write_bytes((source / name).read_bytes())
    browser_dir = browser_context / "browser"
    browser_dir.mkdir()
    (browser_dir / "proxy.session.spec.ts").write_bytes(
        (source / "browser" / "proxy.session.spec.ts").read_bytes()
    )
    browser_image = "mcr.microsoft.com/playwright:v1.63.0-noble"
    browser_container = f"{project}-browser-smoke"
    browser_command = [
        "docker", "run", "--rm", "--name", browser_container,
        "--user", "0:0", "--memory", "2g", "--cpus", "2",
        "--network", f"container:{proxy_container}", "--label", f"task26.project={project}",
        "-v", f"{Path(env['KAFKA_CA_FILE']).resolve()}:/tmp/test-ca.pem:ro",
        "-v", f"{browser_result.resolve()}:/results",
        "-v", f"{browser_context.resolve()}:/test",
        "-w", "/test",
        "-e", f"TASK21_ADMIN_PASSWORD={password}", "-e", "TASK21_SECURE_COOKIE=true",
        "-e", "PLAYWRIGHT_BASE_URL=https://localhost",
        browser_image, "sh", "-c",
        (
            "set -e; apt-get update >/dev/null; "
            "apt-get install -y --no-install-recommends libnss3-tools >/dev/null; "
            "npm ci --ignore-scripts --no-audit --no-fund; "
            "mkdir -p /usr/local/share/ca-certificates /root/.pki/nssdb; "
            "cp /tmp/test-ca.pem /usr/local/share/ca-certificates/task26-smoke.crt; "
            "update-ca-certificates >/dev/null; "
            "certutil -d sql:/root/.pki/nssdb -N --empty-password; "
            "certutil -d sql:/root/.pki/nssdb -A -t 'C,,' -n task26-smoke -i /tmp/test-ca.pem; "
            "npx playwright test browser/proxy.session.spec.ts --output /results"
        ),
    ]
    if not archive_only:
        try:
            command(browser_command, env=profile_env, timeout=600)
        finally:
            subprocess.run(["docker", "rm", "-f", browser_container], env=profile_env,
                           cwd=ROOT, check=False, capture_output=True, timeout=30)
    if session_only:
        print("Production HTTPS browser session passed", flush=True)
        return password, topic
    command([NPM, "run", "test:browser", "--", "agents.tls.spec.ts", "--output", str(run / "playwright")],
            env=profile_env, cwd=ROOT / "frontend")
    if archive_only:
        from archive_test_scenarios import configure_production_source

        configure_production_source(env, password, topic)
    rendered = (run / "fluent-bit.conf").read_text(encoding="utf-8")
    expected = f"Brokers {env['KAFKA_PUBLIC_HOST']}:{env['KAFKA_HOST_PORT']}"
    if expected not in rendered or "rdkafka.security.protocol SASL_SSL" not in rendered:
        raise RuntimeError("Rendered TLS config does not use the external TLS listener")
    (run / "input.log").write_text("task21 TLS smoke event\n", encoding="utf-8")
    state_dir = run / "fluent-bit-state"
    state_dir.mkdir()
    kafka_container = command([*compose, "ps", "-q", "kafka"], env=env, capture=True).strip()
    if not kafka_container:
        raise RuntimeError("Kafka container is unavailable for the TLS agent check")
    image = "fluent/fluent-bit:4.2.3"
    volumes = ["-v", f"{(run / 'fluent-bit.conf').resolve()}:/test/fluent-bit.conf:ro",
               "-v", f"{(run / 'input.log').resolve()}:/REPLACE/WITH/SERVICE_1.log:ro",
               "-v", f"{state_dir.resolve()}:/var/lib/fluent-bit",
               "-v", f"{(run / 'diploma-kafka-ca.pem').resolve()}:/etc/fluent-bit/diploma-kafka-ca.pem:ro"]
    base = ["docker", "run", "--rm", "--memory", "256m", "--cpus", "1",
            "--network", f"container:{kafka_container}", *volumes,
            image, "-c", "/test/fluent-bit.conf"]
    command([*base, "-D"], env=env)
    container = project + "_tls_fluentbit"
    try:
        command(["docker", "run", "-d", "--name", container, "--label", f"task21.project={project}",
                 "--memory", "256m", "--cpus", "1", "--network", f"container:{kafka_container}",
                 *volumes, image, "-c", "/test/fluent-bit.conf"], env=env)
        options = {
            "bootstrap.servers": env["KAFKA_TEST_BOOTSTRAP_SERVERS"],
            "security.protocol": "SASL_SSL", "ssl.ca.location": env["KAFKA_TEST_CA_FILE"],
            "sasl.mechanisms": "SCRAM-SHA-512", "sasl.username": "diploma-reader",
            "sasl.password": Path(env["KAFKA_TEST_READER_PASSWORD_FILE"]).read_text(encoding="utf-8").strip(),
            "group.id": "diploma-source-" + project + "-tls", "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
        consumer = Consumer(options)
        try:
            consumer.subscribe([topic])
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                message = consumer.poll(2)
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(f"TLS Kafka consumer failed: {message.error().code()}")
                if json.loads(message.value()).get("log") == "task21 TLS smoke event":
                    print("Fluent Bit TLS config, CA and hostname produced to external Kafka listener", flush=True)
                    break
            else:
                raise RuntimeError("Fluent Bit did not deliver the TLS test event")
        finally:
            consumer.close()
    finally:
        command(["docker", "rm", "-f", container], env=env)
    return password, topic


def production_archive_smoke(compose: list[str], project: str, env: dict[str, str],
                             run: Path, services: list[str]) -> None:
    """Pass the real TLS Fluent Bit event to the shared archive lifecycle."""
    from archive_test_scenarios import verify_archive_lifecycle

    password, topic = tls_agent_smoke(compose, project, env, run, archive_only=True)
    query = (
        "import os; from sqlalchemy import create_engine,text; "
        "from app.adapters.wal_bootstrap import read_setting; "
        "engine=create_engine(read_setting('DATABASE_URL')); "
        "row=engine.connect().execute(text("
        "\"SELECT s.id, l.id FROM app.sources s JOIN logs.parsed_logs l ON l.source_id=s.id "
        "WHERE s.topic_name=:topic AND l.raw=:raw ORDER BY l.backend_processed_at DESC LIMIT 1\""
        "), {'topic':os.environ['TASK48_TOPIC'], 'raw':'task21 TLS smoke event'}).one_or_none(); "
        "print(str(row[0])+' '+str(row[1]) if row else '')"
    )
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        result = command([*compose, "exec", "-T", "-e", f"TASK48_TOPIC={topic}",
                          "api", "python", "-c", query], env=env, capture=True).strip()
        if result:
            source_id, event_id = result.split()
            break
        time.sleep(1)
    else:
        raise RuntimeError("TLS Fluent Bit event did not reach PostgreSQL")
    verify_archive_lifecycle(compose, project, env, run, source_id, event_id, command,
                             password=password, raw="task21 TLS smoke event",
                             production=True, services=services,
                             record_volumes=record_compose_volumes)


def external_end_to_end(compose: list[str], project: str, env: dict[str, str], run: Path) -> None:
    """Check Wazuh-shaped ECS data through the real HTTPS API and indexer."""
    scripts = ROOT / "backend" / "tests" / "opensearch-wazuh5"
    for name in ("bootstrap_readonly.py", "seed_synthetic.py", "smoke_indexer.py"):
        command([sys.executable, str(scripts / name)], env=env, timeout=240)
    reader_password = (Path(env["WAZUH_TEST_RUNTIME"]) / "reader-password.txt").read_text(encoding="utf-8").strip()
    test_env = {**env, "WAZUH_SMOKE_USERNAME": "diploma_task12_reader",
                "WAZUH_SMOKE_PASSWORD": reader_password}
    for name in ("DATABASE_URL_FILE", "OIDC_STATE_SECRET_FILE", "OIDC_CLIENT_SECRET_FILE",
                 "EXTERNAL_SECRET_KEY_FILE"):
        test_env.pop(name, None)
    test_env["ENVIRONMENT"] = "test"
    command([sys.executable, "scripts/run_tests.py", "--temporary", "--pytest",
             "tests/test_auth_foundation.py::test_external_live_wazuh_smoke"],
            env=test_env, cwd=ROOT / "backend", timeout=600)

    topics_before = private_kafka_topics(compose, env)

    password = secrets.token_urlsafe(24)
    create = (
        "import os,app.cli as cli; "
        "cli.getpass.getpass=lambda prompt: os.environ['TASK29_ADMIN_PASSWORD']; "
        "raise SystemExit(cli.create_admin('task29admin','Task 29 admin'))"
    )
    command([*compose, "exec", "-T", "-e", f"TASK29_ADMIN_PASSWORD={password}",
             "api", "python", "-c", create], env=env)
    base = f"https://localhost:{env['HTTPS_BIND'].split(':')[1]}/api/v1"
    context = ssl.create_default_context(cafile=env["KAFKA_CA_FILE"])
    opener = urllib.request.build_opener(
        urllib.request.HTTPSHandler(context=context),
        urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()),
    )

    def request(path: str, method: str = "GET", body: dict | bytes | None = None,
                csrf: str | None = None, content_type: str = "application/json"):
        payload = json.dumps(body).encode() if isinstance(body, dict) else body
        headers = {"Content-Type": content_type}
        if csrf:
            headers["X-CSRF-Token"] = csrf
        with opener.open(urllib.request.Request(base + path, data=payload,
                                                headers=headers, method=method),
                         timeout=30) as response:
            content = response.read(5_242_881)
            if len(content) > 5_242_880:
                raise RuntimeError("External acceptance response exceeded the size limit")
            return json.loads(content) if content else None

    login = request("/auth/local/login", "POST", {"username": "task29admin", "password": password})
    csrf = login["csrf_token"]
    from sqlalchemy import create_engine
    from sqlalchemy import text as sql_text
    engine = create_engine(env["TEST_DATABASE_URL"])
    try:
        with engine.connect() as connection:
            before = connection.execute(sql_text("SELECT count(*) FROM logs.parsed_logs")).scalar_one()
        created = request("/external-connections", "POST", {
            "name": "Task 29 Wazuh indexer", "base_url": "https://indexer:9200",
            "username": "diploma_task12_reader", "password": reader_password,
        }, csrf)
        connection_id = created["id"]
        request(f"/external-connections/{connection_id}/ca", "PUT",
                Path(env["WAZUH_SMOKE_CA"]).read_bytes(), csrf,
                "application/x-pem-file")
        checked = request(f"/external-connections/{connection_id}/test", "POST", csrf=csrf)
        if checked["status"] != "ok":
            raise RuntimeError("API did not confirm the external indexer")
        streams = request(f"/external-connections/{connection_id}/data-streams?limit=100")
        if "wazuh-findings-v5-security" not in streams["items"]:
            raise RuntimeError("API did not discover the Wazuh-shaped data stream")
        source = request("/external-sources", "POST", {
            "name": "Task 29 Wazuh findings", "external_connection_id": connection_id,
            "target_type": "data_stream", "data_stream_name": "wazuh-findings-v5-security",
        }, csrf)
        enabled = request(f"/external-sources/{source['id']}/enable", "POST", csrf=csrf)
        if not enabled["is_enabled"]:
            raise RuntimeError("External source was not enabled")
        search = request(f"/events/sources/{source['id']}/search", "POST", {
            "timestamp_from": "2026-06-15T12:00:00Z",
            "timestamp_to": "2026-06-15T12:04:00Z", "sort": "asc", "limit": 10,
            "filters": [{"field": "wazuh.agent.name", "operator": "eq", "value": "agent-0"}],
        }, csrf)
        if not search["items"]:
            raise RuntimeError("Production API did not return filtered Wazuh-shaped documents")
        with engine.connect() as connection:
            after = connection.execute(sql_text("SELECT count(*) FROM logs.parsed_logs")).scalar_one()
        if after != before:
            raise RuntimeError("External documents were copied into parsed_logs")
    finally:
        engine.dispose()
    # A small local fixture in the same production UI verifies source switching.
    # The full Fluent Bit -> Kafka -> PostgreSQL route is exercised by end-to-end.
    engine = create_engine(env["TEST_DATABASE_URL"])
    try:
        with engine.begin() as connection:
            local_connection = connection.execute(sql_text(
                "INSERT INTO app.kafka_connections (name, bootstrap_servers) "
                "VALUES ('Task 29 local fixture', ARRAY['kafka:9092']) RETURNING id"
            )).scalar_one()
            local_normalizer = connection.execute(sql_text(
                "INSERT INTO app.normalizers (name, rule) "
                "VALUES ('Task 29 fixture normalizer', '{}'::jsonb) RETURNING id"
            )).scalar_one()
            local_source = connection.execute(sql_text(
                "INSERT INTO app.sources (name, connection_id, normalizer_id, topic_name) "
                "VALUES ('Task 29 local event', :connection_id, :normalizer_id, 'task29-local-fixture') "
                "RETURNING id"
            ), {"connection_id": local_connection, "normalizer_id": local_normalizer}).scalar_one()
            timestamp = datetime(2026, 6, 15, 12, 0, tzinfo=UTC)
            local_event = connection.execute(sql_text(
                "INSERT INTO logs.parsed_logs "
                "(source_id, connection_id, normalizer_id, normalizer_version, normalizer_name, "
                "source_name, connection_name, kafka_topic, kafka_partition, kafka_offset, "
                "deduplication_key, fluent_bit_collected_at, backend_received_at, "
                "backend_processed_at, raw, ecs_data) VALUES "
                "(:source_id, :connection_id, :normalizer_id, 1, "
                "'Task 29 fixture normalizer', 'Task 29 local event', 'Task 29 local fixture', "
                "'task29-local-fixture', 0, 0, :dedup, :timestamp, :timestamp, :timestamp, "
                "'task29 local smoke event', CAST(:ecs AS jsonb)) RETURNING id"
            ), {"source_id": local_source, "connection_id": local_connection,
                "normalizer_id": local_normalizer, "dedup": str(uuid4()),
                "timestamp": timestamp,
                "ecs": json.dumps({"@timestamp": timestamp.isoformat(),
                                   "message": "task29 local smoke event",
                                   "event": {"kind": "event"}})}).scalar_one()
            connection.execute(sql_text(
                "INSERT INTO logs.availability_markers (source_identity, kind, event_id) "
                "VALUES (:source_id, 'event', :event_id)"
            ), {"source_id": local_source, "event_id": local_event})
    finally:
        engine.dispose()
    local_search = request(f"/events/sources/{local_source}/search", "POST", {
        "timestamp_from": "2026-06-15T11:59:00Z",
        "timestamp_to": "2026-06-15T12:05:00Z",
        "sort": "desc", "limit": 10,
        "filters": [{"field": "message", "operator": "contains", "value": "local smoke"}],
    }, csrf)
    if not local_search["items"]:
        raise RuntimeError("Local fixture was not searchable through production API")
    proxy_container = command([*compose, "ps", "-q", "proxy"], env=env, capture=True).strip()
    if not proxy_container:
        raise RuntimeError("Production proxy is unavailable for the external UI smoke")
    browser_context = run / "external-browser"
    browser_context.mkdir()
    for name in ("package.json", "package-lock.json", "playwright.config.ts"):
        (browser_context / name).write_bytes((ROOT / "frontend" / name).read_bytes())
    browser_dir = browser_context / "browser"
    browser_dir.mkdir()
    (browser_dir / "external.live.spec.ts").write_bytes(
        (ROOT / "frontend" / "browser" / "external.live.spec.ts").read_bytes())
    results = run / "external-browser-results"
    results.mkdir()
    browser_container = f"{project}-external-browser"
    browser_command = [
        "docker", "run", "--rm", "--name", browser_container,
        "--user", "0:0", "--memory", "2g", "--cpus", "2",
        "--network", f"container:{proxy_container}",
        "--label", f"task29.project={project}",
        "-v", f"{Path(env['KAFKA_CA_FILE']).resolve()}:/tmp/test-ca.pem:ro",
        "-v", f"{Path(env['WAZUH_SMOKE_CA']).resolve()}:/tmp/indexer-ca.pem:ro",
        "-v", f"{results.resolve()}:/results",
        "-v", f"{browser_context.resolve()}:/test",
        "-w", "/test", "-e", f"TASK29_ADMIN_PASSWORD={password}",
        "-e", f"TASK29_READER_PASSWORD={reader_password}",
        "-e", "PLAYWRIGHT_BASE_URL=https://localhost",
        "mcr.microsoft.com/playwright:v1.63.0-noble", "sh", "-c",
        (
            "set -e; apt-get update >/dev/null; "
            "apt-get install -y --no-install-recommends libnss3-tools >/dev/null; "
            "npm ci --ignore-scripts --no-audit --no-fund; "
            "mkdir -p /usr/local/share/ca-certificates /root/.pki/nssdb; "
            "cp /tmp/test-ca.pem /usr/local/share/ca-certificates/task29-smoke.crt; "
            "update-ca-certificates >/dev/null; "
            "certutil -d sql:/root/.pki/nssdb -N --empty-password; "
            "certutil -d sql:/root/.pki/nssdb -A -t 'C,,' -n task29-smoke -i /tmp/test-ca.pem; "
            "npx playwright test browser/external.live.spec.ts --output /results"
        ),
    ]
    try:
        command(browser_command, env=env, timeout=600)
    finally:
        subprocess.run(["docker", "rm", "-f", browser_container], env=env,
                       cwd=ROOT, check=False, capture_output=True, timeout=30)
    topics_after = private_kafka_topics(compose, env)
    if topics_after != topics_before:
        raise RuntimeError("External path changed Kafka topics")
    print("Production HTTPS API read filtered Wazuh-shaped documents without PostgreSQL copies", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile", choices=["frontend", "backend-db", "kafka-integration", "end-to-end", "smoke-development", "smoke-production", "external-end-to-end", "managed-development", "managed-production"])
    parser.add_argument("--pytest", nargs="*", help="Specific backend test nodes for a focused retry")
    parser.add_argument("--managed-archive-e2e", action="store_true",
                        help="One installed managed agent event through HTTPS, archive release, and API read")
    parser.add_argument("--managed-journal-probe-e2e", action="store_true",
                        help="Register installed 0.1.11 and verify file, glob and journald samples and delivery")
    parser.add_argument("--stage2-merged-path-e2e", action="store_true",
                        help="Installed Tail event through archive, aggregate, detector, and finding")
    parser.add_argument("--pipeline-performance", choices=("control", "restore-probe", "joint-probe", "live-probe",
                        "database", "analysis", "archive", "mixed", "moving", "prefix-probe",
                        "matrix", "matrix-probe", "findings", "finding-controls", "calibrate"),
                        help="Measure the managed analytical pipeline with wall-clock input")
    parser.add_argument("--pipeline-rate", type=int, help="Fixed independent input in events per second")
    parser.add_argument("--check-only", action="store_true", help="Resolve and validate Compose without starting containers")
    parser.add_argument("--aggregate-only", action="store_true", help="Run the aggregate end-to-end scenario without unrelated UI scenarios")
    parser.add_argument("--aggregate-performance", action="store_true", help="Measure controlled aggregate load using the same isolated smoke services")
    parser.add_argument("--aggregate-performance-group", choices=("baseline-through-20", "shared-30", "distributed-30"),
        help="Select one approved aggregate load group; each isolated profile retains its 1200-second budget")
    parser.add_argument("--ingest-baseline", choices=("single10", "single30", "triple10", "mixed", "restart", "all",
                                                      "single350", "triple350", "mixed350", "throughput-all",
                                                      "archive-pair", "archive-compare",
                                                      "archive-storage-pair",
                                                      "archive-diagnostic"),
        help="Measure one TASK-46 ingest case or all eight fresh-data baseline measurements")
    parser.add_argument("--ingest-detailed", action="store_true",
        help="Enable opt-in consumer phase timing for an ingest baseline case")
    parser.add_argument("--archive-only", action="store_true",
        help="Verify real Fluent Bit ingestion and archive lifecycle in end-to-end or smoke-production")
    parser.add_argument("--archive-performance", action="store_true",
        help="Measure fixed synthetic archive read and storage cohort in isolated end-to-end")
    parser.add_argument("--managed-agent-prototype", action="store_true",
        help="Probe Fluent Bit 5.2.1 Kafka delivery and bounded filesystem buffering")
    parser.add_argument("--managed-forward-prototype", action="store_true",
        help="Probe Fluent Bit 5.2.1 Forward ACK and Uuid_key delivery boundary")
    parser.add_argument("--managed-forward-remaining-gate", action="store_true",
        help="Probe preserved-state crash, two inputs, stock pause and resources")
    parser.add_argument("--managed-agent-product-probe", action="store_true",
        help="Probe the installed receiver implementation with stock Fluent Bit and Kafka")
    parser.add_argument("--managed-agent-tls-probe", action="store_true",
        help="Probe stock Fluent Bit and product receiver against isolated SASL_SSL Kafka")
    parser.add_argument("--managed-agent-package-probe", type=Path,
        help="Install the Linux bundle and exercise the agent with isolated Kafka")
    parser.add_argument("--managed-agent-package-target",
        choices=("all", "ubuntu2404", "ubuntu2604", "debian13", "rocky95", "rocky103"),
        default="all", help="Linux target for package or journal probe; all runs Ubuntu 24.04, "
                            "Ubuntu 26.04, Debian 13, Rocky 9.5 and Rocky 10.3")
    parser.add_argument("--managed-ingest-performance",
        choices=("matrix", "single", "triple", "mixed", "single-archive-control",
                 "single-archive-telemetry", "windows-baseline", "windows-final",
                 "windows-diagnose", "windows-recovery", "windows-compare",
                 "windows-feed", "windows-dense", "windows-faster", "windows-paced",
                 "windows-parallel", "windows-load", "windows-trial", "windows-tune",
                 "windows-observer"),
        help="Measure the Ubuntu agent or Windows Tail components through HTTPS and durable ECS")
    parser.add_argument("--windows-ingest-rows", type=int,
                        help="Use a longer identical BGL prefix for both Windows measurements")
    parser.add_argument("--managed-forward-remaining-case", choices=("all", "crash", "dual", "speed", "threshold", "secure", "rotation", "drain"),
        default="all", help="Select a remaining Forward gate case for a focused retry")
    parser.add_argument("--ingest-run-dir", help=argparse.SUPPRESS)
    parser.add_argument("--ingest-keep-run", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--rcf", action="store_true", help="Run the mandatory Linux/JVM RCF gate in backend-db")
    parser.add_argument("--detector-only", action="store_true", help="Exercise detector worker and Compose lifecycle in the selected smoke profile")
    parser.add_argument("--wal", action="store_true", help="Run the Linux live capture bootstrap gate in backend-db")
    parser.add_argument("--browser-only", action="store_true", help="Run the standard browser group in the selected smoke mode")
    parser.add_argument("--browser-spec", nargs="+", help="Select named specs from that smoke mode's browser group")
    args = parser.parse_args()
    if args.pipeline_performance and (args.profile != "managed-development" or any(
            value != parser.get_default(key) for key, value in vars(args).items()
            if key not in {"profile", "pipeline_performance", "pipeline_rate", "check_only"})):
        parser.error("--pipeline-performance requires managed-development alone")
    if args.pipeline_performance not in (None, "findings", "finding-controls", "prefix-probe", "analysis"):
        if args.pipeline_rate is None or args.pipeline_rate <= 0:
            parser.error("Live input requires an explicit positive --pipeline-rate")
    elif args.pipeline_rate is not None:
        parser.error("--pipeline-rate requires a pipeline with live input")
    from aggregate_performance import validate_performance_arguments
    from browser_test_scenarios import validate_browser_arguments
    from event_time_test_scenarios import validate_runtime_arguments
    try:
        selected_browsers = validate_browser_arguments(args)
        validate_runtime_arguments(args)
        validate_performance_arguments(args)
    except ValueError as exc:
        parser.error(str(exc))
    if args.rcf and args.profile != "backend-db":
        parser.error("--rcf requires backend-db")
    managed_probe = (args.managed_agent_prototype or args.managed_forward_prototype
                     or args.managed_forward_remaining_gate or args.managed_agent_product_probe
                     or args.managed_agent_tls_probe
                     or args.managed_agent_package_probe)
    if managed_probe and (args.pytest or args.profile != (
            "smoke-production" if args.managed_agent_tls_probe else "kafka-integration")):
        parser.error("Managed probe requires its isolated Kafka profile without --pytest")
    if sum((args.managed_agent_prototype, args.managed_forward_prototype,
            args.managed_forward_remaining_gate, args.managed_agent_product_probe,
            args.managed_agent_tls_probe,
            bool(args.managed_agent_package_probe))) > 1:
        parser.error("Choose only one managed prototype")
    if args.managed_forward_remaining_case != "all" and not args.managed_forward_remaining_gate:
        parser.error("--managed-forward-remaining-case requires --managed-forward-remaining-gate")
    windows_ingest = (args.managed_ingest_performance or "").startswith("windows-")
    if args.windows_ingest_rows is not None and (
            args.managed_ingest_performance not in {
                "windows-compare", "windows-baseline", "windows-final", "windows-observer",
            }
            or not 60_000 <= args.windows_ingest_rows <= 4_747_963):
        parser.error("--windows-ingest-rows requires a timed Windows case and 60000–4747963 rows")
    if windows_ingest and sys.platform != "win32":
        parser.error("Windows Tail measurement requires Windows")
    if args.managed_ingest_performance and (args.profile != "managed-development" or managed_probe
            or args.ingest_baseline or args.archive_only or args.archive_performance
            or args.managed_archive_e2e or args.stage2_merged_path_e2e or args.pytest):
        parser.error("--managed-ingest-performance requires managed-development alone")
    if args.managed_archive_e2e and (args.profile != "managed-development" or managed_probe
            or args.stage2_merged_path_e2e or args.managed_ingest_performance or args.ingest_baseline or args.archive_only
            or args.archive_performance or args.aggregate_only or args.aggregate_performance
            or args.detector_only or args.browser_only or args.browser_spec or args.rcf
            or args.wal or args.pytest):
        parser.error("--managed-archive-e2e requires managed-development alone")
    if args.stage2_merged_path_e2e and (args.profile != "managed-development" or managed_probe
            or args.managed_ingest_performance or args.ingest_baseline or args.archive_only
            or args.archive_performance or args.aggregate_only or args.aggregate_performance
            or args.detector_only or args.browser_only or args.browser_spec or args.rcf
            or args.wal or args.pytest):
        parser.error("--stage2-merged-path-e2e requires managed-development alone")
    if args.managed_journal_probe_e2e and (args.profile != "managed-development" or managed_probe
            or args.managed_archive_e2e or args.stage2_merged_path_e2e
            or args.managed_ingest_performance or args.ingest_baseline or args.archive_only
            or args.archive_performance or args.aggregate_only or args.aggregate_performance
            or args.detector_only or args.browser_only or args.browser_spec or args.rcf
            or args.wal or args.pytest):
        parser.error("--managed-journal-probe-e2e requires managed-development alone")
    if args.detector_only and args.profile not in {"smoke-development", "smoke-production"}:
        parser.error("--detector-only requires a smoke profile")
    if args.wal and (args.profile != "backend-db" or args.rcf):
        parser.error("--wal requires backend-db without --rcf")
    if args.ingest_baseline and args.profile != "end-to-end":
        parser.error("--ingest-baseline requires end-to-end")
    if args.archive_only and (args.profile not in {"end-to-end", "smoke-production"} or args.ingest_baseline or args.aggregate_only
                              or args.aggregate_performance or args.detector_only or args.browser_only
                              or args.browser_spec or args.pytest or args.archive_performance):
        parser.error("--archive-only requires end-to-end or smoke-production without another scenario selector")
    if args.archive_performance and (args.profile != "end-to-end" or args.ingest_baseline or args.aggregate_only
                                     or args.aggregate_performance or args.detector_only or args.browser_only
                                     or args.browser_spec or args.pytest or args.rcf or args.wal):
        parser.error("--archive-performance requires end-to-end without another scenario selector")
    if args.ingest_detailed and not args.ingest_baseline:
        parser.error("--ingest-detailed requires --ingest-baseline")
    if args.ingest_detailed and args.ingest_baseline in INGEST_MATRIX_SELECTORS:
        parser.error("--ingest-detailed requires one selected baseline case")
    if args.ingest_run_dir or args.ingest_keep_run:
        if args.profile != "end-to-end" or args.ingest_baseline not in INGEST_MATRIX_SELECTORS:
            parser.error("--ingest-run-dir and --ingest-keep-run require end-to-end --ingest-baseline all")
        if not args.ingest_run_dir or not args.ingest_keep_run:
            parser.error("--ingest-run-dir and --ingest-keep-run must be used together")
    if args.ingest_baseline and (args.archive_performance or args.aggregate_only or args.aggregate_performance or args.detector_only
                                 or args.browser_only or args.browser_spec or args.rcf or args.wal or args.pytest):
        parser.error("--ingest-baseline cannot be combined with other scenario selectors")
    if args.ingest_run_dir:
        try:
            run = validate_ingest_run_dir(args.ingest_run_dir)
        except ValueError as exc:
            parser.error(str(exc))
    else:
        run = ROOT / ".test_runs" / "runs" / f"task21-{uuid4().hex}"
        run.mkdir(parents=True, exist_ok=False)
    env = {**os.environ, "TEMP": str(run), "TMP": str(run), "TMPDIR": str(run),
           "npm_config_cache": str(run / "npm-cache"), "PYTHONDONTWRITEBYTECODE": "1",
           "VITE_CACHE_DIR": str(run / "vite-cache"),
           "PYTEST_ADDOPTS": pytest_addopts(run)}
    compose = None
    project = None
    builder = None
    before = None
    successful = False
    matrix_ownership_verified = False
    try:
        if args.profile == "frontend":
            artifacts_before = frontend_artifact_snapshot()
            build_info = run / "frontend.tsbuildinfo"
            build_output = run / "frontend-dist"
            for check in ("typecheck", "lint", "format:check", "test", "build"):
                if check == "typecheck":
                    command(
                        [NPM, "exec", "--", "tsc", "--project", "tsconfig.json",
                         "--noEmit", "--incremental", "--tsBuildInfoFile", str(build_info)],
                        env=env,
                        cwd=ROOT / "frontend",
                    )
                elif check == "build":
                    command(
                        [NPM, "exec", "--", "tsc", "--project", "tsconfig.json",
                         "--noEmit", "--incremental", "--tsBuildInfoFile", str(build_info)],
                        env=env,
                        cwd=ROOT / "frontend",
                    )
                    command(
                        [NPM, "exec", "--", "vite", "build", "--outDir", str(build_output),
                         "--emptyOutDir"],
                        env=env,
                        cwd=ROOT / "frontend",
                    )
                elif check == "test":
                    command([NPM, "run", "test", "--", "--maxWorkers=1"],
                            env=env, cwd=ROOT / "frontend")
                else:
                    command([NPM, "run", check], env=env, cwd=ROOT / "frontend")
            artifacts_after = frontend_artifact_snapshot()
            if artifacts_after != artifacts_before:
                paths = sorted(set(artifacts_before) | set(artifacts_after))
                changed = [
                    path for path in paths
                    if artifacts_before.get(path) != artifacts_after.get(path)
                ]
                raise RuntimeError(
                    f"Frontend profile changed artifacts outside its run directory: {changed[:10]}"
                )
            successful = True
            return
        before = inventory(env)
        (run / "docker-before.json").write_text(json.dumps(before, indent=2), encoding="utf-8")
        if args.browser_only:
            env, compose, project = prepare(run, args.profile, include_oidc="auth.spec.ts" in selected_browsers)
        elif (args.aggregate_only or args.aggregate_performance or args.ingest_baseline
              or args.managed_ingest_performance
              or args.archive_performance or args.managed_agent_tls_probe):
            env, compose, project = prepare(run, args.profile, include_oidc=False)
        else:
            env, compose, project = prepare(run, args.profile)
        if args.managed_archive_e2e or args.stage2_merged_path_e2e or args.pipeline_performance:
            env["OIDC_STATE_SECRET"] = secrets.token_urlsafe(40)
        if args.aggregate_performance or args.browser_only and "detectors.live.spec.ts" in selected_browsers:
            from aggregate_performance import controlled_clock_overlay
            clock_overlay, clock_file = controlled_clock_overlay(run)
            compose += ["-f", str(clock_overlay)]
            env["AGGREGATE_CLOCK_FILE"] = str(clock_file)
        if args.browser_only or args.aggregate_only or args.detector_only or args.aggregate_performance:
            overlay = run / "browser-consumer.yml"
            overlay.write_text("services:\n  api:\n    environment:\n      KAFKA_CONSUMERS_ENABLED: 'false'\n"
                + (f"  frontend:\n    environment:\n      HMR_CLIENT_PORT: '{env['PROXY_BIND'].split(':')[1]}'\n"
                   if args.profile == "smoke-development" else ""), encoding="utf-8")
            compose += ["-f", str(overlay)]
        if args.pipeline_performance:
            overlay = run / "pipeline-browser.yml"
            port = env["PROXY_BIND"].split(":")[1]
            overlay.write_text(f"services:\n  frontend:\n    environment:\n      HMR_CLIENT_PORT: '{port}'\n",
                               encoding="utf-8")
            compose += ["-f", str(overlay)]
        if args.ingest_detailed or args.pipeline_performance == "live-probe":
            overlay = run / "ingest-timing.yml"
            overlay.write_text("services:\n  api:\n    environment:\n      DIPLOMA_INGEST_TIMING: '1'\n",
                               encoding="utf-8")
            compose += ["-f", str(overlay)]
        if args.ingest_baseline in {"archive-pair", "archive-compare", "archive-diagnostic",
                                    "archive-storage-pair"} or args.archive_performance:
            env["INGEST_ARCHIVE_COMPARE"] = "1"
            compose += ["--profile", "archive"]
        if args.pipeline_performance in ("joint-probe", "archive", "mixed", "moving", "matrix", "matrix-probe"):
            compose += ["--profile", "archive"]
        if args.managed_ingest_performance:
            compose += ["--profile", "archive"]
            if args.managed_ingest_performance in {
                "windows-feed", "windows-dense", "windows-faster", "windows-paced",
                "windows-parallel", "windows-load", "windows-trial", "windows-tune",
            }:
                from windows_ingest_trace import diagnostic_overlay
                compose += ["-f", str(diagnostic_overlay(run))]
            overlay = run / "managed-performance-proxy.yml"
            proxy_conf = run / "managed-performance-nginx.conf"
            nginx_text = (ROOT / "nginx" / "dev.conf").read_text(encoding="utf-8")
            marker = "    location = /api/v1/agent-ingest/batches {"
            if nginx_text.count(marker) != 1:
                raise RuntimeError("managed ingest Nginx location changed")
            prefix, ingest_location = nginx_text.split(marker, 1)
            if ingest_location.count("        access_log off;", 1) < 1:
                raise RuntimeError("managed ingest Nginx access setting changed")
            ingest_location = ingest_location.replace(
                "        access_log off;",
                "        access_log /var/log/nginx/task53_ingest.log task53;", 1)
            proxy_conf.write_text(
                "log_format task53 '$request_length $request_time "
                "$upstream_response_time $status $body_bytes_sent';\n"
                + prefix + marker + ingest_location,
                encoding="utf-8",
            )
            overlay.write_text(
                "services:\n  frontend:\n    image: nginx:1.30.5-alpine\n"
                "    build: !reset null\n    command: [sleep, infinity]\n"
                "    volumes: !reset []\n  proxy:\n    volumes:\n"
                f"      - {json.dumps(proxy_conf.resolve().as_posix() + ':/etc/nginx/conf.d/default.conf:ro')}\n",
                encoding="utf-8",
            )
            compose += ["-f", str(overlay)]
        if args.managed_archive_e2e or args.stage2_merged_path_e2e or args.managed_journal_probe_e2e:
            overlay = run / "managed-archive-e2e.yml"
            overlay.write_text(
                "services:\n  frontend:\n    image: nginx:1.30.5-alpine\n"
                "    build: !reset null\n    command: [sleep, infinity]\n"
                "    volumes: !reset []\n",
                encoding="utf-8",
            )
            compose += ["-f", str(overlay)]
        if args.ingest_baseline == "archive-storage-pair":
            env["INGEST_ARCHIVE_STORAGE"] = "1"
        if args.ingest_baseline == "archive-diagnostic":
            env["INGEST_ARCHIVE_DIAGNOSTIC"] = "1"
        if args.rcf:
            compose += ["--profile", "verification"]
        if args.profile == "external-end-to-end":
            compose += ["-f", str(wazuh_compose_overlay(run, env))]
        if managed_probe:
            # The delivery experiment reuses the already-built Kafka service image.
            # It must not rebuild the user's shared image or create an unrelated builder.
            for image in ("diploma-kafka:latest", "diploma-kafka-acls:latest"):
                command(["docker", "image", "inspect", "--format", "{{.Id}}", image],
                        env=env, capture=True)
            overlay = run / "managed-agent-images.yml"
            overlay.write_text("services:\n  kafka:\n    image: diploma-kafka:latest\n"
                               "    build: !reset null\n  kafka-acls:\n"
                               "    image: diploma-kafka-acls:latest\n    build: !reset null\n",
                               encoding="utf-8")
            compose += ["-f", str(overlay)]
        print(f"Profile={args.profile}; project={project}; run={run}", flush=True)
        kafka_address = ("private kafka:9092" if args.profile == "smoke-production"
                         else env["KAFKA_TEST_BOOTSTRAP_SERVERS"])
        print(f"Addresses: PostgreSQL={env['POSTGRES_BIND']}, Kafka={kafka_address}, proxy={env.get('HTTPS_BIND', env['PROXY_BIND'])}", flush=True)
        print("Secret variables: POSTGRES_PASSWORD_FILE, KAFKA_ADMIN_PASSWORD_FILE, KAFKA_READER_PASSWORD_FILE, AGENT_CREDENTIALS_KEY_FILE", flush=True)
        check_config(compose, project, env, run)
        if args.ingest_baseline in INGEST_MATRIX_SELECTORS:
            volumes = ingest_matrix_volume_names(compose, project, env)
        if args.check_only:
            print("Resolved Compose config passed isolated-resource checks", flush=True)
            successful = True
            return
        if args.ingest_baseline in INGEST_MATRIX_SELECTORS:
            assert_ingest_matrix_project_absent(project, env, volumes)
            if any(entry.split(" ", 1)[1].startswith(f"{project}-") for entry in before["images"]):
                raise RuntimeError("Ingest matrix project images existed before this run")
            matrix_ownership_verified = True
        if not managed_probe and (args.rcf or args.wal or args.profile in {"kafka-integration", "smoke-development", "smoke-production", "end-to-end", "external-end-to-end", "managed-development", "managed-production"}):
            if args.ingest_baseline in INGEST_MATRIX_SELECTORS:
                pull_buildkit_for_ingest_matrix(env)
            builder = project + "_builder"
            command(["docker", "buildx", "create", "--name", builder, "--driver", "docker-container",
                     "--driver-opt", "network=host", "--bootstrap"], env=env)
            env["BUILDX_BUILDER"] = builder
            env["COMPOSE_DOCKER_CLI_BUILD"] = "1"
        if args.profile == "backend-db":
            command([*compose, "up", "-d", "--wait", "postgres"], env=env)
            if args.wal:
                command([*compose, "up", "-d", "--build", "--wait", "wal-decoder"], env=env)
                command([*compose, "run", "--rm", "--no-deps", "wal-bootstrap", "python", "-c",
                         (ROOT / "scripts/wal_bootstrap_scenarios.py").read_text(encoding="utf-8")], env=env, timeout=120)
            elif args.rcf:
                command([*compose, "build", "ml-verification"], env=env)
                nodes = args.pytest or ["tests/ml/rcf_gate.py", "tests/ml/rcf_service.py",
                    "tests/ml/test_rcf_entity_behaviour.py", "tests/test_detector_numeric.py",
                    "tests/test_detector_rules.py", "tests/ml/rcf_worker.py", "tests/test_model_runtime.py",
                    "tests/ml/event_time.py", "tests/ml/rcf_migrations.py"]

                def verify_rcf(selected, mounts=()):
                    command([*compose, "run", "--rm", "--no-deps", *mounts, "ml-verification",
                             "python", "scripts/run_tests.py", "--temporary", "--pytest", *selected],
                            env=env, timeout=600)

                series = [node for node in nodes if node.split("::")[0] == "tests/ml/rcf_history.py"]
                if ordinary := [node for node in nodes if node not in series]:
                    verify_rcf(ordinary)
                if series:
                    sys.path[:0] = [str(ROOT / "backend"), str(ROOT / "backend/tests")]
                    from pipeline_vectors import prepare as prepare_vectors
                    coordinates = run / "coordinates.json"
                    count = prepare_vectors(coordinates)
                    progress = run / "vector-checkpoints"
                    progress.mkdir(mode=0o700)
                    user = []
                    if sys.platform.startswith("linux") and os.getuid() != 0:
                        user = ["--user", f"{os.getuid()}:{os.getgid()}"]
                    elif sys.platform.startswith("linux"):
                        os.chown(progress, 10001, 10001)
                    for first in range(0, count, 256):
                        verify_rcf(series, [*user, "-v", f"{coordinates.resolve()}:/tmp/coordinates.json:ro",
                            "-v", f"{progress.resolve()}:/tmp/vector-checkpoints",
                            "-e", f"VECTOR_OFFSET={first}"])
            elif args.pytest:
                command([sys.executable, "-m", "pytest", "-q", "--tb=line", *args.pytest],
                        env=env, cwd=ROOT / "backend")
            else:
                # The DB profile runs all broker-independent tests through the
                # same disposable database runner as kafka-integration.
                selected = backend_db_test_nodes()
                command([sys.executable, "scripts/run_tests.py", "--temporary", "--pytest", *selected],
                        env=env, cwd=ROOT / "backend")
            migration_env = {**env, "DATABASE_URL": env["TEST_DATABASE_URL"]}
            migration_env.pop("DATABASE_URL_FILE", None)
            command([sys.executable, "-m", "alembic", "upgrade", "head"], env=migration_env, cwd=ROOT / "backend")
            command([sys.executable, "-m", "alembic", "check"], env=migration_env, cwd=ROOT / "backend")
        elif args.profile in {"managed-development", "managed-production"}:
            services = ["postgres", "kafka", "kafka-acls", "migrate", "api",
                        "provisioner", "agent-ingest", "ingest-telemetry-worker", "proxy"]
            if args.pipeline_performance:
                seed = None
                services.extend(("frontend", "aggregate-worker", "detector-worker"))
                if args.pipeline_performance not in ("control", "findings"):
                    from pipeline_restore import restore
                    # Finish network-dependent builds before importing the history.
                    images = [*services, "wal-bootstrap", "wal-decoder"]
                    if args.pipeline_performance in ("joint-probe", "archive", "mixed", "moving", "matrix", "matrix-probe"):
                        images.append("archive-worker")
                    command([*compose, "build", *images], env=env)
                    if args.pipeline_performance == "finding-controls":
                        sys.path.insert(0, str(ROOT / "backend"))
                        from pipeline_findings import load_controls
                        load_controls(compose, env, command)
                    else:
                        seed = restore(compose, env, command, diagnostic=args.pipeline_performance)
            if args.managed_ingest_performance or args.managed_archive_e2e or args.stage2_merged_path_e2e:
                command([*compose, "build", "archive-worker"], env=env)
            if windows_ingest:
                services.append("archive-worker")
            if args.stage2_merged_path_e2e:
                command([*compose, "build", "aggregate-worker", "detector-worker"], env=env)
                services.append("archive-worker")
            build = "--no-build" if args.pipeline_performance not in (None, "control", "findings") else "--build"
            command([*compose, "up", build, "-d", "--wait", *services], env=env)
            if args.pipeline_performance:
                run_pipeline_cases(compose, project, env, run, before, services,
                                   args.pipeline_performance, seed, args.pipeline_rate)
            elif args.managed_archive_e2e or args.stage2_merged_path_e2e:
                verify_kafka_metadata(compose, env)
                verify_api_metadata(compose, env)
                from managed_installed_https_scenarios import run_installed_https_smoke
                run_installed_https_smoke(env, project, run, production=False,
                                          archive=True, compose=compose, command=command,
                                          merged_path=args.stage2_merged_path_e2e)
            elif args.managed_journal_probe_e2e:
                verify_kafka_metadata(compose, env)
                verify_api_metadata(compose, env)
                from managed_installed_journald_probe import (
                    run_installed_journald_probe,
                )
                run_installed_journald_probe(env, project, run, args.managed_agent_package_target)
            elif windows_ingest:
                verify_kafka_metadata(compose, env)
                verify_api_metadata(compose, env)
                from windows_ingest_performance import run_windows_performance
                images = {}
                selection = args.managed_ingest_performance
                cases = {
                    "windows-compare": ["windows-baseline", "windows-final"],
                    "windows-feed": ["windows-dense", "windows-paced", "windows-faster"],
                    "windows-tune": ["windows-load", "windows-trial"],
                    "windows-parallel": ["windows-load", "windows-load-peer",
                                         "windows-six", "windows-six-peer"],
                }.get(selection, [selection])
                for index, case in enumerate(cases):
                    if index:
                        from managed_ingest_performance import _reset_stand
                        _reset_stand(compose, project, env, run, before, command)
                        if case == "windows-six":
                            diagnostic_overlay(run, six=True)
                        check_config(compose, project, env, run)
                        command([*compose, "up", "-d", "--no-build", "--wait", *services], env=env)
                        verify_kafka_metadata(compose, env)
                        verify_api_metadata(compose, env)
                    for service in ("api", "agent-ingest", "archive-worker"):
                        image = command(["docker", "inspect", "--format", "{{.Image}}",
                                         f"{project}-{service}-1"], env=env, capture=True).strip()
                        if not image or images.setdefault(service, image) != image:
                            raise RuntimeError(f"Different server image for {service}")
                        print(f"SERVER_IMAGE {service} {image}", flush=True)
                    run_windows_performance(compose, env, run, case, command,
                                            rows=args.windows_ingest_rows or 60_000)
            elif args.managed_ingest_performance:
                verify_kafka_metadata(compose, env)
                verify_api_metadata(compose, env)
                from managed_ingest_performance import run_managed_performance
                run_managed_performance(compose, project, env, run, before,
                                        services, args.managed_ingest_performance,
                                        command)
            else:
                from managed_https_scenarios import run_managed_https_smoke
                from managed_installed_https_scenarios import run_installed_https_smoke
                run_managed_https_smoke(compose, env, project, run,
                                        production=args.profile == "managed-production")
                run_installed_https_smoke(env, project, run,
                                          production=args.profile == "managed-production")
        elif args.profile == "kafka-integration":
            command([*compose, "up", "-d", "--no-build" if managed_probe else "--build",
                     "--wait", "postgres", "kafka", "kafka-acls"], env=env)
            verify_kafka_metadata(compose, env)
            if args.managed_agent_prototype:
                from managed_agent_prototype import run_prototype
                run_prototype(compose, env, project, run)
            elif args.managed_forward_prototype:
                from managed_forward_prototype import run_forward_prototype
                run_forward_prototype(compose, env, project, run)
            elif args.managed_forward_remaining_gate:
                from managed_forward_remaining_gate import run_remaining_gate
                run_remaining_gate(compose, env, project, run, args.managed_forward_remaining_case)
            elif args.managed_agent_product_probe:
                from managed_agent_product_probe import run_product_probe
                run_product_probe(compose, env, project, run)
            elif args.managed_agent_package_probe:
                from managed_agent_package_probe_runner import run_package_probe
                run_package_probe(env, project, args.managed_agent_package_probe,
                                  run, args.managed_agent_package_target)
            elif args.pytest:
                command([sys.executable, "-m", "pytest", "-q", *args.pytest], env=env, cwd=ROOT / "backend")
            else:
                command([sys.executable, "scripts/run_tests.py", "--temporary"], env=env, cwd=ROOT / "backend")
        elif args.managed_agent_tls_probe:
            command([*compose, "up", "-d", "--no-build", "--wait",
                     "kafka", "kafka-acls"], env=env)
            verify_kafka_metadata(compose, env)
            from managed_agent_tls_probe import run_tls_probe
            run_tls_probe(compose, env, project, run)
        elif args.profile in {"smoke-development", "smoke-production", "end-to-end", "external-end-to-end"}:
            production = args.profile in {"smoke-production", "external-end-to-end"}
            services = ["postgres", "kafka", "kafka-acls", "migrate", "api", "provisioner", "aggregate-worker", "detector-worker", "proxy"]
            if args.ingest_baseline or args.archive_only or args.archive_performance:
                services.remove("aggregate-worker")
                services.remove("detector-worker")
            if args.aggregate_only or args.aggregate_performance:
                services.remove("provisioner")
            if args.browser_only:
                services.remove("provisioner")
                if not any(name.startswith(("aggregates.", "detectors.")) for name in selected_browsers):
                    services.remove("aggregate-worker")
                    services.remove("detector-worker")
            if args.profile == "external-end-to-end":
                services.append("indexer")
            if not args.aggregate_only and not args.aggregate_performance and args.profile in {"smoke-development", "smoke-production"} and (not args.browser_only or "auth.spec.ts" in selected_browsers):
                services.append("oidc-idp")
            if not production:
                services.append("frontend")
            if args.ingest_baseline in {"archive-pair", "archive-compare", "archive-diagnostic",
                                            "archive-storage-pair"} or args.archive_performance:
                command([*compose, "build", "archive-worker"], env=env)
            command([*compose, "up", "--build", "-d", *(services if args.browser_only or args.aggregate_only or args.aggregate_performance or args.archive_only or args.archive_performance else [] if args.profile.startswith("smoke-") else services)], env=env)
            command([*compose, "up", "-d", "--wait",
                     *(["--no-build"] if args.ingest_baseline in INGEST_MATRIX_SELECTORS else []), *services], env=env)
            if args.aggregate_performance:
                from aggregate_performance import run_aggregate_performance
                smoke_http(env, production)
                run_aggregate_performance(compose, env, production, run, command,
                    case_group=args.aggregate_performance_group)
                successful = True
                return
            if args.aggregate_only or args.detector_only:
                from capture_lifecycle_scenarios import capture_lifecycle
                from event_time_test_scenarios import aggregate_event_time_smoke
                smoke_http(env, production)
                aggregate_event_time_smoke(compose, env, production, command,
                    lambda: capture_lifecycle(compose, env, production, command, smoke_http,
                        lambda: record_compose_volumes(project, env, run), services=services))
                successful = True
                return
            if args.browser_only:
                from browser_test_scenarios import run_browsers
                smoke_http(env, production)
                run_browsers(compose, env, project, run, production, selected_browsers, command, oidc_administration_smoke)
                successful = True
                return
            if args.profile in {"smoke-development", "smoke-production"}:
                idp_container = command([*compose, "ps", "-q", "oidc-idp"], env=env, capture=True).strip()
                inspection = json.loads(command(["docker", "inspect", idp_container], env=env, capture=True))[0]
                bindings = inspection["HostConfig"]["PortBindings"]
                expected = ({f"{env['OIDC_STUB_PORT']}/tcp": [{"HostIp": "127.0.0.1",
                    "HostPort": env["OIDC_STUB_PUBLIC_PORT"]}]} if not production else {})
                if bindings != expected:
                    raise RuntimeError(f"Synthetic OIDC port binding differs from the profile: {bindings!r}")
                attached = inspection["NetworkSettings"]["Networks"]
                network_name = f"{project}_oidc-private"
                expected_network_names = ({network_name, f"{project}_oidc-browser"}
                                          if not production else {network_name})
                if set(attached) != expected_network_names:
                    raise RuntimeError(f"Synthetic OIDC provider escaped its private network: {sorted(attached)}")
                print(f"Synthetic IdP isolation passed: {network_name}, service oidc-idp:{env['OIDC_STUB_PORT']}", flush=True)
            if args.profile in {"external-end-to-end", "smoke-production"}:
                verify_private_kafka_metadata(compose, env)
            else:
                verify_kafka_metadata(compose, env)
                verify_api_metadata(compose, env)
            if args.profile == "end-to-end":
                verify_agent_metadata(compose, project, env)
            smoke_http(env, production)
            if args.archive_performance:
                from archive_performance import run_archive_performance
                command([*compose, "run", "--rm", "--no-deps", "wal-bootstrap", "python", "-c",
                         (ROOT / "scripts/wal_bootstrap_scenarios.py").read_text(encoding="utf-8")],
                        env=env, timeout=120)
                run_archive_performance(compose, project, env, run, command)
                successful = True
                return
            if args.ingest_baseline:
                from ingest_baseline import run_ingest_baseline
                if args.ingest_baseline in INGEST_MATRIX_SELECTORS:
                    cases = (("single350", True),) if args.ingest_baseline == "archive-diagnostic" else (
                             INGEST_ARCHIVE_COMPARE_CASES if args.ingest_baseline == "archive-compare"
                             else INGEST_ARCHIVE_COMPARE_CASES[:2] if args.ingest_baseline in {
                                 "archive-pair", "archive-storage-pair"}
                             else INGEST_THROUGHPUT_CASES if args.ingest_baseline == "throughput-all"
                             else INGEST_MATRIX_CASES)
                    run_ingest_matrix(compose, project, env, run, before, services, cases)
                else:
                    run_ingest_baseline(compose, project, env, run, command,
                                        args.ingest_baseline, args.ingest_detailed)
                successful = True
                return
            if args.archive_only:
                if production:
                    production_archive_smoke(compose, project, env, run, services)
                else:
                    end_to_end(compose, project, env, run, archive_only=True, services=services)
                successful = True
                return
            if args.profile in {"smoke-development", "smoke-production", "end-to-end"}:
                from capture_lifecycle_scenarios import capture_lifecycle
                from event_time_test_scenarios import aggregate_event_time_smoke
                if args.profile.startswith("smoke-"):
                    command([*compose, "run", "--rm", "--no-deps", "wal-bootstrap", "python", "-c",
                             (ROOT / "scripts/wal_bootstrap_scenarios.py").read_text(encoding="utf-8")], env=env, timeout=120)
                # The HTTP fixture owns its processing identities. Recreate only
                # API with consumers disabled, then restore the full profile for
                # subsequent agent ingestion and authentication scenarios.
                overlay = run / "event-time-consumer.yml"
                overlay.write_text("services:\n  api:\n    environment:\n      KAFKA_CONSUMERS_ENABLED: 'false'\n", encoding="utf-8")
                event_compose = [*compose, "-f", str(overlay)]
                try:
                    command([*event_compose, "up", "-d", "--no-deps", "--wait", "api"], env=env)
                    # API has no container healthcheck; wait for its route through proxy after recreation.
                    smoke_http(env, production)
                    aggregate_event_time_smoke(event_compose, env, production, command,
                        lambda: capture_lifecycle(event_compose, env, production, command, smoke_http,
                            lambda: record_compose_volumes(project, env, run), services=services))
                finally:
                    command([*compose, "up", "-d", "--no-deps", "--wait", "api"], env=env)
                    smoke_http(env, production)
            if args.profile in {"smoke-development", "smoke-production"}:
                oidc_administration_smoke(compose, env, production)
            if args.profile == "smoke-development":
                password = secrets.token_urlsafe(24)
                browser_env = {**env, "TASK21_ADMIN_PASSWORD": password,
                               "TASK21_SECURE_COOKIE": "false",
                               "PLAYWRIGHT_BASE_URL": f"http://127.0.0.1:{env['PROXY_BIND'].split(':')[1]}",
                               "PLAYWRIGHT_USERNAME": "task21admin",
                               "PLAYWRIGHT_PASSWORD": password,
                               "PLAYWRIGHT_OIDC": "1"}
                if not browser_env.get("PLAYWRIGHT_CHROME_PATH"):
                    for candidate in (r"C:\Program Files\Google\Chrome\Application\chrome.exe",
                                      r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"):
                        if Path(candidate).is_file():
                            browser_env["PLAYWRIGHT_CHROME_PATH"] = candidate
                            break
                create = (
                    "import os,app.cli as cli; "
                    "cli.getpass.getpass=lambda prompt: os.environ['TASK21_ADMIN_PASSWORD']; "
                    "raise SystemExit(cli.create_admin('task21admin','Task 21 admin'))"
                )
                command([*compose, "exec", "-T", "-e", f"TASK21_ADMIN_PASSWORD={password}",
                         "api", "python", "-c", create], env=browser_env)
                command([NPM, "run", "test:browser", "--", "proxy.session.spec.ts",
                         "--output", str(run / "development-session-playwright")],
                        env=browser_env, cwd=ROOT / "frontend")
                command([NPM, "run", "test:browser", "--", "auth.spec.ts",
                         "--grep", "mobile navigation, account layout and viewport bounds",
                         "--output", str(run / "development-navigation-playwright")],
                        env=browser_env, cwd=ROOT / "frontend")
                command([NPM, "run", "test:browser", "--", "administration.live.spec.ts",
                         "--output", str(run / "development-administration-playwright")],
                        env={**browser_env, "TASK21_ADMIN_PASSWORD": password},
                        cwd=ROOT / "frontend")
            if production:
                command([*compose, "exec", "-T", "proxy", "sh", "-c",
                         (
                             "test ! -e /usr/bin/node && test ! -e /app && "
                             "test -z \"$(find /usr/share/nginx/html -name '*.map' -print -quit)\""
                         )], env=env)
                command([*compose, "up", "-d", "--no-deps", "--force-recreate", "--wait", "proxy"], env=env)
                smoke_http(env, True)
            if args.profile == "end-to-end" and not args.aggregate_only:
                end_to_end(compose, project, env, run)
            if args.profile == "external-end-to-end":
                external_end_to_end(compose, project, env, run)
            if args.profile == "smoke-production":
                from managed_https_scenarios import run_managed_https_smoke
                tls_agent_smoke(compose, project, env, run, session_only=True)
                run_managed_https_smoke(compose, env, project, run, production=True)
        successful = True
    finally:
        cleanup_error = None
        if before is not None:
            try:
                agent_cleanup_error = None
                if (compose and project and not args.check_only
                        and (args.ingest_baseline not in INGEST_MATRIX_SELECTORS or matrix_ownership_verified)):
                    if args.ingest_baseline in INGEST_MATRIX_SELECTORS:
                        try:
                            remove_owned_ingest_agents(project, env)
                        except (RuntimeError, ValueError) as exc:
                            agent_cleanup_error = exc
                    if not successful and not args.pipeline_performance and args.profile in {"backend-db", "kafka-integration", "smoke-development", "smoke-production", "end-to-end", "external-end-to-end", "managed-development", "managed-production"}:
                        logs = subprocess.run([*compose, "logs", "--no-color", "--tail=100", "postgres", "kafka", "api", "agent-ingest", "proxy"], cwd=ROOT, env=env, check=False, text=True, capture_output=True)
                        selected = [line for line in logs.stdout.splitlines() if any(
                            token in line for token in ("ERROR", "Exception", "Caused by", "SSL", "TLS", "certificate", "unhealthy", "connect() failed", "host not found", "no resolver")
                        )]
                        print("\n".join(selected[-25:]).replace(env["POSTGRES_PASSWORD"], "[REDACTED]"), file=sys.stderr)
                    record_compose_volumes(project, env, run)
                    cleanup_compose = ([*compose, "--profile", "archive"]
                                       if args.archive_only or args.managed_archive_e2e
                                       or args.stage2_merged_path_e2e else compose)
                    command([*cleanup_compose, "down", "--volumes", "--remove-orphans"], env=env)
                    remove_recorded_volumes(project, env, run, before)
                    for service in ("kafka", "kafka-acls", "migrate", "api", "agent-ingest", "ingest-telemetry-worker", "archive-worker", "provisioner", "wal-bootstrap", "wal-decoder", "aggregate-worker", "detector-worker", "frontend", "proxy", "browser", "oidc-browser", "oidc-idp", "ml-verification"):
                        image = f"{project}-{service}"
                        matches = command(["docker", "image", "ls", "--filter", f"reference={image}", "--format", "{{.Repository}}"], env=env, capture=True).splitlines()
                        if image in matches:
                            command(["docker", "image", "rm", image], env=env)
                owned_builder_images = builder_image_ids(builder, env) if builder else set()
                if builder:
                    command(["docker", "buildx", "rm", "--force", builder], env=env)
                    env.pop("BUILDX_BUILDER", None)
                restore_buildkit_image_tag(before, env, owned_builder_images)
                if args.managed_agent_package_probe or args.managed_journal_probe_e2e:
                    from managed_agent_package_probe_runner import (
                        DEFAULT_TARGETS,
                        PACKAGE_IMAGES,
                    )
                    selected = (DEFAULT_TARGETS if args.managed_agent_package_target == "all"
                                else (args.managed_agent_package_target,))
                    package_bases = tuple(PACKAGE_IMAGES[item] for item in selected)
                elif args.profile in {"managed-development", "managed-production"}:
                    package_bases = ("ubuntu:24.04",)
                else:
                    package_bases = ()
                remove_new_images(before, env, project or "", args.profile,
                                  owned_builder_images,
                                  package_bases)
                after = inventory(env)
                (run / "docker-after.json").write_text(json.dumps(after, indent=2), encoding="utf-8")
                if project and (args.ingest_baseline not in INGEST_MATRIX_SELECTORS or matrix_ownership_verified):
                    residual = command(["docker", "ps", "-a", "--filter", f"label=com.docker.compose.project={project}", "--format", "{{.ID}}"], env=env, capture=True).strip()
                    volumes = command(["docker", "volume", "ls", "--filter", f"label=com.docker.compose.project={project}", "--format", "{{.Name}}"], env=env, capture=True).strip()
                    networks = command(["docker", "network", "ls", "--filter", f"label=com.docker.compose.project={project}", "--format", "{{.Name}}"], env=env, capture=True).strip()
                    if residual or volumes or networks:
                        raise RuntimeError(f"Temporary Docker resources remain for {project}: containers={residual!r}, volumes={volumes!r}, networks={networks!r}")
                compare_inventory(before, after, project or "unassigned project")
                if agent_cleanup_error is not None:
                    raise RuntimeError(f"Ingest agent cleanup failed: {agent_cleanup_error}") from agent_cleanup_error
            except Exception as exc:  # noqa: BLE001 -- finally must report any cleanup failure.
                cleanup_error = exc
        run_root = (ROOT / ".test_runs" / "runs").resolve()
        target = run.resolve()
        if target == run_root or not target.is_relative_to(run_root):
            raise RuntimeError(f"Unexpected run cleanup path: {target}")
        if cleanup_error is not None:
            try:
                current = inventory(env)
                remaining = {kind: sorted(set(current[kind]) - set(before[kind]))
                             for kind in before if set(current[kind]) - set(before[kind])}
            except Exception as exc:  # noqa: BLE001 -- include inventory failure in cleanup report.
                remaining = {"inventory_error": str(exc)}
            raise RuntimeError(
                f"Docker cleanup failed for {project or 'unassigned project'}: "
                f"{cleanup_error}; remaining={remaining}; run directory={run}"
            ) from cleanup_error
        import shutil
        if not args.ingest_keep_run:
            if managed_probe:
                # Docker Desktop on Windows may release a removed container's
                # SQLite bind mount a moment after the Docker API returns.
                for attempt in range(5):
                    try:
                        shutil.rmtree(target)
                        break
                    except PermissionError:
                        if attempt == 4:
                            raise
                        time.sleep(2)
            else:
                shutil.rmtree(target)


if __name__ == "__main__":
    main()
