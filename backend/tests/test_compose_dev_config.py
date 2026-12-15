"""Check the rendered Compose boundary, not only in-process Settings values."""

import json
import os
import shutil
import subprocess
from pathlib import Path
from uuid import uuid4

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize(("processes", "expected_processes"), [("", "4"), ("2", "2")],
                         ids=["default", "override"])
def test_dev_compose_passes_external_key_and_oidc_settings(processes, expected_processes):
    if shutil.which("docker") is None:
        pytest.skip("Docker Compose CLI is unavailable")

    project = f"diploma-config-check-{uuid4().hex[:12]}"
    expected = {
        "EXTERNAL_SECRET_KEY": "FjzCZG1bo4T5WBYB_oBUrhyoSEkbxsOgCwMsNXCEsVw=",
        "OIDC_ENABLED": "true",
        "OIDC_ISSUER_URL": "https://identity.example.test",
        "OIDC_CLIENT_ID": "dev-client",
        "OIDC_CLIENT_SECRET": "synthetic-dev-client-secret",
        "OIDC_REDIRECT_URI": "http://localhost:18080/api/v1/auth/oidc/callback",
        "OIDC_SCOPES": "openid,profile,email",
        "OIDC_SUCCESS_REDIRECT_URL": "/",
        "OIDC_ERROR_REDIRECT_URL": "/login?error=oidc",
        "LOCAL_AUTH_ENABLED": "true",
    }
    environment = os.environ.copy()
    environment.update(expected)
    environment.update({
        "POSTGRES_DB": "diploma_compose_config_check",
        "POSTGRES_BIND": "127.0.0.1:15433:5432",
        "PROXY_BIND": "127.0.0.1:18080:8080",
        "KAFKA_HOST_PORT": "19093",
        "COMPOSE_SUBNET": "172.31.83.0/24",
        "COMPOSE_IP_RANGE": "172.31.83.128/25",
        "PROXY_IP": "172.31.83.10",
        "AGGREGATE_PROCESSES": processes,
    })
    compose = [
        "docker", "compose", "-p", project,
        "-f", "docker-compose.yml", "-f", "docker-compose.dev.yml",
    ]
    result = subprocess.run(
        [*compose, "config", "--format", "json"],
        cwd=ROOT, env=environment, capture_output=True, text=True,
        check=True, timeout=30,
    )
    config = json.loads(result.stdout)
    network = config["networks"]["internal"]["ipam"]["config"][0]
    assert network["subnet"] == "172.31.83.0/24"
    assert network["ip_range"] == "172.31.83.128/25"
    assert config["services"]["proxy"]["networks"]["internal"]["ipv4_address"] == "172.31.83.10"
    api = config["services"]["api"]["environment"]
    assert config["name"] == project
    assert {item["name"] for item in config["volumes"].values()} == {
        f"{project}_postgres_data", f"{project}_kafka_data",
        f"{project}_frontend_node_modules", f"{project}_archive_data",
    }
    archive_path = "/var/lib/diploma/archive"

    def assert_archive_mount(service, *, read_only):
        mounts = [mount for mount in service["volumes"]
                  if mount["source"] == "archive_data" or mount["target"] == archive_path]
        assert len(mounts) == 1
        assert mounts[0]["source"] == "archive_data"
        assert mounts[0]["target"] == archive_path
        assert mounts[0]["type"] == "volume"
        assert mounts[0].get("read_only", False) is read_only

    assert_archive_mount(config["services"]["api"], read_only=True)
    assert "archive-worker" not in config["services"]
    archive_result = subprocess.run(
        [*compose, "--profile", "archive", "config", "--format", "json"],
        cwd=ROOT, env=environment, capture_output=True, text=True,
        check=True, timeout=30,
    )
    archive_worker = json.loads(archive_result.stdout)["services"]["archive-worker"]
    assert archive_worker["profiles"] == ["archive"]
    assert archive_worker["command"] == ["python", "-m", "app.archive_entrypoint"]
    assert_archive_mount(archive_worker, read_only=False)
    assert archive_worker["environment"]["ARCHIVE_COPY_ENABLED"] == "true"
    for key, value in expected.items():
        assert api[key] == value
    assert api["ENVIRONMENT"] == "development"
    assert api["SESSION_COOKIE_SECURE"] == "false"
    kafka = config["services"]["kafka"]
    assert kafka["environment"]["DIPLOMA_KAFKA_MODE"] == "development"
    assert kafka["ports"][0]["host_ip"] == "127.0.0.1"
    assert kafka["healthcheck"]["test"][1].find("--command-config") >= 0
    assert api["KAFKA_SECURITY_PROTOCOL"] == "SASL_PLAINTEXT"
    assert api["KAFKA_DEV_ALLOWED_BOOTSTRAP_SERVERS"] == (
        "127.0.0.1:19093,localhost:19093,[::1]:19093,kafka:9092"
    )
    assert config["services"]["api"]["depends_on"]["kafka-acls"]["condition"] == "service_completed_successfully"
    worker = config["services"]["detector-worker"]
    assert worker["build"]["dockerfile"] == "Dockerfile.ml"
    assert worker["command"] == ["python", "-m", "app.detector_worker"]
    assert int(worker["mem_limit"]) == 1024**3 and float(worker["cpus"]) == 2
    assert not worker.get("ports") and not worker.get("secrets")
    for name in ("detector-worker", "aggregate-worker"):
        reader = config["services"][name]
        expected_keys = {"DATABASE_URL", "ARCHIVE_ROOT"}
        if name == "aggregate-worker":
            expected_keys.add("AGGREGATE_PROCESSES")
            assert reader["environment"]["AGGREGATE_PROCESSES"] == expected_processes
        assert set(reader["environment"]) == expected_keys
        assert reader["environment"]["DATABASE_URL"] == archive_worker["environment"]["DATABASE_URL"]
        assert reader["environment"]["DATABASE_URL"].endswith("/diploma_compose_config_check")
        assert reader["environment"]["ARCHIVE_ROOT"] == archive_path
        assert_archive_mount(reader, read_only=True)
    assert worker["healthcheck"]["test"] == ["CMD", "python", "-m", "app.detector_health"]
