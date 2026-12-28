"""Regression checks for Docker resources created before Compose starts."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from confluent_kafka import KafkaError, KafkaException

from scripts import agent_test_profiles as profiles


def test_profile_avoids_kafka_listeners_and_repeated_ports(monkeypatch):
    proposed = iter((9092, 9093, 9094, 9094, 9095, 9096, 9097))
    monkeypatch.setattr(profiles, "free_port", lambda: next(proposed))
    assert profiles._profile_ports() == [9094, 9095, 9096, 9097]
    monkeypatch.setattr(profiles, "free_port", lambda: 9093)
    with pytest.raises(RuntimeError, match="distinct test ports"):
        profiles._profile_ports()


def test_volume_inventory_survives_down_and_cleans_only_proven_mounts(tmp_path, monkeypatch):
    project = "diploma_t21_volume_test"
    current = "first"
    present = {"anonymous-first", "anonymous-second", "foreign"}
    removed = []
    def command(args, **_kwargs):
        if args[:3] == ["docker", "ps", "-aq"]:
            return current if "label=" in args[-1] else ""
        if args[:4] == ["docker", "inspect", "--type", "container"]:
            return json.dumps([{"Id": current, "Config": {"Labels": {
                "com.docker.compose.project": project, "com.docker.compose.service": "kafka"}},
                "Mounts": [{"Type": "volume", "Name": "anonymous-" + current,
                            "Destination": "/etc/kafka/secrets"}]}])
        if args[:3] == ["docker", "volume", "ls"]:
            return "\n".join(present)
        if args[:3] == ["docker", "volume", "inspect"]:
            return json.dumps([{"Name": args[3], "Labels": {"com.docker.volume.anonymous": ""}}])
        if args[:3] == ["docker", "volume", "rm"]:
            present.remove(args[3])
            removed.append(args[3])
            return ""
        raise AssertionError(args)
    monkeypatch.setattr(profiles, "command", command)
    profiles.record_compose_volumes(project, {}, tmp_path)
    # The first container disappeared in ordinary down; its association must
    # still be present when the second cycle records a different anonymous mount.
    current = "second"
    profiles.record_compose_volumes(project, {}, tmp_path)
    profiles.remove_recorded_volumes(project, {}, tmp_path, {"volumes": ["foreign"]})
    assert removed == ["anonymous-first", "anonymous-second"]
    assert present == {"foreign"}


@pytest.mark.parametrize("reason", ["preexisting", "attached", "labels", "project"])
def test_recorded_volume_cleanup_refuses_unproven_or_attached_volume(tmp_path, monkeypatch, reason):
    project = "diploma_t21_volume_test"
    record = {"project": "foreign" if reason == "project" else project,
              "container": "owned", "volume": "candidate", "service": "kafka", "destination": "/data"}
    (tmp_path / "compose-volume-mounts.json").write_text(json.dumps([record]), encoding="utf-8")
    def command(args, **_kwargs):
        assert args[:3] != ["docker", "volume", "rm"]
        if args[:3] == ["docker", "volume", "ls"]:
            return "candidate"
        if args[:3] == ["docker", "ps", "-aq"]:
            return "foreign-container" if reason == "attached" else ""
        return json.dumps([{"Name": "candidate", "Labels": {}}])
    monkeypatch.setattr(profiles, "command", command)
    with pytest.raises(RuntimeError):
        profiles.remove_recorded_volumes(project, {}, tmp_path,
                                         {"volumes": ["candidate"] if reason == "preexisting" else []})


@pytest.mark.parametrize("check_only", [False, True])
def test_external_preparation_removes_only_new_image(tmp_path: Path, monkeypatch, check_only: bool):
    project = "diploma_t21_cleanup_test"
    image = "sha256:new-wazuh wazuh/wazuh-indexer:<none>"
    foreign = "sha256:old-foreign user/foreign:latest"
    present = {foreign}
    removed: list[str] = []
    before = {kind: [] for kind in (
        "containers", "networks", "volumes", "images", "builders", "default_cache"
    )}
    before["images"] = [foreign]

    def inventory(_env):
        return {**before, "images": sorted(present)}

    def command(args, **_kwargs):
        if args[:3] == ["docker", "image", "rm"]:
            assert args[3] == "sha256:new-wazuh"
            present.remove(image)
            removed.append(args[3])
        return ""

    def prepare(run, _profile):
        return ({"POSTGRES_PASSWORD": "synthetic", "POSTGRES_BIND": "127.0.0.1:1:5432",
                 "KAFKA_TEST_BOOTSTRAP_SERVERS": "127.0.0.1:2", "PROXY_BIND": "127.0.0.1:3:8080"},
                ["docker", "compose", "-p", project], project)

    def overlay(run, _env):
        present.add(image)
        if not check_only:
            raise RuntimeError("synthetic hash failure")
        path = run / "wazuh-compose.json"
        path.write_text("{}", encoding="utf-8")
        return path

    monkeypatch.setattr(profiles, "ROOT", tmp_path)
    monkeypatch.setattr(profiles, "inventory", inventory)
    monkeypatch.setattr(profiles, "command", command)
    monkeypatch.setattr(profiles, "prepare", prepare)
    monkeypatch.setattr(profiles, "wazuh_compose_overlay", overlay)
    monkeypatch.setattr(profiles, "check_config", lambda *_args: None)
    monkeypatch.setattr(profiles.subprocess, "run", lambda *_args, **_kwargs: SimpleNamespace(stdout=""))
    argv = ["agent_test_profiles.py", "external-end-to-end"]
    if check_only:
        argv.append("--check-only")
    with patch.object(sys, "argv", argv):
        if check_only:
            profiles.main()
        else:
            with pytest.raises(RuntimeError, match="synthetic hash failure"):
                profiles.main()

    assert removed == ["sha256:new-wazuh"]
    assert present == {foreign}
    assert list((tmp_path / ".test_runs" / "runs").iterdir()) == []


def test_failed_builder_removes_only_its_new_untagged_image(monkeypatch):
    before = {kind: [] for kind in (
        "containers", "networks", "volumes", "images", "builders", "default_cache"
    )}
    before["images"] = ["sha256:old <none>:<none>"]
    present = set(before["images"]) | {"sha256:buildkit <none>:<none>"}
    removed = []

    def inventory(_env):
        return {**before, "images": sorted(present)}

    def command(args, **_kwargs):
        if args[:3] == ["docker", "ps", "-a"] and "--filter" in args:
            return "abc buildx_buildkit_diploma_t21_test_builder0"
        if args[:2] == ["docker", "inspect"]:
            return "sha256:buildkit"
        if args[:3] == ["docker", "image", "rm"]:
            removed.append(args[3])
            present.remove("sha256:buildkit <none>:<none>")
        return ""

    monkeypatch.setattr(profiles, "inventory", inventory)
    monkeypatch.setattr(profiles, "command", command)
    images = profiles.builder_image_ids("diploma_t21_test_builder", {})
    # The builder container is gone before image deletion.
    monkeypatch.setattr(profiles, "command", lambda args, **kwargs: (
        "" if args[:3] == ["docker", "ps", "-a"] else command(args, **kwargs)
    ))
    profiles.remove_new_images(before, {}, "diploma_t21_test", "kafka-integration", images)
    profiles.compare_inventory(before, inventory({}), "diploma_t21_test")
    assert removed == ["sha256:buildkit"]
    assert present == set(before["images"])


@pytest.mark.parametrize("had_prior_tag", [True, False])
def test_buildkit_tag_replacement_restores_original_inventory(monkeypatch, had_prior_tag):
    original, created = "sha256:original-buildkit", "sha256:run-buildkit"
    old_entry = f"{original} {profiles.BUILDKIT_IMAGE if had_prior_tag else '<none>:<none>'}"
    before = {kind: [] for kind in (
        "containers", "networks", "volumes", "images", "builders", "default_cache"
    )}
    before["images"] = [old_entry]
    present = {f"{original} <none>:<none>" if had_prior_tag else old_entry,
               f"{created} {profiles.BUILDKIT_IMAGE}"}
    tagged, removed = [], []

    def inventory(_env):
        return {**before, "images": sorted(present)}

    def command(args, **_kwargs):
        if args == ["docker", "image", "tag", original, profiles.BUILDKIT_IMAGE]:
            assert had_prior_tag
            present.remove(f"{original} <none>:<none>")
            present.remove(f"{created} {profiles.BUILDKIT_IMAGE}")
            present.add(old_entry)
            present.add(f"{created} <none>:<none>")
            tagged.append(original)
            return ""
        if args == ["docker", "ps", "-a", "--filter", f"ancestor={created}", "--format", "{{.ID}}"]:
            return ""
        if args == ["docker", "image", "rm", created]:
            present.remove(f"{created} {'<none>:<none>' if had_prior_tag else profiles.BUILDKIT_IMAGE}")
            removed.append(created)
            return ""
        raise AssertionError(args)

    monkeypatch.setattr(profiles, "inventory", inventory)
    monkeypatch.setattr(profiles, "command", command)
    profiles.restore_buildkit_image_tag(before, {}, {created})
    profiles.remove_new_images(before, {}, "diploma_t61_test", "smoke-development", {created})
    profiles.compare_inventory(before, inventory({}), "diploma_t61_test")
    assert tagged == ([original] if had_prior_tag else [])
    assert removed == [created]
    assert present == {old_entry}


def test_buildkit_tag_replacement_refuses_unproven_image(monkeypatch):
    original, foreign = "sha256:original-buildkit", "sha256:foreign-buildkit"
    before = {"images": [f"{original} {profiles.BUILDKIT_IMAGE}"]}
    monkeypatch.setattr(profiles, "inventory", lambda _env: {
        "images": [f"{original} <none>:<none>", f"{foreign} {profiles.BUILDKIT_IMAGE}"]
    })
    monkeypatch.setattr(profiles, "command", lambda args, **_kwargs: pytest.fail(f"Must not mutate {args}"))
    with pytest.raises(RuntimeError, match="unclear ownership"):
        profiles.restore_buildkit_image_tag(before, {}, set())


def test_new_buildkit_tag_without_prior_image_requires_builder_ownership(monkeypatch):
    candidate = "sha256:unproven-buildkit"
    monkeypatch.setattr(profiles, "inventory", lambda _env: {
        "images": [f"{candidate} {profiles.BUILDKIT_IMAGE}"]
    })
    monkeypatch.setattr(profiles, "command", lambda args, **_kwargs: pytest.fail(f"Must not mutate {args}"))
    with pytest.raises(RuntimeError, match="unclear ownership"):
        profiles.remove_new_images({"images": []}, {}, "diploma_t61_test", "smoke-development")


def test_rebuilt_compose_image_without_tag_is_removed_only_by_exact_project_identity(monkeypatch):
    project = "diploma_t21_image_test"
    previous, candidate = "sha256:previous", "sha256:rebuilt"
    before = {"images": [previous + " user/preserved:latest"]}
    # A prior image can also lose its tag; its original ID remains protected.
    present = [previous + " <none>:<none>", candidate + " <none>:<none>"]
    calls = []

    def command(args, **_kwargs):
        calls.append(args)
        if args == ["docker", "image", "inspect", candidate]:
            return json.dumps([{"Id": candidate, "Config": {"Labels": {
                "com.docker.compose.project": project, "com.docker.compose.service": "detector-worker"}}}])
        if args == ["docker", "ps", "-a", "--filter", f"ancestor={candidate}", "--format", "{{.ID}}"]:
            return ""
        if args == ["docker", "image", "rm", candidate]:
            present.remove(candidate + " <none>:<none>")
            return ""
        raise AssertionError(args)

    monkeypatch.setattr(profiles, "inventory", lambda _env: {"images": list(present)})
    monkeypatch.setattr(profiles, "command", command)
    profiles.remove_new_images(before, {}, project, "smoke-development")
    assert present == [previous + " <none>:<none>"]
    assert calls == [
        ["docker", "image", "inspect", candidate],
        ["docker", "ps", "-a", "--filter", f"ancestor={candidate}", "--format", "{{.ID}}"],
        ["docker", "image", "rm", candidate],
    ]


@pytest.mark.parametrize("reason", ["foreign", "prefix", "missing", "null_labels", "null_config", "unknown", "wrong_id", "empty_project", "foreign_tag"])
def test_new_dangling_image_refuses_unproven_or_foreign_ownership(monkeypatch, reason):
    project, candidate = "diploma_t21_image_test", "sha256:candidate"
    labels = {"com.docker.compose.project": project}
    if reason in {"foreign", "prefix"}:
        labels["com.docker.compose.project"] = "foreign" if reason == "foreign" else project + "_other"
    elif reason == "missing":
        labels = {}
    elif reason == "null_labels":
        labels = None
    details = [{"Id": "sha256:another" if reason == "wrong_id" else candidate,
        "Config": None if reason == "null_config" else {"Labels": labels}}]
    if reason == "unknown":
        details = []
    if reason == "empty_project":
        project = ""
    calls = []

    def command(args, **_kwargs):
        calls.append(args)
        assert args == ["docker", "image", "inspect", candidate]
        return json.dumps(details)

    tag = "user/unrelated:latest" if reason == "foreign_tag" else "<none>:<none>"
    monkeypatch.setattr(profiles, "inventory", lambda _env: {"images": [candidate + " " + tag]})
    monkeypatch.setattr(profiles, "command", command)
    with pytest.raises(RuntimeError, match="unclear ownership"):
        profiles.remove_new_images({"images": []}, {}, project, "smoke-development")
    assert len(calls) == (0 if reason in {"empty_project", "foreign_tag"} else 1)


def test_owned_new_dangling_image_still_refuses_attached_container(monkeypatch):
    project, candidate = "diploma_t21_image_test", "sha256:attached"
    calls = []

    def command(args, **_kwargs):
        calls.append(args)
        if args == ["docker", "image", "inspect", candidate]:
            return json.dumps([{"Id": candidate, "Config": {"Labels": {"com.docker.compose.project": project}}}])
        assert args == ["docker", "ps", "-a", "--filter", f"ancestor={candidate}", "--format", "{{.ID}}"]
        return "attached-container"

    monkeypatch.setattr(profiles, "inventory", lambda _env: {"images": [candidate + " <none>:<none>"]})
    monkeypatch.setattr(profiles, "command", command)
    with pytest.raises(RuntimeError, match="still attached"):
        profiles.remove_new_images({"images": []}, {}, project, "smoke-development")
    assert len(calls) == 2


def test_host_kafka_metadata_waits_only_for_a_transient_published_listener(monkeypatch):
    calls = []
    ready = SimpleNamespace(cluster_id="isolated")

    class Client:
        def __init__(self, options):
            assert options == {"bootstrap.servers": "127.0.0.1:31073"}

        def list_topics(self, timeout):
            assert timeout == 15
            calls.append("read")
            if len(calls) == 1:
                raise KafkaException(KafkaError(KafkaError._TRANSPORT, "listener not ready"))
            return ready

    monkeypatch.setattr(profiles, "AdminClient", Client)
    monkeypatch.setattr(profiles.time, "sleep", lambda seconds: calls.append(("sleep", seconds)))
    assert profiles.host_kafka_metadata({"bootstrap.servers": "127.0.0.1:31073"}) is ready
    assert calls == ["read", ("sleep", 2), "read"]


def test_host_kafka_metadata_does_not_retry_authentication_failure(monkeypatch):
    calls = []

    class Client:
        def __init__(self, _options):
            calls.append("create")

        def list_topics(self, timeout):
            assert timeout == 15
            raise KafkaException(KafkaError(KafkaError._AUTHENTICATION, "denied"))

    monkeypatch.setattr(profiles, "AdminClient", Client)
    monkeypatch.setattr(profiles.time, "sleep", lambda _seconds: pytest.fail("must not retry"))
    with pytest.raises(KafkaException):
        profiles.host_kafka_metadata({"bootstrap.servers": "127.0.0.1:31073"})
    assert calls == ["create"]


@pytest.mark.parametrize("port_bindings", [{}, {"9094/tcp": [{"HostIp": "127.0.0.1", "HostPort": "31073"}]}])
def test_private_kafka_metadata_requires_no_host_port_and_same_api_cluster(monkeypatch, port_bindings):
    calls = []

    def command(args, **_kwargs):
        calls.append(args)
        if args == ["compose", "ps", "-q", "kafka"]:
            return "isolated-kafka"
        if args == ["docker", "inspect", "isolated-kafka"]:
            return json.dumps([{"HostConfig": {"PortBindings": port_bindings}}])
        if any(part.endswith("/kafka-cluster.sh") for part in args):
            return "Cluster ID: isolated-cluster"
        if args[:5] == ["compose", "exec", "-T", "api", "python"]:
            return "isolated-cluster"
        if any(part.endswith("/kafka-topics.sh") for part in args):
            return "__consumer_offsets\nlocal-topic"
        raise AssertionError(args)

    monkeypatch.setattr(profiles, "command", command)
    if port_bindings:
        with pytest.raises(RuntimeError, match="publishes a host port"):
            profiles.verify_private_kafka_metadata(["compose"], {})
        assert len(calls) == 2
    else:
        profiles.verify_private_kafka_metadata(["compose"], {})
        assert profiles.private_kafka_topics(["compose"], {}) == {"__consumer_offsets", "local-topic"}
        assert any("api" in call for call in calls)
