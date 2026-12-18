"""Regression checks for the installed Linux sample/work boundary, without Docker."""

import hashlib
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest

from scripts import managed_installed_journald_probe as probe


def test_full_profile_stages_only_the_package_manifest_and_stub_for_each_os(tmp_path, monkeypatch):
    root = tmp_path / "workspace"
    run = root / ".test_runs" / "runs" / "probe"
    run.mkdir(parents=True)
    scripts = root / "scripts"
    scripts.mkdir()
    (scripts / "managed_agent_package_systemctl_stub.sh").write_bytes(b"#!/bin/sh\r\n")
    monkeypatch.setattr(probe, "__file__", str(scripts / "managed_installed_journald_probe.py"))
    packages = root / "dist" / "managed-agent"
    packages.mkdir(parents=True)
    rpm = "diploma-managed-agent-0.1.11-1.x86_64.rpm"
    expected = {"ubuntu2404": "diploma-managed-agent_0.1.11+ubuntu2404_amd64.deb",
                "ubuntu2604": "diploma-managed-agent_0.1.11+ubuntu2604_amd64.deb",
                "debian13": "diploma-managed-agent_0.1.11+debian13_amd64.deb",
                "rocky95": rpm, "rocky103": rpm}
    checksums = {}
    for package in set(expected.values()):
        (packages / package).write_bytes(package.encode())
        checksums[package] = hashlib.sha256(package.encode()).hexdigest()
    manifest = "SHA256SUMS-0.1.11.txt"
    (packages / manifest).write_text(
        "".join(f"{digest}  {name}\n" for name, digest in checksums.items()), encoding="utf-8")
    observed = {}

    def installed(env, project, run_dir, target, package):
        assert run_dir == run and package.parent.parent == run
        assert {file.name for file in package.parent.iterdir()} == {
            expected[target], manifest, "systemctl"}
        assert (package.parent / "systemctl").read_bytes() == b"#!/bin/sh\n"
        assert target not in observed
        observed[target] = hashlib.sha256(package.read_bytes()).hexdigest()

    monkeypatch.setattr(probe, "_run_installed", installed)
    probe.run_installed_journald_probe({}, "project", run, "all")
    assert observed == {target: checksums[name] for target, name in expected.items()}


@pytest.mark.parametrize("target,install", [
    ("ubuntu2404", "dpkg -i"), ("ubuntu2604", "dpkg -i"), ("debian13", "dpkg -i"),
    ("rocky95", "rpm -ivh"), ("rocky103", "rpm -ivh"),
])
def test_installation_is_checked_before_enrollment(monkeypatch, target, install):
    order = []

    def run(*args, **kwargs):
        assert args[:5] == ("docker", "exec", "guest", "sh", "-ec")
        if "dependencies.log" in args[5]:
            assert "systemd-journal-remote" in args[5] and install not in args[5]
            assert kwargs["timeout"] == 1800
            order.append("dependencies")
            return
        assert install in args[5] and args[-1] == "/probe/packages/release"
        assert kwargs["timeout"] == 300
        order.append("install")

    def verify(env, name, actual):
        assert name == "guest" and actual == target
        order.append("verify")
        raise RuntimeError("installed version mismatch")

    monkeypatch.setattr(probe, "_run", run)
    monkeypatch.setattr(probe, "verify_installation", verify)
    with pytest.raises(RuntimeError, match="version mismatch"):
        probe._install({}, "guest", target, Path("release"))
    assert order == ["dependencies", "install", "verify"]


@pytest.mark.parametrize("kind", ["file", "glob", "journald"])
@pytest.mark.parametrize("change", ["none", "cursor", "kafka", "ecs", "sample"])
def test_sample_verifies_cursor_kafka_and_events_independently(monkeypatch, kind, change):
    agent, source, entry, run_id = (uuid4() for _ in range(4))
    logs = ["one", "two"] if kind == "glob" else ["one"]
    ends = {f"/test/{line}": 4 for line in logs} if kind != "journald" else None
    before = ("\n".join(f"{path}|{index}|4" for index, path in enumerate(ends, 1))
              if ends else "s=synthetic")
    cursor = Mock(side_effect=[before, before + "1" if change == "cursor" else before])
    ids = frozenset(uuid4() for _ in logs)
    source_before = ("work", {0: (0, len(logs))}, ids)
    source_after = ("work", {0: (0, len(logs) + int(change == "kafka"))},
                    frozenset(uuid4() for _ in logs) if change == "ecs" else ids)
    snapshot = Mock(side_effect=[{source: source_before}, {source: source_after}])
    session = Mock()
    session.get.return_value = SimpleNamespace(
        sample_ready=True, sample_run_id=run_id, source_id=source, state="active")
    session.scalars.return_value = [
        SimpleNamespace(ordinal=i, timestamp="time", log=line if change != "sample" else "other")
        for i, line in enumerate(logs)]
    database = SimpleNamespace(session_factory=lambda: nullcontext(session))
    service = Mock()
    service.sample.return_value = run_id
    monkeypatch.setattr(probe, "ManagedAgentService", lambda repo: service)
    monkeypatch.setattr(probe, "_cursor", cursor)
    monkeypatch.setattr(probe, "_work_snapshot", snapshot)

    def sample():
        return probe._sample(database, {}, "guest", agent, entry, kind, active=source,
                             expected=logs, tail_ends=ends)

    if change == "none":
        assert sample() == [(line, "time") for line in logs]
        assert cursor.call_count == snapshot.call_count == 2
    else:
        with pytest.raises(RuntimeError, match="probe changed|sample lost"):
            sample()
    service.sample.assert_called_once_with(entry)


def test_work_snapshot_includes_every_work_partition_and_not_the_probe_topic(monkeypatch):
    agent, source, event = uuid4(), uuid4(), uuid4()
    session = Mock()
    session.execute.return_value.all.return_value = [(source, "work")]
    session.scalars.return_value = [event]
    consumer = Mock()
    consumer.list_topics.return_value.topics = {
        "work": SimpleNamespace(error=None, partitions={0: None, 1: None, 2: None}),
        "sample": SimpleNamespace(error=None, partitions={0: None}),
    }
    consumer.get_watermark_offsets.side_effect = [(0, 0), (0, 1), (0, 0)]
    factory = Mock(return_value=consumer)
    monkeypatch.setattr(probe, "_consumer", factory)
    database = SimpleNamespace(session_factory=lambda: nullcontext(session))
    assert probe._work_snapshot(database, {}, agent) == {
        source: ("work", {0: (0, 0), 1: (0, 1), 2: (0, 0)}, frozenset({event}))}
    factory.assert_called_once_with({}, offsets_only=True)
    for i, request in enumerate(consumer.get_watermark_offsets.call_args_list):
        partition = request.args[0]
        assert partition.topic == "work" and partition.partition == i
        assert request.kwargs["cached"] is False
    consumer.close.assert_called_once()


def test_only_reading_records_opens_a_consumer_group(tmp_path, monkeypatch):
    password = tmp_path / "synthetic"
    password.write_text("test-only", encoding="utf-8")
    env = {"KAFKA_TEST_BOOTSTRAP_SERVERS": "localhost:12345",
           "KAFKA_TEST_SECURITY_PROTOCOL": "SASL_PLAINTEXT",
           "KAFKA_TEST_ADMIN_PASSWORD_FILE": str(password)}
    monkeypatch.setattr(probe, "Consumer", lambda options: options)
    snapshot = probe._consumer(env, offsets_only=True)
    reader = probe._consumer(env)
    assert snapshot["group.id"] == ""
    assert reader["group.id"].startswith("task62-journal-")
    for options in (snapshot, reader):
        assert not options["enable.auto.commit"]
        assert not options["allow.auto.create.topics"]
