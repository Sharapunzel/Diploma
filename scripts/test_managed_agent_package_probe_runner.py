"""Regression checks for the final-package container probe boundary."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import agent_test_profiles as profiles
from scripts import managed_agent_package_probe_runner as runner

TARGETS = {
    "ubuntu2404": ("ubuntu 24.04 x86_64", "0.1.11+ubuntu2404 amd64"),
    "ubuntu2604": ("ubuntu 26.04 x86_64", "0.1.11+ubuntu2604 amd64"),
    "debian13": ("debian 13 x86_64", "0.1.11+debian13 amd64"),
    "rocky95": ("rocky 9.5 x86_64", "0.1.11-1 x86_64"),
    "rocky103": ("rocky 10.3 x86_64", "0.1.11-1 x86_64"),
}


def test_exact_final_deb_selected_with_old_package_present(tmp_path: Path):
    old = tmp_path / "diploma-managed-agent_0.1.10+ubuntu2404_amd64.deb"
    final = tmp_path / "diploma-managed-agent_0.1.11+ubuntu2404_amd64.deb"
    old.write_bytes(b"old")
    final.write_bytes(b"final")
    digest = hashlib.sha256(final.read_bytes()).hexdigest()
    (tmp_path / "SHA256SUMS-0.1.11.txt").write_text(
        f"{digest}  {final.name}\n", encoding="utf-8")

    assert runner.checked_package(tmp_path, "ubuntu2404") == final
    final.write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="SHA-256"):
        runner.checked_package(tmp_path, "ubuntu2404")


@pytest.mark.parametrize("target,name", [
    ("ubuntu2404", "diploma-managed-agent_0.1.11+ubuntu2404_amd64.deb"),
    ("ubuntu2604", "diploma-managed-agent_0.1.11+ubuntu2604_amd64.deb"),
    ("debian13", "diploma-managed-agent_0.1.11+debian13_amd64.deb"),
    ("rocky95", "diploma-managed-agent-0.1.11-1.x86_64.rpm"),
    ("rocky103", "diploma-managed-agent-0.1.11-1.x86_64.rpm"),
])
def test_staged_package_excludes_neighbor_file(tmp_path: Path, target: str,
                                               name: str):
    packages = tmp_path / "packages"
    packages.mkdir()
    final = packages / name
    final.write_bytes(b"final-test-package")
    (packages / "SHA256SUMS-0.1.11.txt").write_text(
        f"{hashlib.sha256(final.read_bytes()).hexdigest()}  {final.name}\n",
        encoding="utf-8")
    (packages / "unrelated-private-data").write_text("synthetic", encoding="utf-8")
    stage = tmp_path / "run" / "selected-package"
    result = runner.stage_probe_package(packages, target, stage)
    assert result == stage / final.name
    assert sorted(path.name for path in stage.iterdir()) == sorted(
        [final.name, "SHA256SUMS-0.1.11.txt"])
    assert not (stage / "unrelated-private-data").exists()


def test_old_release_cannot_substitute_for_final_rpm(tmp_path: Path):
    old = tmp_path / "diploma-managed-agent-0.1.6-1.x86_64.rpm"
    old.write_bytes(b"old")
    (tmp_path / "SHA256SUMS-0.1.6.txt").write_text(
        f"{hashlib.sha256(old.read_bytes()).hexdigest()}  {old.name}\n",
        encoding="utf-8")
    with pytest.raises(FileNotFoundError, match="0.1.11"):
        runner.checked_package(tmp_path, "rocky95")


def test_rpm_manifest_mismatch_is_rejected(tmp_path: Path):
    rpm = tmp_path / "diploma-managed-agent-0.1.11-1.x86_64.rpm"
    rpm.write_bytes(b"installed-rpm")
    (tmp_path / "SHA256SUMS-0.1.11.txt").write_text(
        f"{hashlib.sha256(b'other-rpm').hexdigest()}  {rpm.name}\n",
        encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256"):
        runner.checked_package(tmp_path, "rocky103")


def test_failed_dpkg_reports_stage_and_redacted_tail(monkeypatch):
    def fake_run(args, **_kwargs):
        if args[:2] == ["docker", "exec"] and "tail" in args:
            return SimpleNamespace(returncode=0, stdout="password=synthetic-secret admin=admin-secret\n",
                                   stderr="")
        return SimpleNamespace(returncode=1, stdout="", stderr="")

    monkeypatch.setattr(runner.subprocess, "run", fake_run)
    with pytest.raises(RuntimeError, match="dpkg install failed") as failure:
        runner.container_step({}, "probe", "dpkg install", "false",
                              "/probe/state/dpkg.log",
                              secrets_to_redact=("synthetic-secret", "admin-secret"))
    assert "[redacted]" in str(failure.value)
    assert "synthetic-secret" not in str(failure.value)
    assert "admin-secret" not in str(failure.value)


def test_new_target_image_is_removed_without_touching_existing_images(monkeypatch):
    old = "sha256:old ubuntu:24.04"
    new = "sha256:new ubuntu:26.04"
    rpm_base = "sha256:rpm rockylinux/rockylinux:9.5"
    images = [old, new, rpm_base]
    removed = []

    def fake_command(args, **_kwargs):
        if args[:3] == ["docker", "ps", "-a"]:
            return ""
        if args[:3] == ["docker", "image", "rm"]:
            removed.append(args[3])
            images[:] = [item for item in images if not item.startswith(args[3] + " ")]
            return ""
        raise AssertionError(args)

    monkeypatch.setattr(profiles, "inventory", lambda _env: {"images": images[:]})
    monkeypatch.setattr(profiles, "command", fake_command)
    profiles.remove_new_images({"images": [old]}, {}, "probe", "kafka-integration",
                               extra_allowed_tags=("ubuntu:26.04", "rockylinux/rockylinux:9.5"))
    assert removed == ["sha256:new", "sha256:rpm"]
    assert images == [old]


def test_target_image_cleanup_rejects_nearby_tag(monkeypatch):
    monkeypatch.setattr(profiles, "inventory", lambda _env: {
        "images": ["sha256:foreign ubuntu:26.04-custom"]})
    monkeypatch.setattr(profiles, "command", lambda *_args, **_kwargs: "")
    with pytest.raises(RuntimeError, match="unclear ownership"):
        profiles.remove_new_images({"images": []}, {}, "probe", "kafka-integration",
                                   extra_allowed_tags=("ubuntu:26.04",))


def test_staged_product_excludes_unrelated_sensitive_file(tmp_path: Path):
    project = tmp_path / "project"
    (project / "managed_agent").mkdir(parents=True)
    (project / "scripts").mkdir()
    (project / ".dev").mkdir()
    for module in runner.PROBE_MODULES:
        (project / "managed_agent" / f"{module}.py").write_text("", encoding="utf-8")
    (project / "managed_agent" / "runtime.py").write_text("# synthetic", encoding="utf-8")
    for name in runner.PROBE_SCRIPTS:
        (project / "scripts" / name).write_text("# synthetic", encoding="utf-8")
    (project / ".dev" / "unrelated-secret.local").write_text("sensitive", encoding="utf-8")
    stage = tmp_path / "run" / "managed-agent-package-input"
    stage.mkdir(parents=True)
    runner.stage_probe_product(project, stage)
    assert sorted(path.relative_to(stage).as_posix() for path in stage.rglob("*") if path.is_file()) == [
        *(f"managed_agent/{module}.py" for module in sorted(runner.PROBE_MODULES)),
        *(f"scripts/{name}" for name in sorted(runner.PROBE_SCRIPTS)),
    ]
    assert not (stage / ".dev" / "unrelated-secret.local").exists()
    assert not (stage / "managed_agent" / "runtime.py").exists()


def _installed(monkeypatch, target, *, os_name=None, package=None, binary="0.1.11",
               manifest="0.1.11", fluent="a" * 64, manifest_target=None):
    reported_os, reported_package = TARGETS[target]
    query = "rpm" if target.startswith("rocky") else "dpkg-query"
    description = {
        "ubuntu2404": "Ubuntu 24.04 LTS", "ubuntu2604": "Ubuntu 26.04 LTS",
        "debian13": "Debian 13",
    }.get(target, "Rocky Linux 9.5 and 10.3, x86_64")
    replies = {
        "sh": os_name or reported_os,
        query: "diploma-managed-agent " + (package or reported_package),
        "/opt/diploma-managed-agent/managed-agent":
            f"managed-agent {binary}; requires Fluent Bit 5.2.1",
        "cat": json.dumps({"agent_version": manifest, "target": manifest_target or description,
                           "fluent_bit_version": "5.2.1",
                           "fluent_bit_binary_sha256": "a" * 64}),
        "sha256sum": fluent + "  /opt/diploma-managed-agent/fluent-bit",
    }

    def invoke(args, _env, **_kwargs):
        assert args[:3] == ["docker", "exec", "guest"]
        if args[3] == runner.AGENT_BIN:
            assert args[4:] == ["version"]
        return replies.pop(args[3])

    monkeypatch.setattr(runner, "invoke", invoke)
    runner.verify_installation({}, "guest", target)
    assert not replies


@pytest.mark.parametrize("target", TARGETS)
def test_installed_os_package_and_binary_are_checked(monkeypatch, target):
    assert set(runner.DEFAULT_TARGETS) == set(TARGETS)
    _installed(monkeypatch, target)


@pytest.mark.parametrize("target,binary", [
    ("ubuntu2404", "0.1.10"), ("rocky103", "0.1.110"),
])
def test_matching_package_hash_is_not_proof_of_installed_version(
        tmp_path, monkeypatch, target, binary):
    name = ("diploma-managed-agent-0.1.11-1.x86_64.rpm" if target.startswith("rocky")
            else "diploma-managed-agent_0.1.11+ubuntu2404_amd64.deb")
    package = tmp_path / name
    package.write_bytes(b"fixture with wrong installed executable")
    (tmp_path / "SHA256SUMS-0.1.11.txt").write_text(
        f"{hashlib.sha256(package.read_bytes()).hexdigest()}  {name}\n", encoding="utf-8")
    assert runner.checked_package(tmp_path, target) == package
    with pytest.raises(RuntimeError, match="agent version mismatch"):
        _installed(monkeypatch, target, binary=binary)


@pytest.mark.parametrize("change", [
    {"os_name": "ubuntu 24.04 x86_64"}, {"os_name": "debian 13 aarch64"},
    {"package": "0.1.11+ubuntu2604 amd64"}, {"package": "0.1.10+debian13 amd64"},
    {"manifest": "0.1.10"}, {"fluent": "b" * 64}, {"manifest_target": "Debian 12"},
])
def test_installed_guest_must_match_target_and_manifest(monkeypatch, change):
    with pytest.raises(RuntimeError, match="mismatch"):
        _installed(monkeypatch, "debian13", **change)


@pytest.mark.parametrize("target", ["rocky95", "rocky103"])
def test_rpm_cannot_strip_the_pinned_fluent_bit_binary(monkeypatch, target):
    with pytest.raises(RuntimeError, match="Installed Fluent Bit manifest mismatch"):
        _installed(monkeypatch, target, fluent=hashlib.sha256(b"stripped").hexdigest())
