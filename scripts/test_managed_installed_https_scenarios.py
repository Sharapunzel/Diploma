"""Address and verified package selection for the installed agent API check."""

import hashlib
from unittest.mock import Mock

import pytest

from managed_agent import __version__ as agent_version
from scripts import managed_installed_https_scenarios as smoke
from scripts.managed_installed_https_scenarios import _https_origin


@pytest.mark.parametrize("merged_path, expected", [(True, agent_version), (False, "0.1.8")])
def test_installed_https_uses_exact_release_and_manifest(tmp_path, monkeypatch, merged_path, expected):
    monkeypatch.setattr(smoke, "ROOT", tmp_path)
    packages = tmp_path / "dist" / "managed-agent"
    packages.mkdir(parents=True)
    (tmp_path / "scripts").mkdir()
    (tmp_path / "scripts" / "managed_agent_package_systemctl_stub.sh").write_bytes(b"stub")
    name = f"diploma-managed-agent_{expected}+ubuntu2404_amd64.deb"
    package = packages / name
    package.write_bytes(b"synthetic DEB")
    digest = hashlib.sha256(package.read_bytes()).hexdigest()
    (packages / f"SHA256SUMS-{expected}.txt").write_text(f"{digest}  {name}\n", encoding="utf-8")

    staged, release = smoke._https_package(tmp_path, merged_path=merged_path)
    assert release == expected
    assert (staged / name).read_bytes() == package.read_bytes()
    run = Mock(side_effect=["", f"managed-agent {expected}; requires Fluent Bit 5.2.1"])
    monkeypatch.setattr(smoke, "_run", run)
    smoke._install_agent("guest", release)
    assert run.call_args_list[0].args[-1] == f"/probe/packages/{name}"
    assert run.call_args_list[1].args[-2:] == ("/opt/diploma-managed-agent/managed-agent", "version")

    package.write_bytes(b"changed")
    with pytest.raises(RuntimeError, match="manifest mismatch"):
        smoke._https_package(tmp_path, merged_path=merged_path)


def test_installed_https_rejects_version_with_same_prefix(monkeypatch):
    run = Mock(side_effect=["", f"managed-agent {agent_version}0; requires Fluent Bit 5.2.1"])
    monkeypatch.setattr(smoke, "_run", run)
    with pytest.raises(RuntimeError, match="version mismatch"):
        smoke._install_agent("guest", agent_version)


def test_installed_api_origin_for_development() -> None:
    assert _https_origin({"DEV_HTTPS_BIND": "127.0.0.1:18443:8443"}) == (
        "https://localhost:18443"
    )


def test_installed_api_origin_for_production() -> None:
    assert _https_origin({
        "HTTPS_BIND": "127.0.0.1:19443:443",
        "PUBLIC_ORIGIN": "https://localhost:19443",
    }) == "https://localhost:19443"


def test_installed_api_origin_rejects_plain_http() -> None:
    with pytest.raises(ValueError, match="HTTPS origin"):
        _https_origin({
            "HTTPS_BIND": "127.0.0.1:19443:443",
            "PUBLIC_ORIGIN": "http://localhost:19443",
        })
