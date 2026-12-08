"""Local setup and Linux state-upgrade regressions for TASK-58."""

from __future__ import annotations

import os
import ssl
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from managed_agent.setup import SetupError, prepare_trust


def _ca_pem() -> bytes:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "synthetic setup CA")])
    now = datetime.now(UTC)
    return (x509.CertificateBuilder().subject_name(name).issuer_name(name)
            .public_key(key.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(minutes=1))
            .not_valid_after(now + timedelta(days=1))
            .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
            .sign(key, hashes.SHA256()).public_bytes(serialization.Encoding.PEM))


def test_ca_is_copied_to_private_state_without_changing_original(tmp_path: Path):
    state = tmp_path / "agent"
    state.mkdir()
    original = tmp_path / "trusted-ca.pem"
    data = _ca_pem()
    original.write_bytes(data)

    first = prepare_trust(state, original)
    assert first is not None and first.parent == state
    assert first.read_bytes() == data
    assert prepare_trust(state, original) == first
    original.write_bytes(_ca_pem())
    second = prepare_trust(state, original)
    assert second != first
    assert first.read_bytes() == data
    if os.name != "nt":
        assert first.stat().st_mode & 0o077 == 0


def test_ca_rejects_bad_pem_without_creating_trust_copy(tmp_path: Path):
    state = tmp_path / "agent"
    state.mkdir()
    invalid = tmp_path / "invalid.pem"
    invalid.write_text("not a certificate", encoding="ascii")
    with pytest.raises(SetupError, match="CA PEM"):
        prepare_trust(state, invalid)
    assert list(state.iterdir()) == []


def test_tls_context_checks_hostname_and_chain_for_system_or_file_ca(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    from managed_agent import control

    ca = tmp_path / "trusted-ca.pem"
    ca.write_bytes(_ca_pem())
    seen: list[dict] = []
    original_context = control.ssl.create_default_context
    origins: list[str | None] = []

    def context(*args, **kwargs):
        origins.append(kwargs.get("cafile"))
        return original_context(*args, **kwargs)

    def client(**kwargs):
        seen.append(kwargs)
        return kwargs

    monkeypatch.setattr(control.ssl, "create_default_context", context)
    monkeypatch.setattr(control.httpx, "Client", client)
    control._client("https://example.test", None)
    control._client("https://example.test", ca)

    assert origins == [None, str(ca)]
    assert len(seen) == 2
    for kwargs in seen:
        trust = kwargs["verify"]
        assert isinstance(trust, ssl.SSLContext)
        assert trust.check_hostname is True
        assert trust.verify_mode == ssl.CERT_REQUIRED
        assert kwargs["trust_env"] is False


def test_cli_rejects_separate_child_identity_before_state_creation(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    from managed_agent.__main__ import main

    state = tmp_path / "agent"
    monkeypatch.setattr(sys, "argv", ["managed-agent", "--state-dir", str(state),
                                      "run", "--fluent-bin", str(tmp_path / "fluent-bit"),
                                      "--fluent-user", "diploma-fluent"])
    with pytest.raises(SystemExit) as result:
        main()
    assert result.value.code == 2
    assert not state.exists()


def test_setup_eof_is_actionable_before_state_creation(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    import builtins

    from managed_agent.setup import run_setup

    class InteractiveInput:
        def isatty(self) -> bool:
            return True

    def interrupted(_prompt: str) -> str:
        raise EOFError

    state = tmp_path / "agent"
    monkeypatch.setattr(sys, "stdin", InteractiveInput())
    monkeypatch.setattr(builtins, "input", interrupted)
    with pytest.raises(SetupError, match="managed-agent setup"):
        run_setup(state)
    assert not state.exists()


def test_setup_invalid_https_port_is_actionable_before_state_creation(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    import builtins

    from managed_agent.setup import run_setup

    class InteractiveInput:
        def isatty(self) -> bool:
            return True

    state = tmp_path / "agent"
    monkeypatch.setattr(sys, "stdin", InteractiveInput())
    monkeypatch.setattr(builtins, "input", lambda _prompt: "https://example.test:bad")
    with pytest.raises(SetupError, match="HTTPS-адрес"):
        run_setup(state)
    assert not state.exists()


@pytest.mark.skipif(os.name == "nt" or not hasattr(os, "geteuid") or
                    (hasattr(os, "geteuid") and os.geteuid() != 0),
                    reason="requires Linux root in isolated package test")
def test_legacy_state_migration_keeps_queue_and_cursor(tmp_path: Path):
    from managed_agent.linux_security import secure_state_root

    state = tmp_path / "agent"
    source = state / "fluent" / "source" / "storage"
    source.mkdir(parents=True)
    queue = source / "chunk.log"
    cursor = source.parent / "cursor.db"
    queue.write_bytes(b"delivery_id=synthetic-id")
    cursor.write_bytes(b"cursor=17")
    for path in (source, queue, cursor):
        os.chown(path, 65534, 65534)
    source.chmod(0o700)
    queue.chmod(0o600)
    cursor.chmod(0o600)

    secure_state_root(state)

    assert queue.read_bytes() == b"delivery_id=synthetic-id"
    assert cursor.read_bytes() == b"cursor=17"
    assert queue.stat().st_uid == cursor.stat().st_uid == 0
    assert source.stat().st_mode & 0o777 == 0o700
    assert queue.stat().st_mode & 0o777 == 0o600


@pytest.mark.skipif(os.name == "nt" or not hasattr(os, "geteuid") or
                    (hasattr(os, "geteuid") and os.geteuid() != 0),
                    reason="requires Linux root in isolated package test")
def test_legacy_state_migration_rejects_symlink(tmp_path: Path):
    from managed_agent.linux_security import secure_state_root

    state = tmp_path / "agent"
    state.mkdir()
    external = tmp_path / "external"
    external.write_bytes(b"must-not-change")
    (state / "link").symlink_to(external)
    with pytest.raises(OSError):
        secure_state_root(state)
    assert external.read_bytes() == b"must-not-change"
