"""Exercise recoverable local TLS identity creation and early renewal."""

from __future__ import annotations

import argparse
import shutil
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from managed_agent.identity import (
    ensure_local_identity,
    identity_generation,
    local_identity_expiring,
)


def run(run_root: Path) -> None:
    project = Path(__file__).resolve().parent.parent
    run_root = run_root.resolve(strict=True)
    if not run_root.is_relative_to(project / ".test_runs" / "runs"):
        raise ValueError("identity probe requires isolated run directory")
    root = run_root / ("identity-" + uuid4().hex)
    root.mkdir()
    try:
        receiver = root / "receiver"
        ca_path = root / "fluent" / "receiver-ca.pem"
        shared = ensure_local_identity(receiver, ca_path)
        first = identity_generation(receiver)
        assert first is not None
        assert ensure_local_identity(receiver, ca_path) == shared
        assert identity_generation(receiver) == first
        (receiver / "receiver.pem").unlink()
        ca_path.unlink()
        assert ensure_local_identity(receiver, ca_path) == shared
        assert identity_generation(receiver) == first
        assert (receiver / "receiver.pem").read_bytes() == (
            receiver / first / "receiver.pem").read_bytes()
        partial = receiver / "identity-deadbeefdeadbeef"
        partial.mkdir()
        (partial / "receiver.key").write_bytes(b"incomplete")
        assert ensure_local_identity(receiver, ca_path) == shared
        assert not partial.exists()
        active = receiver / first
        ca_key = serialization.load_pem_private_key(
            (active / "ca.key").read_bytes(), password=None)
        ca = x509.load_pem_x509_certificate((active / "receiver-ca.pem").read_bytes())
        server = x509.load_pem_x509_certificate((active / "receiver.pem").read_bytes())
        ca_subject = ca.extensions.get_extension_for_class(x509.SubjectKeyIdentifier)
        ca_authority = ca.extensions.get_extension_for_class(x509.AuthorityKeyIdentifier)
        server_authority = server.extensions.get_extension_for_class(
            x509.AuthorityKeyIdentifier)
        assert ca_subject.value.digest == ca_authority.value.key_identifier
        assert ca_subject.value.digest == server_authority.value.key_identifier
        assert ca.extensions.get_extension_for_class(x509.KeyUsage).value.key_cert_sign
        assert server.extensions.get_extension_for_class(
            x509.KeyUsage).value.digital_signature
        now = datetime.now(UTC)
        near = (x509.CertificateBuilder().subject_name(server.subject)
                .issuer_name(ca.subject).public_key(server.public_key())
                .serial_number(x509.random_serial_number())
                .not_valid_before(now - timedelta(minutes=5))
                .not_valid_after(now + timedelta(days=1)))
        for extension in server.extensions:
            near = near.add_extension(extension.value, critical=extension.critical)
        (active / "receiver.pem").write_bytes(
            near.sign(ca_key, hashes.SHA256()).public_bytes(serialization.Encoding.PEM))
        assert ensure_local_identity(receiver, ca_path) == shared
        renewed = identity_generation(receiver)
        assert renewed is not None and renewed != first
        assert (receiver / renewed / "receiver-ca.pem").read_bytes() == ca_path.read_bytes()
        assert not active.exists()
        (receiver / renewed / "receiver.pem").write_bytes(b"invalid")
        recovered = ensure_local_identity(receiver, ca_path)
        assert len(recovered) == 64
        assert identity_generation(receiver) not in {first, renewed}
        legacy = root / "legacy"
        legacy_ca = root / "legacy-fluent" / "receiver-ca.pem"
        legacy_key = ensure_local_identity(legacy, legacy_ca)
        legacy_name = identity_generation(legacy)
        assert legacy_name is not None
        old = legacy / legacy_name
        old_ca_key = serialization.load_pem_private_key(
            (old / "ca.key").read_bytes(), password=None)
        old_ca = x509.load_pem_x509_certificate((old / "receiver-ca.pem").read_bytes())
        old_server = x509.load_pem_x509_certificate((old / "receiver.pem").read_bytes())
        for certificate, filename in ((old_ca, "receiver-ca.pem"),
                                      (old_server, "receiver.pem")):
            builder = (x509.CertificateBuilder().subject_name(certificate.subject)
                       .issuer_name(certificate.issuer)
                       .public_key(certificate.public_key())
                       .serial_number(x509.random_serial_number())
                       .not_valid_before(now - timedelta(minutes=5))
                       .not_valid_after(now + timedelta(days=365)))
            for extension in certificate.extensions:
                if isinstance(extension.value, (x509.SubjectKeyIdentifier,
                                                x509.AuthorityKeyIdentifier)):
                    continue
                builder = builder.add_extension(extension.value,
                                                critical=extension.critical)
            (old / filename).write_bytes(builder.sign(
                old_ca_key, hashes.SHA256()).public_bytes(serialization.Encoding.PEM))
        assert local_identity_expiring(legacy)
        assert ensure_local_identity(legacy, legacy_ca) == legacy_key
        assert identity_generation(legacy) != legacy_name
        assert not local_identity_expiring(legacy)
        print("Local identity: interrupted copy repaired, partial generation discarded, "
              "near-expiry renewed with stable CA/key, invalid active rejected, "
              "legacy certificate extensions renewed with stable shared key")
    finally:
        shutil.rmtree(root)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", type=Path, required=True)
    run(parser.parse_args().run)
