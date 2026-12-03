"""Recoverable local Secure Forward identity and early certificate renewal."""

from __future__ import annotations

import ipaddress
import re
import secrets
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from .state import private_directory, private_file

_GENERATION = re.compile(r"identity-[0-9a-f]{16}")
_FILES = ("ca.key", "receiver-ca.pem", "receiver.key", "receiver.pem", "shared.key")
_SERVER_RENEWAL = timedelta(days=30)
_CA_RENEWAL = timedelta(days=90)


def _key_bytes(key: rsa.RSAPrivateKey) -> bytes:
    return key.private_bytes(serialization.Encoding.PEM,
                             serialization.PrivateFormat.PKCS8,
                             serialization.NoEncryption())


def _make_ca(now: datetime) -> tuple[rsa.RSAPrivateKey, x509.Certificate]:
    key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME,
                                        "Managed agent local CA")])
    certificate = (x509.CertificateBuilder().subject_name(name).issuer_name(name)
                   .public_key(key.public_key()).serial_number(x509.random_serial_number())
                   .not_valid_before(now - timedelta(minutes=5))
                   .not_valid_after(now + timedelta(days=3650))
                   .add_extension(x509.BasicConstraints(ca=True, path_length=0),
                                  critical=True)
                   .add_extension(x509.KeyUsage(
                       digital_signature=False, content_commitment=False,
                       key_encipherment=False, data_encipherment=False,
                       key_agreement=False, key_cert_sign=True, crl_sign=True,
                       encipher_only=False, decipher_only=False), critical=True)
                   .add_extension(x509.SubjectKeyIdentifier.from_public_key(
                       key.public_key()), critical=False)
                   .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(
                       key.public_key()), critical=False)
                   .sign(key, hashes.SHA256()))
    return key, certificate


def _make_server(now: datetime, ca_key: rsa.RSAPrivateKey,
                 ca_cert: x509.Certificate) -> tuple[rsa.RSAPrivateKey, x509.Certificate]:
    key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    certificate = (x509.CertificateBuilder().subject_name(name)
                   .issuer_name(ca_cert.subject).public_key(key.public_key())
                   .serial_number(x509.random_serial_number())
                   .not_valid_before(now - timedelta(minutes=5))
                   .not_valid_after(now + timedelta(days=825))
                   .add_extension(x509.SubjectAlternativeName([
                       x509.DNSName("localhost"),
                       x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]),
                       critical=False)
                   .add_extension(x509.ExtendedKeyUsage([
                       ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
                   .add_extension(x509.KeyUsage(
                       digital_signature=True, content_commitment=False,
                       key_encipherment=True, data_encipherment=False,
                       key_agreement=False, key_cert_sign=False, crl_sign=False,
                       encipher_only=False, decipher_only=False), critical=True)
                   .add_extension(x509.SubjectKeyIdentifier.from_public_key(
                       key.public_key()), critical=False)
                   .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(
                       ca_key.public_key()), critical=False)
                   .sign(ca_key, hashes.SHA256()))
    return key, certificate


def _validate(generation: Path) -> tuple[x509.Certificate, x509.Certificate, str]:
    if generation.is_symlink() or not generation.is_dir() or any(
            not (generation / name).is_file() or (generation / name).is_symlink()
            for name in _FILES):
        raise ValueError("incomplete local receiver identity")
    ca_key = serialization.load_pem_private_key(
        (generation / "ca.key").read_bytes(), password=None)
    server_key = serialization.load_pem_private_key(
        (generation / "receiver.key").read_bytes(), password=None)
    ca = x509.load_pem_x509_certificate((generation / "receiver-ca.pem").read_bytes())
    server = x509.load_pem_x509_certificate((generation / "receiver.pem").read_bytes())
    if not isinstance(ca_key, rsa.RSAPrivateKey) or not isinstance(
            server_key, rsa.RSAPrivateKey):
        raise TypeError("invalid local receiver key")
    if (ca_key.public_key().public_numbers() != ca.public_key().public_numbers()
            or server_key.public_key().public_numbers() !=
            server.public_key().public_numbers()):
        raise ValueError("local receiver key mismatch")
    ca.public_key().verify(ca.signature, ca.tbs_certificate_bytes,
                           padding.PKCS1v15(), ca.signature_hash_algorithm)
    ca.public_key().verify(server.signature, server.tbs_certificate_bytes,
                           padding.PKCS1v15(), server.signature_hash_algorithm)
    now = datetime.now(UTC)
    if (not ca.not_valid_before_utc <= now < ca.not_valid_after_utc
            or not server.not_valid_before_utc <= now < server.not_valid_after_utc
            or server.issuer != ca.subject):
        raise ValueError("local receiver certificate is not valid")
    san = server.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    if ("localhost" not in san.get_values_for_type(x509.DNSName)
            or ipaddress.ip_address("127.0.0.1") not in san.get_values_for_type(
                x509.IPAddress)):
        raise ValueError("local receiver certificate name mismatch")
    key = (generation / "shared.key").read_text(encoding="ascii").strip()
    if not re.fullmatch(r"[0-9a-f]{64}", key):
        raise ValueError("invalid local Forward key")
    return ca, server, key


def _new_generation(directory: Path, *, ca_key: rsa.RSAPrivateKey | None = None,
                    ca_cert: x509.Certificate | None = None,
                    shared_key: str | None = None) -> Path:
    now = datetime.now(UTC)
    if ca_key is None or ca_cert is None:
        ca_key, ca_cert = _make_ca(now)
    server_key, server_cert = _make_server(now, ca_key, ca_cert)
    name = "identity-" + secrets.token_hex(8)
    generation = directory / name
    private_directory(generation)
    private_file(generation / "ca.key", _key_bytes(ca_key))
    private_file(generation / "receiver-ca.pem",
                 ca_cert.public_bytes(serialization.Encoding.PEM))
    private_file(generation / "receiver.key", _key_bytes(server_key))
    private_file(generation / "receiver.pem",
                 server_cert.public_bytes(serialization.Encoding.PEM))
    private_file(generation / "shared.key",
                 (shared_key or secrets.token_hex(32)).encode("ascii"))
    _validate(generation)
    private_file(directory / "current", name.encode("ascii"))
    return generation


def identity_generation(directory: Path) -> str | None:
    pointer = directory / "current"
    if not pointer.is_file() or pointer.is_symlink():
        return None
    name = pointer.read_text(encoding="ascii").strip()
    if not _GENERATION.fullmatch(name):
        raise ValueError("invalid local identity pointer")
    return name


def _has_strict_extensions(ca: x509.Certificate,
                           server: x509.Certificate) -> bool:
    try:
        ca_subject = ca.extensions.get_extension_for_class(
            x509.SubjectKeyIdentifier).value.digest
        ca_authority = ca.extensions.get_extension_for_class(
            x509.AuthorityKeyIdentifier).value.key_identifier
        server_authority = server.extensions.get_extension_for_class(
            x509.AuthorityKeyIdentifier).value.key_identifier
        server.extensions.get_extension_for_class(x509.SubjectKeyIdentifier)
        ca_usage = ca.extensions.get_extension_for_class(x509.KeyUsage).value
        server_usage = server.extensions.get_extension_for_class(x509.KeyUsage).value
    except x509.ExtensionNotFound:
        return False
    return (ca_subject == ca_authority == server_authority and
            ca_usage.key_cert_sign and
            (server_usage.digital_signature or server_usage.key_encipherment))


def local_identity_expiring(directory: Path) -> bool:
    name = identity_generation(directory)
    if name is None:
        return True
    ca, server, _ = _validate(directory / name)
    now = datetime.now(UTC)
    return (not _has_strict_extensions(ca, server) or
            ca.not_valid_after_utc - now <= _CA_RENEWAL or
            server.not_valid_after_utc - now <= _SERVER_RENEWAL)


def ensure_local_identity(directory: Path, fluent_ca: Path) -> str:
    """Publish complete generations; repair interrupted materialization."""
    private_directory(directory)
    name = identity_generation(directory)
    generation = directory / name if name else None
    try:
        ca, server, shared = _validate(generation) if generation else (None, None, None)
    except (OSError, ValueError, TypeError):
        generation = None
        ca = server = shared = None
    now = datetime.now(UTC)
    if generation is None or ca is None or server is None or shared is None:
        generation = _new_generation(directory)
    elif (not _has_strict_extensions(ca, server) or
          ca.not_valid_after_utc - now <= _CA_RENEWAL):
        generation = _new_generation(directory, shared_key=shared)
    elif server.not_valid_after_utc - now <= _SERVER_RENEWAL:
        ca_key = serialization.load_pem_private_key(
            (generation / "ca.key").read_bytes(), password=None)
        generation = _new_generation(directory, ca_key=ca_key,
                                     ca_cert=ca, shared_key=shared)
    _, _, shared = _validate(generation)
    for filename in ("receiver.key", "receiver.pem", "receiver-ca.pem", "shared.key"):
        private_file(directory / filename, (generation / filename).read_bytes())
    private_directory(fluent_ca.parent)
    private_file(fluent_ca, (generation / "receiver-ca.pem").read_bytes())
    for stale in directory.glob("identity-*"):
        if stale != generation and stale.is_dir() and not stale.is_symlink():
            shutil.rmtree(stale)
    return shared
