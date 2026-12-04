"""Create a local test CA and Nginx certificate once for HTTPS agents."""

from __future__ import annotations

import argparse
import ipaddress
import os
import stat
from datetime import UTC, datetime, timedelta
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID


def _exclusive(path: Path, content: bytes) -> None:
    descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(content)


def prepare(root: Path, host: str) -> None:
    root.mkdir(exist_ok=True)
    paths = [root / name for name in (
        "agent_ca.pem", "agent_ca.key", "web_certificate.pem", "web_private_key.pem")]
    present = [path.exists() for path in paths]
    if any(present):
        if not all(present) or any(not stat.S_ISREG(path.lstat().st_mode)
                                   or not path.read_bytes().strip() for path in paths):
            raise ValueError("existing development TLS files are incomplete or invalid")
        certificate = x509.load_pem_x509_certificate(paths[2].read_bytes())
        names = certificate.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            valid = host in names.get_values_for_type(x509.DNSName)
        else:
            valid = address in names.get_values_for_type(x509.IPAddress)
        if not valid:
            raise ValueError("existing certificate does not cover the requested host")
        return
    now = datetime.now(UTC)
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Diploma development agent CA")])
    ca = (x509.CertificateBuilder().subject_name(ca_name).issuer_name(ca_name)
          .public_key(ca_key.public_key()).serial_number(x509.random_serial_number())
          .not_valid_before(now - timedelta(minutes=5)).not_valid_after(now + timedelta(days=365))
          .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
          .sign(ca_key, hashes.SHA256()))
    web_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    try:
        requested = x509.IPAddress(ipaddress.ip_address(host))
    except ValueError:
        if not host or any(char.isspace() for char in host):
            raise ValueError("host must be one DNS name or IP address") from None
        requested = x509.DNSName(host)
    san = [x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]
    if requested not in san:
        san.append(requested)
    web = (x509.CertificateBuilder()
           .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")]))
           .issuer_name(ca_name).public_key(web_key.public_key())
           .serial_number(x509.random_serial_number())
           .not_valid_before(now - timedelta(minutes=5)).not_valid_after(now + timedelta(days=90))
           .add_extension(x509.SubjectAlternativeName(san), critical=False)
           .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
           .sign(ca_key, hashes.SHA256()))
    key_format = {"encoding": serialization.Encoding.PEM,
                  "format": serialization.PrivateFormat.PKCS8,
                  "encryption_algorithm": serialization.NoEncryption()}
    _exclusive(paths[0], ca.public_bytes(serialization.Encoding.PEM))
    _exclusive(paths[1], ca_key.private_bytes(**key_format))
    _exclusive(paths[2], web.public_bytes(serialization.Encoding.PEM))
    _exclusive(paths[3], web_key.private_bytes(**key_format))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="localhost",
                        help="DNS name or IP address agents use to reach development Nginx")
    args = parser.parse_args()
    prepare(Path(__file__).resolve().parents[1] / ".dev", args.host)
    print("Development HTTPS certificate and public agent_ca.pem are ready in .dev")
