"""Build one Rocky Linux RPM containing the pinned Fluent Bit binary."""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import subprocess
from pathlib import Path

ORIGIN_IMAGE = (
    "fluent/fluent-bit:5.2.1@sha256:"
    "8db4e4fc1009fd6dabac7e6a3366ad006ca0c3a140ea938db79044d52964943d"
)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def build(agent: Path, fluent: Path, libraries: Path, output: Path,
          packaging: Path, *, rpm_version: str = "0.1.10") -> None:
    if rpm_version not in {"0.1.1", "0.1.2", "0.1.3", "0.1.4", "0.1.5", "0.1.6", "0.1.7", "0.1.8", "0.1.9", "0.1.10"}:
        raise ValueError("unsupported RPM version")
    top = Path("/build/rpmbuild")
    payload = top / "SOURCES" / "payload"
    product = payload / "opt" / "diploma-managed-agent"
    product.mkdir(parents=True)
    shutil.copy2(agent, product / "managed-agent")
    shutil.copy2(fluent, product / "fluent-bit")
    shutil.copytree(libraries, product / "fluent-libs", symlinks=True)
    wrapper = product / "fluent-bit-wrapper"
    wrapper.write_bytes((packaging / "fluent-bit-wrapper").read_bytes().replace(b"\r\n", b"\n"))
    wrapper.chmod(0o755)
    (product / "BUILD-MANIFEST.json").write_text(json.dumps({
        "agent_version": rpm_version,
        "fluent_bit_version": "5.2.1",
        "fluent_bit_commit": "d83ce705c6abae6526dfdeecbc736aa199eda339",
        "fluent_bit_origin": ORIGIN_IMAGE,
        "fluent_bit_binary_sha256": sha256(product / "fluent-bit"),
        "target": "Rocky Linux 9.5 and 10.3, x86_64",
    }, indent=2) + "\n")
    unit = payload / "usr" / "lib" / "systemd" / "system"
    unit.mkdir(parents=True)
    (unit / "diploma-managed-agent.service").write_bytes(
        (packaging / "diploma-managed-agent.service").read_bytes().replace(b"\r\n", b"\n"))
    spec = top / "SPECS" / "diploma-managed-agent.spec"
    spec.parent.mkdir(parents=True)
    spec.write_text("""Name: diploma-managed-agent
Version: 0.1.2
Release: 1
Summary: Managed Fluent Bit 5.2.1 log agent
License: Proprietary
BuildArch: x86_64
Requires: glibc >= 2.34
Requires: systemd
AutoReqProv: no

%description
Local Forward receiver, control service and bundled Fluent Bit 5.2.1.

%prep

%build

%install
mkdir -p %{buildroot}
cp -a %{_topdir}/SOURCES/payload/. %{buildroot}/

%post
if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ] &&
        systemctl is-active --quiet diploma-managed-agent.service; then
    systemctl stop diploma-managed-agent.service || exit 1
fi
/opt/diploma-managed-agent/managed-agent secure-linux-state || exit 1
install -d -m 0700 -o root -g root /var/lib/diploma-managed-agent || exit 1
install -d -m 0700 -o root -g root /var/lib/diploma-managed-agent/fluent || exit 1
install -d -m 0700 -o root -g root /var/lib/diploma-managed-agent/tmp || exit 1
if command -v systemctl >/dev/null 2>&1; then
    systemctl enable diploma-managed-agent.service >/dev/null || exit 1
    if [ -d /run/systemd/system ]; then
        systemctl daemon-reload || exit 1
        systemctl restart diploma-managed-agent.service || exit 1
    fi
fi

%preun
if [ "$1" -eq 0 ]; then
    systemctl stop diploma-managed-agent.service >/dev/null 2>&1 || :
    systemctl disable diploma-managed-agent.service >/dev/null 2>&1 || :
fi

%postun
systemctl daemon-reload >/dev/null 2>&1 || :

%files
/opt/diploma-managed-agent
/usr/lib/systemd/system/diploma-managed-agent.service
""".replace("Version: 0.1.2\n", f"Version: {rpm_version}\n", 1))
    subprocess.run(["rpmbuild", "-bb", "--define", f"_topdir {top}", str(spec)], check=True)
    built = top / "RPMS" / "x86_64" / f"diploma-managed-agent-{rpm_version}-1.x86_64.rpm"
    output.mkdir(parents=True, exist_ok=True)
    destination = output / built.name
    shutil.copy2(built, destination)
    print(json.dumps({"file": str(destination), "bytes": destination.stat().st_size,
                      "sha256": sha256(destination),
                      "fluent_binary_sha256": sha256(product / "fluent-bit")}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("agent", type=Path)
    parser.add_argument("fluent", type=Path)
    parser.add_argument("libraries", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--rpm-version", default="0.1.10")
    args = parser.parse_args()
    build(args.agent, args.fluent, args.libraries, args.output,
          Path(__file__).resolve().parent, rpm_version=args.rpm_version)
