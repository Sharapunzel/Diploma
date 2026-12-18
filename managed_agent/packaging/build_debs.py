"""Create one self-contained .deb per validated Linux target."""

from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import sys
from pathlib import Path

ORIGIN_IMAGE = "fluent/fluent-bit:5.2.1@sha256:8db4e4fc1009fd6dabac7e6a3366ad006ca0c3a140ea938db79044d52964943d"
VERSION = "0.1.11"
TARGETS = {"ubuntu2404": "Ubuntu 24.04 LTS", "ubuntu2604": "Ubuntu 26.04 LTS",
           "debian13": "Debian 13"}


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def install_script(source: Path, destination: Path) -> None:
    destination.write_bytes(source.read_bytes().replace(b"\r\n", b"\n"))
    destination.chmod(0o755)


def build(agent: Path, fluent: Path, libraries: Path, output: Path,
          packaging: Path) -> None:
    output.mkdir(parents=True, exist_ok=True)
    for target, description in TARGETS.items():
        stage = output / f"stage-{target}"
        product = stage / "opt" / "diploma-managed-agent"
        product.mkdir(parents=True)
        shutil.copy2(agent, product / "managed-agent")
        shutil.copy2(fluent, product / "fluent-bit")
        shutil.copytree(libraries, product / "fluent-libs", symlinks=True)
        install_script(packaging / "fluent-bit-wrapper", product / "fluent-bit-wrapper")
        manifest = {"agent_version": VERSION, "fluent_bit_version": "5.2.1",
                    "fluent_bit_commit": "d83ce705c6abae6526dfdeecbc736aa199eda339",
                    "fluent_bit_origin": ORIGIN_IMAGE,
                    "fluent_bit_binary_sha256": sha256(product / "fluent-bit"),
                    "target": description}
        (product / "BUILD-MANIFEST.json").write_text(json.dumps(manifest, indent=2) + "\n")
        unit = stage / "lib" / "systemd" / "system"
        unit.mkdir(parents=True)
        (unit / "diploma-managed-agent.service").write_bytes(
            (packaging / "diploma-managed-agent.service").read_bytes().replace(b"\r\n", b"\n"))
        control = stage / "DEBIAN"
        control.mkdir()
        (control / "control").write_text(
            "Package: diploma-managed-agent\n"
            f"Version: {VERSION}+{target}\n"
            "Section: admin\nPriority: optional\nArchitecture: amd64\n"
            "Maintainer: Diploma project <local@invalid>\n"
            "Depends: libc6 (>= 2.39), systemd\n"
            f"Description: Managed Fluent Bit 5.2.1 log agent for {description}\n"
            " Local Forward receiver, HTTPS delivery and bundled Fluent Bit.\n")
        for script in ("postinst", "prerm", "postrm"):
            install_script(packaging / script, control / script)
        package = output / f"diploma-managed-agent_{VERSION}+{target}_amd64.deb"
        subprocess.run(["dpkg-deb", "--build", "--root-owner-group", str(stage),
                        str(package)], check=True)
        print(json.dumps({"target": target, "file": str(package),
                          "bytes": package.stat().st_size,
                          "sha256": sha256(package),
                          "fluent_binary_sha256": manifest["fluent_bit_binary_sha256"]}),
              flush=True)
        shutil.rmtree(stage)


if __name__ == "__main__":
    if len(sys.argv) != 5:
        raise SystemExit("usage: build_debs.py AGENT FLUENT LIBRARIES OUTPUT")
    build(*(Path(arg) for arg in sys.argv[1:]), Path(__file__).resolve().parent)
