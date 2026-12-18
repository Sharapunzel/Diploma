"""Verify the UI download catalog against the current packaged release."""

from __future__ import annotations

import hashlib
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from managed_agent import __version__ as AGENT_VERSION

CATALOG = ROOT / "frontend" / "src" / "features" / "agents" / "managedPackages.ts"
PACKAGES = ROOT / "dist" / "managed-agent"


def _catalog_entries(catalog: str) -> dict[str, str]:
    rpm = f"diploma-managed-agent-{AGENT_VERSION}-1.x86_64.rpm"
    expected = {
        target: f"diploma-managed-agent_{AGENT_VERSION}+{target}_amd64.deb"
        for target in ("ubuntu2404", "ubuntu2604", "debian13")
    }
    expected.update(rocky=rpm, rocky103=rpm,
                    windows=f"diploma-managed-agent_{AGENT_VERSION}_windows11_x64.msi")

    # The catalog is a literal array. Expand its shared Rocky fields before
    # checking each OS choice, then compare the five distinct files on disk.
    shared = re.search(r'\bconst rockyPackage\s*=\s*\{([^{}]*)\}', catalog)
    choices = re.search(r'\bmanagedAgentPackages\s*=\s*\[([^\]]*)\]', catalog)
    if not choices or re.sub(r'\{[^{}]*\}|[\s,]', '', choices[1]):
        raise ValueError("UI package choices must be a literal array")
    entries = {}
    seen = set()
    field = re.compile(r'(\w+)\s*:\s*"([^"]*)"\s*,?')
    for block in re.findall(r'\{([^{}]*)\}', choices[1]):
        if shared:
            block = block.replace("...rockyPackage", shared[1].strip().rstrip(","))
        pairs = field.findall(block)
        item = dict(pairs)
        if field.sub("", block).strip() or len(item) != len(pairs):
            raise ValueError("unsupported or duplicate UI package field")
        target = item.get("value")
        if target not in expected or target in seen:
            raise ValueError(f"unknown or duplicate UI package target: {target}")
        seen.add(target)
        name = expected[target]
        if item.get("file") != name:
            raise ValueError(f"expected {name} for {target} in release {AGENT_VERSION}")
        digest = item.get("sha256", "")
        if not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError(f"invalid UI package SHA-256 for {target}")
        if name in entries and entries[name] != digest:
            raise ValueError("Rocky Linux targets must share the same RPM SHA-256")
        entries[name] = digest
    if seen != expected.keys():
        raise ValueError("UI must cover all six managed-agent targets")
    return entries


def check() -> None:
    catalog = CATALOG.read_text(encoding="utf-8")
    filename = f"SHA256SUMS-{AGENT_VERSION}.txt"
    if re.findall(r'\bmanagedAgentManifest\s*=\s*"([^"]+)"', catalog) != [filename]:
        raise ValueError(f"UI package manifest must be {filename}")
    entries = _catalog_entries(catalog)
    manifest_lines = (PACKAGES / filename).read_text(encoding="utf-8").splitlines()
    manifest = {}
    for line in manifest_lines:
        digest, name = line.split("  ", 1)
        if name in manifest or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError("invalid or duplicate package manifest entry")
        manifest[name] = digest
    if entries != manifest:
        raise ValueError("UI package filenames or hashes differ from release manifest")
    for name, digest in entries.items():
        with (PACKAGES / name).open("rb") as package:
            actual = hashlib.file_digest(package, "sha256").hexdigest()
        if actual != digest:
            raise ValueError(f"package SHA-256 mismatch: {name}")
    print(f"Verified {len(entries)} UI packages against {filename}")


if __name__ == "__main__":
    check()
