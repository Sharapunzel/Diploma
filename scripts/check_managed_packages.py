"""Verify the UI download catalog against the current packaged release."""

from __future__ import annotations

import hashlib
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CATALOG = ROOT / "frontend" / "src" / "features" / "agents" / "managedPackages.ts"
PACKAGES = ROOT / "dist" / "managed-agent"


def check() -> None:
    catalog = CATALOG.read_text(encoding="utf-8")
    match = re.search(r'managedAgentManifest = "(SHA256SUMS-[^"]+\.txt)"', catalog)
    if match is None:
        raise ValueError("UI package manifest name is missing")
    entries = re.findall(r'file: "([^"]+)"\s*,\s*sha256: "([0-9a-f]{64})"', catalog)
    if len(entries) != 5 or len({name for name, _ in entries}) != 5:
        raise ValueError("UI must list exactly five distinct packages")
    manifest_lines = (PACKAGES / match.group(1)).read_text(encoding="utf-8").splitlines()
    manifest = {}
    for line in manifest_lines:
        digest, name = line.split("  ", 1)
        if name in manifest or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError("invalid or duplicate package manifest entry")
        manifest[name] = digest
    if dict(entries) != manifest:
        raise ValueError("UI package filenames or hashes differ from release manifest")
    for name, digest in entries:
        actual = hashlib.sha256((PACKAGES / name).read_bytes()).hexdigest()
        if actual != digest:
            raise ValueError(f"package SHA-256 mismatch: {name}")
    print(f"Verified {len(entries)} UI packages against {match.group(1)}")


if __name__ == "__main__":
    check()
