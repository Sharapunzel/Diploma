"""Build the Windows x64 MSI from pinned stock Fluent Bit and frozen agent."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import zipfile
from pathlib import Path

FLUENT_ZIP_SHA256 = "0211206273e96f14d5022baa04f6a4d10f695bfb5539393468c1d01592d6a0ca"
FLUENT_COMMIT = "d83ce705c6abae6526dfdeecbc736aa199eda339"
FLUENT_EXE_SHA256 = "770636cec71cbc150589e9118b35489fd371e216843778ace195d609cb278af7"
FLUENT_DLL_SHA256 = "1903d14c6a6d27b85eb6181819596a24ef4799f422cafea8d8bef38f59ca58b7"
VETTED_MSI_SHA256 = {
    "10be67465ec3bc1a5c7c065b3f73e7f3d752848837e59b0262c703a8583264bf",
    # Native Windows 11 package probe for TASK-54 verified this MSI.
    "f3df44a1e58804de5ab99f03244f903ff63a54ec1f444eb3b30ae41541802055",
    # Current 0.1.8 release, verified against SHA256SUMS-0.1.8.txt.
    "e2d5ba3110ceeb2dbf6939d9857fbcdfb6de08f254e81c7f3cbf31fa8b231f84",
    # TASK-62 package, verified against SHA256SUMS-0.1.9.txt.
    "40a39832ffb2b0c88600b4ca3d8ca904fb08eb358644309af86aee29acb5aac6",
    # Windows 0.1.10, verified against SHA256SUMS-0.1.10.txt.
    "e6408a8b4844e84798df7ea7a5b0ce48eff1357a19456d3a032a6a759fb58528",
}


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def build(*, agent_dir: Path, fluent_zip: Path | None,
          fluent_extracted: Path | None, prior_msi: Path | None,
          wix: Path, work: Path, output: Path) -> None:
    root = Path(__file__).resolve().parents[2]
    work = work.resolve()
    runs = root / ".test_runs" / "runs"
    if not work.is_relative_to(runs):
        raise ValueError("MSI work directory must be under .test_runs/runs")
    if (fluent_zip is None) == (fluent_extracted is None):
        raise ValueError("select exactly one vetted Fluent Bit source")
    if fluent_zip is not None:
        if prior_msi is not None or sha256(fluent_zip) != FLUENT_ZIP_SHA256:
            raise ValueError("Fluent Bit 5.2.1 Windows ZIP checksum mismatch")
    else:
        if (prior_msi is None or sha256(prior_msi) not in VETTED_MSI_SHA256
                or not fluent_extracted.resolve().is_relative_to(work.parent)
                or not prior_msi.resolve().is_relative_to(work.parent)):
            raise ValueError("prior vetted MSI source checksum or path mismatch")
    agent_exe = agent_dir / "managed-agent.exe"
    if not agent_exe.is_file() or not (agent_dir / "_internal").is_dir():
        raise ValueError("Windows agent onedir build is incomplete")
    work.mkdir(parents=True, exist_ok=True)
    payload = work / "payload"
    if payload.exists():
        shutil.rmtree(payload)
    shutil.copytree(agent_dir, payload)
    fluent_bin = payload / "fluent-bit" / "bin"
    fluent_bin.mkdir(parents=True)
    for name in ("fluent-bit.exe", "fluent-bit.dll"):
        target = fluent_bin / name
        if fluent_zip is not None:
            with zipfile.ZipFile(fluent_zip) as archive:
                member = f"fluent-bit-5.2.1-win64/bin/{name}"
                with archive.open(member) as source, target.open("wb") as output_file:
                    shutil.copyfileobj(source, output_file)
        else:
            assert fluent_extracted is not None
            shutil.copy2(fluent_extracted / name, target)
    if (sha256(fluent_bin / "fluent-bit.exe") != FLUENT_EXE_SHA256
            or sha256(fluent_bin / "fluent-bit.dll") != FLUENT_DLL_SHA256):
        raise ValueError("pinned Fluent Bit 5.2.1 binary checksum mismatch")
    temporary = work / "tmp"
    temporary.mkdir(exist_ok=True)
    env = {**os.environ, "TEMP": str(temporary), "TMP": str(temporary),
           "DOTNET_CLI_HOME": str(work / "dotnet-home"),
           "NUGET_PACKAGES": str(work / "nuget"),
           "DOTNET_CLI_TELEMETRY_OPTOUT": "1"}
    compiler = (Path(os.environ.get("SystemRoot", "C:/Windows")) /
                "Microsoft.NET" / "Framework64" / "v4.0.30319" / "csc.exe")
    if not compiler.is_file():
        raise ValueError("Windows .NET Framework x64 C# compiler is required")
    guard_source = Path(__file__).with_name("install_path_guard.cs")
    guard_binary = payload / "install-path-guard.exe"
    subprocess.run([str(compiler), "/nologo", "/target:exe", "/platform:x64",
                    "/optimize+", f"/out:{guard_binary}", str(guard_source)],
                   check=True, env=env)
    manifest = {
        "agent_version": "0.1.11", "fluent_bit_version": "5.2.1",
        "fluent_bit_commit": FLUENT_COMMIT,
        "fluent_bit_origin": "https://packages.fluentbit.io/windows/fluent-bit-5.2.1-win64.zip",
        "fluent_bit_archive_sha256": FLUENT_ZIP_SHA256,
        "fluent_bit_local_source": (
            {"kind": "verified_official_zip"} if fluent_zip is not None else
            {"kind": "prior_vetted_msi", "msi_sha256": sha256(prior_msi)}),
        "fluent_bit_binary_sha256": sha256(fluent_bin / "fluent-bit.exe"),
        "fluent_bit_library_sha256": sha256(fluent_bin / "fluent-bit.dll"),
        "agent_binary_sha256": sha256(payload / "managed-agent.exe"),
        "install_path_guard_source_sha256": sha256(guard_source),
        "install_path_guard_binary_sha256": sha256(guard_binary),
        "target": "Windows 11 x64",
    }
    (payload / "BUILD-MANIFEST.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    output.parent.mkdir(parents=True, exist_ok=True)
    intermediate = work / "wix-intermediate"
    intermediate.mkdir(exist_ok=True)
    subprocess.run([str(wix), "build", "-arch", "x64",
                    "-ext", "WixToolset.UI.wixext", "-b",
                    f"Payload={payload}", "-intermediatefolder", str(intermediate),
                    "-pdbtype", "none", "-o", str(output),
                    str(Path(__file__).with_name("Package.wxs"))],
                   check=True, env=env)
    print(json.dumps({"file": str(output), "bytes": output.stat().st_size,
                      "sha256": sha256(output), "manifest": manifest}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--agent-dir", type=Path, required=True)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--fluent-zip", type=Path)
    source.add_argument("--fluent-extracted", type=Path)
    parser.add_argument("--prior-msi", type=Path)
    parser.add_argument("--wix", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    build(agent_dir=args.agent_dir, fluent_zip=args.fluent_zip,
          fluent_extracted=args.fluent_extracted, prior_msi=args.prior_msi, wix=args.wix,
          work=args.work, output=args.output)
