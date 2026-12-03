"""Read long synthetic lines with the installed Fluent Bit and product config."""

from __future__ import annotations

import json
import subprocess
import time
from pathlib import Path
from uuid import UUID, uuid4

from managed_agent.fluent_config import TAIL_BUFFER_MAX_SIZE_BYTES, SourceSpec, render
from managed_agent.identity import ensure_local_identity
from managed_agent.ingest import split_batches

ROOT = Path("/probe/state/tail-buffer-fix5")
FLUENT = Path("/opt/diploma-managed-agent/fluent-bit-wrapper")


def run_case(name: str, lines: list[str], *, expected_logs: list[str],
             overflow: bool = False) -> list[dict]:
    case = ROOT / name
    case.mkdir(parents=True)
    source = case / "input.log"
    source.write_text("".join(line + "\n" for line in lines), encoding="utf-8")
    ca = case / "receiver-ca.pem"
    key = ensure_local_identity(case / "receiver", ca)
    spec = SourceSpec(str(uuid4()), "file", str(source))
    config = render(spec, state_dir=case, ca_file=ca, shared_key=key,
                    receiver_port=24224, windows=False)
    config = config.split("[OUTPUT]\n", 1)[0] + (
        "[OUTPUT]\n    Name stdout\n    Match *\n    Format json_lines\n")
    config_path = case / "fluent.conf"
    config_path.write_text(config, encoding="utf-8")
    output = case / "fluent.log"
    with output.open("wb") as handle:
        child = subprocess.Popen([str(FLUENT), "-c", str(config_path)],
                                 stdout=handle, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                data = output.read_text(encoding="utf-8", errors="replace")
                count = sum(1 for line in data.splitlines() if line.startswith('{"date":'))
                if count >= len(expected_logs) and (not overflow or
                        "have long lines. Skipping long lines." in data):
                    break
                if child.poll() is not None:
                    raise AssertionError(f"Fluent Bit exited early: {child.returncode}")
                time.sleep(0.1)
            else:
                diagnostics = [line[:220] for line in data.splitlines()
                               if not line.startswith('{"date":') and
                               ("tail" in line.lower() or "chunk" in line.lower())]
                raise AssertionError(
                    f"Tail did not reach expected line boundary: count={count}, "
                    f"diagnostics={diagnostics[-5:]}")
        finally:
            child.terminate()
            child.wait(timeout=10)
    data = output.read_text(encoding="utf-8", errors="replace")
    records = [json.loads(line) for line in data.splitlines()
               if line.startswith('{"date":')]
    if len(records) != len(expected_logs) or [r["log"] for r in records] != expected_logs:
        raise AssertionError("Tail line text, count or post-line progress differs")
    if len({UUID(r["delivery_id"]) for r in records}) != len(records):
        raise AssertionError("Tail delivery IDs are missing or repeated")
    if overflow and ("have long lines. Skipping long lines." not in data
                     or source.read_text(encoding="utf-8") !=
                     "".join(line + "\n" for line in lines)):
        raise AssertionError("physical Tail overflow was lost or hidden")
    return records


def main() -> None:
    ROOT.mkdir()
    below_record_limit = "Q" * (1024 * 1024)
    large = "Ж" * (1024 * 1024 // 2 + 1)
    accepted = ["before", "X" * 65536, below_record_limit, large, "after"]
    records = run_case("under-buffer", accepted, expected_logs=accepted)
    raw = split_batches(str(uuid4()), str(uuid4()), "work", [{
        "delivery_id": records[2]["delivery_id"], "timestamp": "2026-01-01T00:00:00Z",
        "log": records[2]["log"]}])
    if json.loads(raw[0][1])["records"][0].get("log") != below_record_limit:
        raise AssertionError("exactly 1 MiB UTF-8 line was turned into a marker")
    marker = split_batches(str(uuid4()), str(uuid4()), "work", [{
        "delivery_id": records[3]["delivery_id"], "timestamp": "2026-01-01T00:00:00Z",
        "log": records[3]["log"]}])
    bounded = json.loads(marker[0][1])["records"][0]
    if bounded != {"delivery_id": records[3]["delivery_id"],
                   "timestamp": "2026-01-01T00:00:00Z", "payload_too_large": True}:
        raise AssertionError("large Tail line did not retain ID in HTTPS marker")
    # Tail's effective line boundary is below the configured 2 MiB buffer.
    # Keep both observations explicit instead of assuming byte equality.
    physical_boundary = "A" * (TAIL_BUFFER_MAX_SIZE_BYTES - 131072)
    boundary = run_case("physical-boundary", [physical_boundary],
                        expected_logs=[physical_boundary])
    near_configured_limit = "A" * (TAIL_BUFFER_MAX_SIZE_BYTES - 2)
    near_limit = run_case("near-configured-limit",
                          [near_configured_limit, "short-after"],
                          expected_logs=["short-after"], overflow=True)
    skipped = "Ж" * (2 * 1024 * 1024 // 2 + 1)
    overflow = run_case("over-buffer", ["before", skipped, "between", skipped,
                                        "after"],
                        expected_logs=["before", "between", "after"], overflow=True)
    print("Installed Tail boundaries=" + json.dumps({
        "exact_utf8_lengths": [len(r["log"].encode("utf-8")) for r in records],
        "unique_ids": len({r["delivery_id"] for r in records}),
        "oversize_marker_same_id": True, "physical_overflow_diagnostic": True,
        "physical_overflow_passed_logs": [r["log"] for r in overflow],
        "physical_overflow_skipped_records": 2,
        "physical_boundary_utf8_bytes": len(boundary[0]["log"].encode("utf-8")),
        "near_configured_limit_utf8_bytes": len(near_configured_limit),
        "near_configured_limit_was_skipped": [r["log"] for r in near_limit] ==
        ["short-after"],
    }), flush=True)


if __name__ == "__main__":
    main()
