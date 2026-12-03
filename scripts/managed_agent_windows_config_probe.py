"""Validate Windows source configs with the pinned stock Fluent Bit binary."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from managed_agent.fluent_config import SourceSpec, render
from managed_agent.identity import ensure_local_identity


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--fluent", type=Path, required=True)
    parser.add_argument("--run", type=Path, required=True)
    args = parser.parse_args()
    root = args.run.resolve(strict=True) / "windows-config-probe"
    root.mkdir(exist_ok=True)
    ca = root / "receiver-ca.pem"
    shared = ensure_local_identity(root / "receiver", ca)
    file = root / "input.log"
    file.write_text("config-probe\n", encoding="utf-8")
    cases = (("file", str(file)), ("glob", str(root / "*.log")),
             ("winevtlog", "Application"))
    outcomes: dict[str, int] = {}
    for kind, selector in cases:
        state = root / kind
        state.mkdir(exist_ok=True)
        spec = SourceSpec(str(uuid4()), kind, selector, "test-topic")
        config = state / "fluent-bit.conf"
        config.write_text(render(spec, state_dir=state, ca_file=ca,
                                 shared_key=shared, receiver_port=24224,
                                 windows=True), encoding="utf-8")
        if kind == "glob" and "    Path " + str(Path(selector)) not in config.read_text(encoding="utf-8"):
            raise RuntimeError("Windows glob pattern was normalized away from native separators")
        check = subprocess.run([str(args.fluent), "-c", str(config), "-D"],
                               text=True, capture_output=True, check=False,
                               timeout=15)
        outcomes[kind] = check.returncode
        if check.returncode:
            raise RuntimeError(f"{kind} Windows Fluent Bit config failed: "
                               + (check.stdout + check.stderr)[-1000:])
    print("Windows Fluent Bit config=" + json.dumps(outcomes))


if __name__ == "__main__":
    main()
