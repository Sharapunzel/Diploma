"""Validate file, glob and journald configurations with bundled Fluent Bit."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from managed_agent.fluent_config import SourceSpec, render
from managed_agent.identity import ensure_local_identity

ROOT = Path("/probe/state/config-probe")
FLUENT = Path("/opt/diploma-managed-agent/fluent-bit-wrapper")


def main() -> None:
    ROOT.mkdir(parents=True, exist_ok=True)
    ca = ROOT / "receiver-ca.pem"
    shared = ensure_local_identity(ROOT / "receiver", ca)
    file = ROOT / "input.log"
    file.write_text("config-probe\n", encoding="utf-8")
    cases = (("file", str(file)), ("glob", str(ROOT / "*.log")),
             ("journald", "ssh.service"))
    outcomes: dict[str, int] = {}
    for kind, selector in cases:
        state = ROOT / kind
        state.mkdir()
        spec = SourceSpec(str(uuid4()), kind, selector, "test-topic")
        config = state / "fluent-bit.conf"
        config.write_text(render(spec, state_dir=state, ca_file=ca,
                                 shared_key=shared, receiver_port=24224,
                                 windows=False), encoding="utf-8")
        check = subprocess.run([str(FLUENT), "-c", str(config), "-D"],
                               text=True, capture_output=True, check=False,
                               timeout=15)
        outcomes[kind] = check.returncode
        if check.returncode:
            raise RuntimeError(f"{kind} Fluent Bit config failed: "
                               + (check.stdout + check.stderr)[-1000:])
    print("Bundled Fluent Bit config=" + json.dumps(outcomes))


if __name__ == "__main__":
    main()
