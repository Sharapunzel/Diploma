"""Installed agent state location, independent of the current working directory."""

from __future__ import annotations

import os
import sys
from pathlib import Path


def default_state_dir() -> Path:
    if os.name == "nt":
        # The MSI keeps executable, trusted CA, secrets, queues and cursors
        # under the administrator-selected installation directory.
        if getattr(sys, "frozen", False):
            return Path(sys.executable).absolute().parent / "state"
        return Path(os.environ.get("ProgramData", "C:/ProgramData")) / "DiplomaManagedAgent"
    return Path("/var/lib/diploma-managed-agent")
