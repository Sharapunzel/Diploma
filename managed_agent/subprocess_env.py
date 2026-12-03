"""Keep PyInstaller's private loader paths out of system utilities."""

from __future__ import annotations

import os
import sys


def system_command_env() -> dict[str, str] | None:
    """Restore the caller's library search path for external Linux programs."""
    if sys.platform != "linux" or not getattr(sys, "frozen", False):
        return None
    environment = os.environ.copy()
    original = environment.pop("LD_LIBRARY_PATH_ORIG", None)
    if original is None:
        environment.pop("LD_LIBRARY_PATH", None)
    else:
        environment["LD_LIBRARY_PATH"] = original
    return environment
