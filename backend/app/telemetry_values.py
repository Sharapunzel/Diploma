"""Bounded scalar values shared by agent reports and public telemetry."""

from __future__ import annotations

import ntpath
import posixpath

MAX_PUBLIC_NUMBER = 2**63 - 1
MAX_PUBLIC_PATH = 1024


def public_number(value: object) -> int | None:
    return value if type(value) is int and 0 <= value <= MAX_PUBLIC_NUMBER else None


def public_path(value: object) -> str | None:
    if (type(value) is not str or not 0 < len(value) <= MAX_PUBLIC_PATH or
            any(ord(char) < 32 or ord(char) == 127 for char in value)):
        return None
    return value if posixpath.isabs(value) or ntpath.isabs(value) else None
