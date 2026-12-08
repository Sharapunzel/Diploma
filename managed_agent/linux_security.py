"""Secure existing Linux state when upgrading from the separate Fluent Bit UID.

Package scripts stop the old service before calling this module.  The walk
keeps every cursor and queue file, rejects links and special files, and never
follows a path below the state root while changing ownership.
"""

from __future__ import annotations

import os
import stat
from pathlib import Path


def secure_state_root(path: Path) -> None:
    if os.name == "nt" or os.geteuid() != 0:
        raise PermissionError("Linux state migration requires root")
    path.mkdir(parents=True, mode=0o700, exist_ok=True)
    if path.is_symlink() or not path.is_dir():
        raise ValueError("agent state root must be a real directory")

    def fail(error: OSError) -> None:
        raise error

    for _current, directories, files, parent_fd in os.fwalk(
            path, topdown=True, follow_symlinks=False, onerror=fail):
        for name in directories:
            child_fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                               dir_fd=parent_fd)
            try:
                if not stat.S_ISDIR(os.fstat(child_fd).st_mode):
                    raise ValueError("unexpected agent state directory")
                os.fchown(child_fd, 0, 0)
                os.fchmod(child_fd, 0o700)
            finally:
                os.close(child_fd)
        for name in files:
            child_fd = os.open(name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW,
                               dir_fd=parent_fd)
            try:
                entry = os.fstat(child_fd)
                if not stat.S_ISREG(entry.st_mode) or entry.st_nlink != 1:
                    raise ValueError("unexpected agent state file")
                os.fchown(child_fd, 0, 0)
                os.fchmod(child_fd, 0o600)
            finally:
                os.close(child_fd)
        os.fchown(parent_fd, 0, 0)
        os.fchmod(parent_fd, 0o700)
