"""Initialize the named archive volume, then run the copier as the app user."""

import os

from .config import settings


def main() -> None:
    root = settings.archive_root
    if root is None or not root.is_absolute() or not root.is_dir() or root.is_symlink():
        raise RuntimeError("archive_root_unavailable")
    if os.geteuid() == 0:
        os.chown(root, 10001, 10001)
        os.setgroups([])
        os.setgid(10001)
        os.setuid(10001)
    from .event_archive_worker import main as run_worker
    run_worker()


if __name__ == "__main__":
    main()
