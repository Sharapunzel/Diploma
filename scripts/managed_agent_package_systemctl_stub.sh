#!/bin/sh
# Package probe only: the container has no systemd PID 1.
# Called only while dpkg runs; the normal systemctl stays available afterward.
case "$1" in
    daemon-reload|restart|stop)
        # These need a running systemd and are covered by the VM installation.
        exit 0
        ;;
    enable|disable)
        # Offline unit symlinks are real and are checked with systemctl is-enabled.
        exec /usr/bin/systemctl "$@"
        ;;
    *)
        echo 'Unexpected systemctl command in package probe' >&2
        exit 64
        ;;
esac
