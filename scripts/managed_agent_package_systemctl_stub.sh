#!/bin/sh
# Package probe only: the container has no systemd PID 1.
# Called only while dpkg or rpm runs; the normal systemctl stays available afterward.
case "$1" in
    daemon-reload|restart|stop)
        # A live systemd PID 1 is outside this container probe; the unit is checked statically.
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
