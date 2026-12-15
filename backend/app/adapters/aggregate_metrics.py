"""Measurements for a running aggregate turn. Never sum these with DB memory."""

import sys
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path

_queue = ContextVar("aggregate_queue_seconds", default=None)


@contextmanager
def worker_turn(queue_seconds):
    token = _queue.set(queue_seconds)
    try:
        yield
    finally:
        _queue.reset(token)


def _windows_rss():
    from ctypes import Structure, byref, c_size_t, sizeof, windll
    from ctypes.wintypes import DWORD, HANDLE

    class Counters(Structure):
        _fields_ = [("cb", DWORD), ("faults", DWORD), ("peak", c_size_t),
                    ("working", c_size_t), ("unused", c_size_t * 6)]

    info = Counters()
    info.cb = sizeof(info)
    if windll.psapi.GetProcessMemoryInfo(HANDLE(-1), byref(info), info.cb):
        return {"VmRSS:": info.working, "VmHWM:": info.peak}
    return {}


def process_metrics(processed_events=None):
    """RSS at sampling time and lifetime high water of this process."""
    values = {}
    try:
        for line in Path("/proc/self/status").read_text(encoding="ascii").splitlines():
            if line.startswith(("VmRSS:", "VmHWM:")):
                name, value, units = line.split()
                if units == "kB":
                    values[name] = int(value) * 1024
    except (OSError, ValueError):
        values = _windows_rss() if sys.platform == "win32" else {}
    return {"queue_seconds": _queue.get(), "processed_events": processed_events,
            "process_rss_bytes": values.get("VmRSS:"), "process_peak_bytes": values.get("VmHWM:")}
