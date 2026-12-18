"""Observe a single Tail process from outside its parent, without reading its config."""

from __future__ import annotations

import os
import time
from contextlib import contextmanager, suppress
from multiprocessing import get_context
from pathlib import Path
from uuid import UUID

import psutil


def _candidate(parent, binary: Path, config: Path):
    # Only inspect children of the known test agent. Ignore other sources and drain.conf.
    if not parent.is_running():
        raise RuntimeError("Parent exited")
    matches = []
    for proc in parent.children():
        try:
            if (proc.ppid() == parent.pid and Path(proc.exe()) == binary
                    and proc.cmdline()[1:] == ["-c", str(config)]):
                matches.append(proc)
        except psutil.NoSuchProcess:
            continue
    if len(matches) > 1:
        raise RuntimeError("Ambiguous Tail process")
    return matches[0] if matches else None


def _inspect(pipe, parent_pid, binary, root, input_id):
    """Use only the parent, process metadata and expected per-input argument."""
    try:
        parent = psutil.Process(parent_pid)
        config = root / input_id.hex / "fluent-bit.conf"
        before = time.perf_counter()
        if _candidate(parent, binary, config) is not None:
            raise RuntimeError("A previous Tail is still present")
        pipe.send("armed")
        limit = before + 15
        while time.perf_counter() < limit:
            check = time.perf_counter()
            child = _candidate(parent, binary, config)
            if child is not None:
                break
            before = check
            time.sleep(0.005)
        else:
            raise RuntimeError("Tail was not detected")
        after = time.perf_counter()
        created = child.create_time()
        mapped = after - (time.time() - created)
        if after - before > 0.5 or not before - 0.020 <= mapped <= after + 0.020:
            raise RuntimeError("Uncertain Tail creation time")
        pipe.send({"observer_pid": os.getpid(), "parent_pid": parent_pid,
                   "pid": child.pid, "input": input_id, "created_utc_seconds": created,
                   "created_monotonic": mapped, "start_before": before, "start_after": after})
        while True:
            stop = pipe.poll(0.2)
            current = _candidate(parent, binary, config)
            if (not child.is_running() or current is None or current.pid != child.pid
                    or current.create_time() != created):
                raise RuntimeError("Tail exited or restarted")
            if stop:
                if pipe.recv() == "finish":
                    pipe.send("unchanged")
                return
    except (RuntimeError, ValueError, EOFError, OSError, psutil.Error) as exc:
        # Never pass cmdline or ambient process details back in diagnostics.
        with suppress(OSError):
            pipe.send({"error": type(exc).__name__})
    finally:
        pipe.close()


class TailWatch:
    def __init__(self, process, pipe):
        self.process, self.pipe = process, pipe

    def receive(self):
        if not self.pipe.poll(20):
            raise RuntimeError("No reply from external Tail observer")
        value = self.pipe.recv()
        if isinstance(value, dict) and "error" in value:
            raise RuntimeError(f"External Tail observer rejected process ({value['error']})")
        return value

    def finish(self):
        self.pipe.send("finish")
        if self.receive() != "unchanged":
            raise RuntimeError("Unconfirmed Tail continuity")


@contextmanager
def watch_tail(binary: Path, directory: Path, input_id: UUID):
    if directory.name != input_id.hex:
        raise RuntimeError("Unexpected configuration directory for this input")
    ctx = get_context("spawn")
    here, there = ctx.Pipe()
    worker = ctx.Process(target=_inspect, args=(there, os.getpid(), binary, directory.parent, input_id))
    worker.start()
    there.close()
    try:
        watch = TailWatch(worker, here)
        if watch.receive() != "armed":
            raise RuntimeError("Could not arm external observer")
        yield watch
    finally:
        here.close()
        worker.join(timeout=2)
        if worker.is_alive():
            worker.terminate()
            worker.join(timeout=5)
        worker.close()
