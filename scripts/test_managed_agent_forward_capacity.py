"""Nine simultaneous Forward clients must not retain a ninth packet."""

from __future__ import annotations

import ssl
import threading
import time
import tracemalloc
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import psutil

from managed_agent.forward import MAX_ACTIVE_HANDLERS, ForwardReceiver
from managed_agent.identity import ensure_local_identity
from scripts.managed_agent_forward_https_client import send_packet


def test_ninth_forward_client_retries_after_handler_slot_frees(tmp_path):
    tracemalloc.start()
    identity = tmp_path / "receiver"
    ca = tmp_path / "client-ca.pem"
    shared = ensure_local_identity(identity, ca)
    blocked = threading.Event()
    lock = threading.Lock()
    active = 0
    maximum = 0
    delivered: list[str] = []

    def deliver(_source_id, records):
        nonlocal active, maximum
        with lock:
            active += 1
            maximum = max(maximum, active)
        try:
            if not blocked.wait(timeout=20):
                raise RuntimeError("delivery gate timed out")
            with lock:
                delivered.extend(record["delivery_id"] for record in records)
            return len(records)
        finally:
            with lock:
                active -= 1

    receiver = ForwardReceiver(host="127.0.0.1", port=0,
                               cert=identity / "receiver.pem",
                               key=identity / "receiver.key",
                               shared_key=shared.encode(),
                               source_for_tag=lambda tag: str(uuid4()) if tag == "work" else None,
                               deliver=deliver)
    server = threading.Thread(target=receiver.serve, daemon=True)
    server.start()
    assert receiver.ready.wait(timeout=5)
    assert receiver.startup_error is None
    assert receiver._listener is not None
    port = receiver._listener.getsockname()[1]

    def send(delivery_id):
        try:
            return send_packet(ca, shared, "work",
                               [{"delivery_id": delivery_id, "log": "synthetic"}],
                               port=port)
        except (ConnectionError, OSError, ssl.SSLError):
            return False

    ids = [str(uuid4()) for _ in range(MAX_ACTIVE_HANDLERS + 1)]
    try:
        with ThreadPoolExecutor(max_workers=MAX_ACTIVE_HANDLERS + 1) as pool:
            first = [pool.submit(send, delivery_id) for delivery_id in ids[:-1]]
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                with lock:
                    if active == MAX_ACTIVE_HANDLERS:
                        break
                time.sleep(0.02)
            with lock:
                assert active == MAX_ACTIVE_HANDLERS
            ninth = pool.submit(send, ids[-1])
            assert ninth.result(timeout=5) is False
            with lock:
                assert maximum == MAX_ACTIVE_HANDLERS
                assert ids[-1] not in delivered
            _, peak = tracemalloc.get_traced_memory()
            print({"active_handlers": maximum, "peak_traced_mib":
                   round(peak / (1024 * 1024), 2)})
            blocked.set()
            assert all(future.result(timeout=8) for future in first)
            assert send(ids[-1]) is True
        assert len(delivered) == len(ids)
        assert set(delivered) == set(ids)
        assert maximum <= MAX_ACTIVE_HANDLERS
    finally:
        blocked.set()
        receiver.stop()
        server.join(timeout=5)
        tracemalloc.stop()


def test_ninth_source_progresses_while_eight_keep_sessions_open(tmp_path):
    identity = tmp_path / "receiver"
    ca = tmp_path / "client-ca.pem"
    shared = ensure_local_identity(identity, ca)
    sources = {f"source-{index}": str(uuid4()) for index in range(9)}
    delivered: list[str] = []
    hold = threading.Event()
    receiver = ForwardReceiver(host="127.0.0.1", port=0,
                               cert=identity / "receiver.pem",
                               key=identity / "receiver.key",
                               shared_key=shared.encode(),
                               source_for_tag=sources.get,
                               deliver=lambda source_id, records: (
                                   delivered.append(source_id) or len(records)))
    server = threading.Thread(target=receiver.serve, daemon=True)
    rss_before = psutil.Process().memory_info().rss
    server.start()
    assert receiver.ready.wait(timeout=5)
    assert receiver._listener is not None
    port = receiver._listener.getsockname()[1]
    try:
        with ThreadPoolExecutor(max_workers=9) as pool:
            first = [pool.submit(send_packet, ca, shared, f"source-{index}",
                                 [{"delivery_id": str(uuid4()), "log": "synthetic"}],
                                 port, hold)
                     for index in range(8)]
            deadline = time.monotonic() + 5
            while len(delivered) < 8 and time.monotonic() < deadline:
                time.sleep(0.01)
            assert len(delivered) == 8
            ninth = sources["source-8"]
            for _ in range(3):
                assert send_packet(ca, shared, "source-8", [
                    {"delivery_id": str(uuid4()), "log": "synthetic"}], port=port)
            assert delivered.count(ninth) == 3
            for index in range(8):
                assert send_packet(ca, shared, f"source-{index}", [
                    {"delivery_id": str(uuid4()), "log": "synthetic"}], port=port)
            assert len(delivered) == 19
            with receiver._threads_lock:
                assert len(receiver._threads) <= MAX_ACTIVE_HANDLERS
            rss_peak = psutil.Process().memory_info().rss
            print({"independent_sources": 9, "ninth_packets": 3,
                   "active_handlers_max": MAX_ACTIVE_HANDLERS,
                   "whole_process_rss_before_mib": round(rss_before / 1048576, 2),
                   "whole_process_rss_peak_mib": round(rss_peak / 1048576, 2)})
            hold.set()
            assert all(future.result(timeout=5) for future in first)
    finally:
        hold.set()
        receiver.stop()
        server.join(timeout=5)
