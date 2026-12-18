"""Secure Forward has one acknowledged group per connection, including drain."""

import json
import os
import threading
import time
from contextlib import closing, contextmanager
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest

from managed_agent import ingest
from managed_agent.fluent_config import SourceSpec, render
from managed_agent.state import State


@pytest.mark.parametrize("kind, selector, windows, reconnect", [
    ("file", r"C:\logs\data.jsonl", True, True),
    ("glob", r"C:\logs\*.jsonl", True, True),
    ("winevtlog", "Security", True, False),
    ("file", "/var/log/data.jsonl", False, False),
    ("glob", "/var/log/*.jsonl", False, False),
    ("journald", "synthetic.service", False, False),
])
@pytest.mark.parametrize("drain", [False, True])
def test_forward_connection_and_queue_boundaries(kind, selector, windows, reconnect, drain):
    spec = SourceSpec(str(uuid4()), kind, selector)
    # Use platform-appropriate absolute paths for the absent drain input too.
    directory = Path(r"C:\state") if windows else Path("/state")
    config = render(spec, state_dir=directory, ca_file=directory / "ca.pem",
                    shared_key="a" * 64, receiver_port=24224, windows=windows, drain=drain)
    inputs, output = config.split("[OUTPUT]\n")
    assert ("net.keepalive Off" in output) == reconnect
    assert "net.keepalive" not in inputs
    expected_flush = "0.7" if reconnect and not drain else "0.1"
    assert f"    Flush {expected_flush}\n" in inputs
    for directive in ("Storage.Type filesystem", "Storage.Sync full",
                      "Storage.Max_Chunks_Up 1", "Storage.Pause_On_Chunks_Overlimit On",
                      "Uuid_key delivery_id"):
        assert f"    {directive}\n" in inputs
    for directive in ("Require_ack_response On", "Retry_Limit False", "Workers 1",
                      "tls On", "tls.verify On", "tls.verify_hostname On"):
        assert f"    {directive}\n" in output
    assert ("__no_input_while_draining__" in inputs) == drain
    assert ("/drain.db" in inputs) == drain
    assert ("/cursor.db" in inputs) != drain
    if drain or kind in {"file", "glob"}:
        assert "    DB.Sync full\n" in inputs
        assert "Buffer_Max_Size 2M" in inputs
        assert "Truncate_Long_Lines Off" in inputs
        assert "Skip_Long_Lines On" in inputs
        assert "Offset_Key __diploma_offset" in inputs
    else:
        assert "DB.Sync" not in inputs
        assert "Name winevtlog" in inputs if windows else "Name systemd" in inputs
    if drain:
        assert selector not in inputs


@pytest.mark.parametrize("kind, selector", [
    ("file", r"C:\logs\data.jsonl"), ("glob", r"C:\logs\*.jsonl"),
])
def test_windows_sample_keeps_its_original_flush_interval(kind, selector):
    config = render(SourceSpec(str(uuid4()), kind, selector), state_dir=Path(r"C:\state"),
                    ca_file=Path(r"C:\ca.pem"), shared_key="a" * 64, receiver_port=24224,
                    windows=True, probe=True)
    assert "    Flush 0.1\n" in config
    assert "net.keepalive" not in config


@pytest.fixture
def upstream(tmp_path, monkeypatch):
    clients, requests = [], []
    secret = tmp_path / "ingest.secret"
    secret.write_text("a" * 64, encoding="utf-8")
    ca = tmp_path / "ca.pem"
    ca.write_bytes(b"first")
    setup = SimpleNamespace(clients=clients, requests=requests, secret=secret, ca=ca,
                            lost=False, now=0)
    monkeypatch.setattr(ingest, "time", SimpleNamespace(monotonic=lambda: setup.now))

    def reply(request):
        requests.append(request)
        if setup.lost:
            raise httpx.ReadError("lost reply")
        body = json.loads(request.content)
        return httpx.Response(200, headers={"set-cookie": "temporary=1; Path=/"},
                              json={"protocol_version": ingest.PROTOCOL,
                                    "batch_id": body["batch_id"],
                                    "confirmed_records": len(body["records"])})

    def connect(server, ca, *, timeout):
        assert timeout.connect == 5 and timeout.read == 50
        client = httpx.Client(base_url=server, transport=httpx.MockTransport(reply))
        clients.append(client)
        return client

    monkeypatch.setattr(ingest, "_client", connect)
    with closing(State(tmp_path / "control.db")) as state:
        state.save_registration(str(uuid4()), "https://localhost:24562", str(ca))
        setup.state = state
        setup.source = str(uuid4())
        setup.records = [{"timestamp": "2026-01-01T00:00:00Z", "delivery_id": str(uuid4()),
                          "log": "same text"} for _ in range(198)]
        yield setup
    assert all(client.is_closed for client in clients)


@pytest.mark.parametrize("kind, windows, reuse", [
    ("file", True, True), ("glob", True, True), ("winevtlog", True, False),
    ("file", False, False), ("glob", False, False), ("journald", False, False),
])
def test_https_reuse_limited_to_working_windows_tail(upstream, kind, windows, reuse):
    u = upstream
    spec = SourceSpec(str(uuid4()), kind, "synthetic")
    u.state.put_source(spec, "active", 1)
    with closing(ingest.IngestClient(u.state, u.secret, windows=windows)) as client:
        for index in range(2):
            u.secret.write_text(("a" if not index else "b") * 64, encoding="utf-8")
            assert client.send(u.source, "work", u.records, input_id=spec.source_id) == 198
        assert len(u.clients) == (1 if reuse else 2)
        assert [len(json.loads(r.content)["records"]) for r in u.requests] == [128, 70] * 2
        assert "cookie" not in u.requests[2].headers
        assert u.requests[2].headers["authorization"] == "Bearer " + "b" * 64
        for _ in range(2):
            client.send(None, "sample", u.records[:1], input_id=spec.source_id,
                        draft_id=str(uuid4()), sample_run_id=str(uuid4()))
        assert len(u.clients) == (3 if reuse else 4)
        assert all(c.is_closed for c in u.clients[-2:])


@pytest.mark.parametrize("change", ["ca", "server", "input", "expiry", "lost"])
def test_idle_connection_invalidated(upstream, change):
    u = upstream
    input_id = str(uuid4())
    u.state.put_source(SourceSpec(input_id, "file", "synthetic"), "active", 1)
    with closing(ingest.IngestClient(u.state, u.secret, windows=True)) as client:
        client.send(u.source, "work", u.records, input_id=input_id)
        if change == "ca":
            u.ca.write_bytes(b"other")
        elif change == "server":
            u.state.set("server", "https://localhost:24563")
        elif change == "input":
            input_id = str(uuid4())
            u.state.put_source(SourceSpec(input_id, "file", "synthetic"), "active", 1)
        elif change == "expiry":
            u.now += 60
        else:
            u.lost = True
            with pytest.raises(ingest.IngestUnavailable):
                client.send(u.source, "work", u.records, input_id=input_id)
            assert u.clients[0].is_closed
            u.lost = False
        assert client.send(u.source, "work", u.records, input_id=input_id) == 198
        assert len(u.clients) == 2 and u.clients[0].is_closed
        if change == "input":
            first, last = (json.loads(u.requests[i].content) for i in (0, -2))
            assert first["input_id"] != last["input_id"] == input_id
            assert first["batch_id"] != last["batch_id"]
            assert first["records"] == last["records"]
        else:
            assert u.requests[0].content == u.requests[-2].content


def test_overlapping_connections_do_not_share_or_close_active_client(upstream):
    u = upstream
    input_id = str(uuid4())
    u.state.put_source(SourceSpec(input_id, "file", "synthetic"), "active", 1)
    args = (u.state.get("server"), u.ca, input_id, "work")
    with closing(ingest.IngestClient(u.state, u.secret, windows=True)) as ingest_client:
        with ingest_client._connection(*args) as first:
            with ingest_client._connection(*args) as second:
                assert first is not second
            assert not first.is_closed and not second.is_closed
        assert first.is_closed
        with ingest_client._connection(*args) as third:
            assert third is second


@pytest.fixture
def fluent():
    if os.name != "nt" or not os.environ.get("DIPLOMA_WINDOWS_FLUENT_BIT"):
        pytest.skip("Requires Windows and a pinned test copy of Fluent Bit 5.2.1")
    from managed_agent.packaging.build_msi import (
        FLUENT_DLL_SHA256,
        FLUENT_EXE_SHA256,
        sha256,
    )

    binary = Path(os.environ["DIPLOMA_WINDOWS_FLUENT_BIT"]).resolve(strict=True)
    assert binary.is_relative_to(Path(__file__).resolve().parents[1] / ".test_runs/runs")
    assert sha256(binary) == FLUENT_EXE_SHA256
    assert sha256(binary.with_suffix(".dll")) == FLUENT_DLL_SHA256
    return binary


def test_native_sample_glob_and_long_line_do_not_touch_work_cursor(fluent, tmp_path):
    from managed_agent.sample import collect_tail

    path = tmp_path / "input 1.log"
    other = tmp_path / "input 2.log"
    value = "x" * 150_000
    path.write_bytes((value + "\nsame\n").encode())
    other.write_bytes(b"same\n")
    cursor = tmp_path / "cursor.db"
    cursor.write_bytes(b"untouched")
    spec = SourceSpec(str(uuid4()), "glob", str(tmp_path / "input *.log"), read_from_head=False)
    rows, size, reason, matches = collect_tail(spec, fluent, tmp_path, tmp_path / "unused.pem")
    assert sorted(row["log"] for row in rows) == ["same", "same", value]
    assert size == len(value) + 8 and reason == "end_of_available_history"
    assert {Path(item) for item in matches} == {path, other}
    assert cursor.read_bytes() == b"untouched"


@contextmanager
def local_receiver(spec, directory, deliver, ack, *, case, drain=False):
    """Run the profile's real preflight and Forward receiver with a local sink."""
    from windows_ingest_performance import receiver_for

    with closing(State(directory / "control.db")) as state:
        state.save_registration(str(uuid4()), "https://localhost:24562", str(directory / "ca.pem"))
        state.put_source(spec, "active", 1)
        client = ingest.IngestClient(state, directory / "unused.secret", windows=True)
        client.deliver = deliver
        client.ack = ack
        with receiver_for(spec, directory, client, case=case, drain=drain) as config:
            yield config


def test_native_observer_identifies_a_sibling_tail_without_reading_config(fluent, tmp_path):
    from windows_ingest_performance import tail
    from windows_tail_watch import watch_tail

    input_id = uuid4()
    directory = tmp_path / input_id.hex
    directory.mkdir()
    path = tmp_path / "input.jsonl"
    path.write_bytes(b"same\nsame\nsame\n")
    spec = SourceSpec(str(input_id), "file", str(path))
    confirmed = threading.Event()
    with local_receiver(spec, directory, lambda _, rows: len(rows), lambda *_: confirmed.set(),
                        case="windows-observer") as config, watch_tail(
                            fluent, directory, input_id) as watch, tail(
                                fluent, directory, config, os.environ) as (proc, _):
        evidence = watch.receive()
        assert evidence["pid"] == proc.pid
        assert evidence["observer_pid"] not in (proc.pid, os.getpid())
        assert evidence["parent_pid"] == os.getpid() and evidence["input"] == input_id
        assert evidence["start_after"] - evidence["start_before"] <= 0.5
        assert confirmed.wait(15)
        watch.finish()


def test_native_backpressure_then_drain_only_queued_group(fluent, tmp_path):
    from windows_ingest_performance import (
        _file_cursor,
        _queue_bytes,
        tail,
    )

    # A larger Tail buffer or two simultaneous chunks can create a >10,000
    # record group for this input and stall the real bounded Forward receiver.
    path = tmp_path / "short.log"
    path.write_bytes(b"same\n" * 28_000)
    spec = SourceSpec(str(uuid4()), "file", str(path))
    attempts = []
    failed = threading.Event()
    drained = threading.Event()

    class Probe:
        def deliver(self, input_id, rows):
            assert input_id == spec.source_id
            attempts.append([(r["origin_offset"], r["delivery_id"]) for r in rows])
            if not failed.is_set():
                failed.set()
                raise ingest.IngestUnavailable("synthetic outage")
            return len(rows)

        def ack(self, tag, rows):
            drained.set()

    probe = Probe()
    args = spec, tmp_path, probe.deliver, probe.ack
    with local_receiver(*args, case="windows-recovery") as config, tail(
            fluent, tmp_path, config, os.environ):
        assert failed.wait(10)
        time.sleep(0.5)
        assert not drained.is_set()
        assert 0 < _queue_bytes(tmp_path) <= 16 * 1024 * 1024
    before = _file_cursor(tmp_path)
    assert before["files"][0]["offset"] == len(attempts[0]) * 5 < path.stat().st_size
    with local_receiver(*args, case="windows-recovery", drain=True) as config, tail(
            fluent, tmp_path, config, os.environ):
        assert drained.wait(15)
        time.sleep(1)
        assert _queue_bytes(tmp_path) == 0
    assert _file_cursor(tmp_path) == before
    assert len(attempts) == 2 and attempts[0] == attempts[1]
    assert len({key for _, key in attempts[0]}) == len(attempts[0])


@pytest.mark.parametrize("kind", ["file", "glob"])
@pytest.mark.parametrize("flush", ["0.1", "0.7", "1.0", "1.5", "1.8"])
def test_native_sparse_long_line_from_nonzero_cursor(fluent, tmp_path, kind, flush):
    """Measure append to local Secure Forward ACK, without contacting any server."""
    from windows_ingest_performance import (
        _file_cursor,
        _queue_bytes,
        tail,
    )
    from windows_ingest_variants import FINAL_FLUSH

    path = tmp_path / "sparse 1.log"
    path.write_bytes(b"same\nsame\n")
    selector = path if kind == "file" else tmp_path / "sparse *.log"
    spec = SourceSpec(str(uuid4()), kind, str(selector))
    confirmed = []
    signal = threading.Event()

    def ack(tag, rows):
        instant = time.monotonic()
        confirmed.extend((instant, row) for row in rows)
        signal.set()

    def wait_for_ack(count, end):
        assert signal.wait(15)
        signal.clear()
        deadline = time.monotonic() + 10
        while _queue_bytes(tmp_path) != 0:
            assert time.monotonic() < deadline
            time.sleep(0.05)
        assert len(confirmed) == count
        assert _file_cursor(tmp_path)["files"][0]["offset"] == end

    cases = {"0.1": "reuse", "0.7": "windows-trial", "1.0": "windows-faster", "1.5": "windows-paced",
             "1.8": "windows-dense"}
    case = "windows-final" if flush == FINAL_FLUSH else cases[flush]
    with local_receiver(spec, tmp_path, lambda source, rows: len(rows), ack, case=case) as config:
        assert f"    Flush {flush}\n" in config
        with tail(fluent, tmp_path, config, os.environ):
            wait_for_ack(2, 10)
        assert _file_cursor(tmp_path)["files"][0]["offset"] == 10
        delays = []
        value = "Я" * 75_000
        with tail(fluent, tmp_path, config, os.environ):
            for count, text in enumerate((value, "same"), start=3):
                time.sleep(2.1)  # Keep the input idle beyond every compared flush interval.
                data = (text + "\n").encode()
                with path.open("ab") as stream:
                    started = time.monotonic()
                    stream.write(data)
                    stream.flush()
                    os.fsync(stream.fileno())
                wait_for_ack(count, path.stat().st_size)
                delays.append(confirmed[-1][0] - started)
    rows = [row for _, row in confirmed]
    assert [row["log"] for row in rows] == ["same", "same", value, "same"]
    assert [row["origin_offset"] for row in rows] == [0, 5, 10, 150011]
    assert all(Path(row["origin_path"]) == path for row in rows)
    assert len({row["delivery_id"] for row in rows}) == 4
    print(f"Sparse {kind} Flush={flush} resumed=10 long_s={delays[0]:.6f} short_s={delays[1]:.6f}")
