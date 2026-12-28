"""Real pipe/process fault regressions; no Java/database needed."""

import struct
import sys
import threading
import time

import pytest

from app.adapters import model_runtime
from app.detection.active_models import ActiveModels
from app.detection.contracts import DetectionError, ModelConfig, StaleCandidate
from app.detection.model_rpc import MAX_FRAME, read_frame, write_frame


def test_cache_requires_exact_confirmation_and_evicts():
    from dataclasses import asdict
    from types import SimpleNamespace

    cache = ActiveModels()
    model = SimpleNamespace(config=ModelConfig(dimensions=12))
    fields = {"config": asdict(model.config), "keys": list("abcdefghijkl"), "rule_hash": "rule"}
    expected = {**fields, "detector": "a", "revision": 0, "generation": 2, "index": 3,
                "owner": "worker", "owner_generation": 1, "entity": None, "checksum": "before"}
    target = {"revision": 1, "entity": "key"}
    request = {**fields, "expected": expected, "target": target, "token": "calculation"}
    confirmed = {**expected, **target, "checksum": "after"}
    answer = {"action": "confirm", "token": "calculation", "confirmed": confirmed}
    next_step = {**request, "expected": confirmed, "target": {"revision": 2}}
    cache.stage(request, model, "after", ("mapper", "snapshot"))
    with pytest.raises(DetectionError, match="stale_detector_candidate"):
        cache.finish(answer)
    assert not cache.ready

    def failed(mapper, state):
        assert (mapper, state) == ("mapper", "snapshot")
        raise DetectionError("checkpoint_updates")

    model.normalize = failed
    cache.stage(request, model, "after", ("mapper", "snapshot"))
    with pytest.raises(DetectionError, match="checkpoint_updates"):
        cache.prepare_reuse()
    assert cache.pending is None and not cache.finish(answer)["accepted"]
    model.normalize = lambda *args: None
    cache.stage(request, model, "after", ("mapper", "snapshot"))
    assert cache.prepare_reuse() == request["token"]
    assert not cache.ready
    assert cache.finish(answer)["accepted"]
    assert cache.begin(next_step) is model
    cache.stage(request, model, "after")
    assert cache.begin(next_step) is None
    assert cache.finish(answer) == {"accepted": False}
    cache.stage(request, model, "after")
    assert not cache.finish({**answer, "token": "old"})["accepted"]
    with pytest.raises(DetectionError, match="stale_detector_candidate"):
        cache.finish({**answer, "confirmed": expected})
    for key in ("owner", "owner_generation", "generation", "index", "entity", "checksum"):
        cache.stage(request, model, "after")
        assert cache.finish(answer)["accepted"]
        assert cache.begin({**next_step, "expected": {**confirmed, key: "changed"}}) is None
    for index in range(5):
        state = {**expected, "detector": index}
        assert cache.begin({**request, "expected": state}) is None
        cache.stage({**request, "expected": state}, model, "after")
        assert cache.finish({**answer, "confirmed": {**confirmed, "detector": index}})["accepted"]
    assert list(cache.ready) == [2, 3, 4]
    assert cache.begin({**next_step, "expected": {**confirmed, "detector": 4}}) is model
    assert cache.begin({**next_step, "expected": {**confirmed, "detector": 4}}) is None


@pytest.mark.parametrize("outcome", ["confirm", "discard", "mismatch", "late", "failure", "orphan"])
def test_native_restore_is_private_until_receipt_and_join(outcome):
    from concurrent.futures import ThreadPoolExecutor
    from dataclasses import asdict
    from types import SimpleNamespace

    cache = ActiveModels()
    entered, release = threading.Event(), threading.Event()

    def normalize(mapper, state):
        assert (mapper, state) == ("mapper", "snapshot")
        entered.set()
        assert release.wait(5)
        if outcome == "failure":
            raise DetectionError("checkpoint_updates")

    model = SimpleNamespace(config=ModelConfig(dimensions=1), normalize=normalize)
    fields = {"config": asdict(model.config), "keys": ["x"], "rule_hash": "rule"}
    expected = {**fields, "detector": "a", "revision": 0}
    confirmed = {**expected, "revision": 1, "checksum": "new"}
    request = {**fields, "expected": expected, "target": {"revision": 1}, "token": "token"}
    receipt = {"action": "confirm", "token": "token", "confirmed": confirmed}
    with ThreadPoolExecutor(max_workers=1) as executor:
        cache.stage(request, model, "new", ("mapper", "snapshot"))
        cache.prepare_reuse(executor)
        try:
            assert entered.wait(2)
            if outcome == "mismatch":
                with pytest.raises(DetectionError, match="stale_detector_candidate"):
                    cache.finish({**receipt, "confirmed": expected})
            elif outcome == "late":
                assert not cache.finish({**receipt, "token": "other"})["accepted"]
            elif outcome != "orphan":
                action = "discard" if outcome == "discard" else "confirm"
                assert cache.finish({**receipt, "action": action})["accepted"]
            assert not cache.ready
        finally:
            release.set()
        if outcome != "orphan":
            assert (cache.settle() is None) == (outcome == "failure")
        borrowed = cache.begin({**fields, "expected": confirmed, "target": {"revision": 2}})
        assert borrowed is (model if outcome == "confirm" else None)
        assert not cache.ready and cache.pending is None and cache.preparation is None
        assert not cache.finish(receipt)["accepted"]


REPLY = """
from app.detection.model_rpc import read_frame, write_frame
import sys,time,struct
r=read_frame(sys.stdin.buffer)
reply={'id':r['id'],'action':r['action'],'response':{'checkpoint':{}},'timings':{}}
"""


@pytest.mark.parametrize("fault", ["eof", "corrupt", "oversize", "wrong_id", "wrong_action",
    "wrong_payload", "wrong_timings", "timeout", "blocked_write", "cancel", "close"])
def test_fault_reaps_process_and_io_then_valid_request(monkeypatch, fault):
    children = []
    original = model_runtime.subprocess.Popen
    suffix = {
        "eof": "sys.exit(0)",
        "corrupt": "sys.stdout.buffer.write(struct.pack('!I',1)+b'{');sys.stdout.buffer.flush()",
        "oversize": f"sys.stdout.buffer.write(struct.pack('!I',{MAX_FRAME + 1}));sys.stdout.buffer.flush()",
        "wrong_id": "reply['id']='wrong';write_frame(sys.stdout.buffer,reply)",
        "wrong_action": "reply['action']='advance';write_frame(sys.stdout.buffer,reply)",
        "wrong_payload": "reply['response']={'junk':1};write_frame(sys.stdout.buffer,reply)",
        "wrong_timings": "reply['timings']={'secret':'hidden'};write_frame(sys.stdout.buffer,reply)",
        "timeout": "time.sleep(60)", "cancel": "time.sleep(60)", "close": "time.sleep(60)",
    }
    def launch(*args, **kwargs):
        if not children:
            code = "import time;time.sleep(60)" if fault == "blocked_write" else REPLY + suffix[fault]
        else:
            code = REPLY + "write_frame(sys.stdout.buffer,reply);time.sleep(60)"
        child = original([sys.executable, "-B", "-c", code], **kwargs)
        children.append(child)
        return child
    monkeypatch.setattr(model_runtime.subprocess, "Popen", launch)
    monkeypatch.setattr(model_runtime, "MODEL_TIMEOUT", .6)
    runtime = model_runtime.ModelRuntime()
    cancel = threading.Event()
    timer = None
    if fault in {"cancel", "close"}:
        timer = threading.Timer(.25, cancel.set if fault == "cancel" else runtime.close)
        timer.start()
    try:
        started = time.monotonic()
        with pytest.raises((DetectionError, StaleCandidate)):
            runtime.invoke({"action": "warmup", "input": "x" * (2 * 1024**2)}, cancel)
        assert time.monotonic() - started < 4
        assert children and children[0].poll() is not None
        assert children[0].stdin.closed and children[0].stdout.closed
        assert not any(t.name == "model-rpc" for t in threading.enumerate())
        cancel.clear()
        if fault == "close":
            with pytest.raises(StaleCandidate):
                runtime.invoke({"action": "warmup"})
            runtime = model_runtime.ModelRuntime()  # fresh owner only
        monkeypatch.setattr(model_runtime, "MODEL_TIMEOUT", 5)
        assert runtime.invoke({"action": "warmup"}) == {"checkpoint": {}}
    finally:
        runtime.close()
        if timer is not None:
            timer.join()
    assert all(child.poll() is not None for child in children)
    assert not any(t.name == "model-rpc" for t in threading.enumerate())


def test_lazy_cancel_and_only_one_in_flight(monkeypatch):
    original = model_runtime.subprocess.Popen
    children = []
    entered = threading.Event()
    def launch(*args, **kwargs):
        child = original([sys.executable, "-c", "import time;time.sleep(60)"], **kwargs)
        children.append(child)
        entered.set()
        return child
    monkeypatch.setattr(model_runtime.subprocess, "Popen", launch)
    runtime, cancel = model_runtime.ModelRuntime(), threading.Event()
    assert runtime.pid is None and not children
    cancel.set()
    with pytest.raises(StaleCandidate):
        runtime.invoke({"action": "warmup"}, cancel)
    assert not children
    cancel.clear()
    errors = []
    def invoke():
        try:
            runtime.invoke({"action": "warmup"}, cancel)
        except StaleCandidate:
            errors.append("cancelled")
    thread = threading.Thread(target=invoke)
    thread.start()
    try:
        assert entered.wait(5)
        with pytest.raises(DetectionError, match="model_request_in_flight"):
            runtime.invoke({"action": "warmup"})
        runtime.close()
    finally:
        runtime.close()
        thread.join(timeout=3)
    assert errors == ["cancelled"] and not thread.is_alive()
    assert len(children) == 1 and children[0].poll() is not None


def test_framing_partial_io_and_limits(monkeypatch):
    import io

    from app.detection import model_rpc
    class ShortIO(io.BytesIO):
        def write(self, data): return super().write(data[:3])
        def read(self, size): return super().read(min(size, 2))
    stream = ShortIO()
    value = {"id": "a", "text": "\u041f\u0440\u0438\u0432\u0435\u0442"}
    write_frame(stream, value)
    stream.seek(0)
    assert read_frame(stream) == value
    monkeypatch.setattr(model_rpc, "MAX_FRAME", 32)
    with pytest.raises(DetectionError, match="model_frame_bytes"):
        write_frame(io.BytesIO(), {"input": "x" * 33})
    with pytest.raises(DetectionError, match="model_frame_bytes"):
        read_frame(io.BytesIO(struct.pack("!I", 33)))
