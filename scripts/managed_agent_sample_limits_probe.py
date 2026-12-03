"""Check real bounded file sampling without a working Fluent Bit cursor."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from managed_agent import sample as sample_module
from managed_agent.fluent_config import SourceSpec
from managed_agent.sample import MAX_CONTENT_BYTES, collect


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", type=Path, required=True)
    args = parser.parse_args()
    run = args.run.resolve(strict=True)
    project = Path(__file__).resolve().parent.parent
    if not run.is_relative_to(project / ".test_runs" / "runs"):
        raise ValueError("sample probe requires isolated run directory")
    root = run / ("sample-limits-" + uuid4().hex)
    root.mkdir()
    try:
        source_id = str(uuid4())
        empty = root / "empty.log"
        empty.write_bytes(b"")
        records, size, reason = collect(SourceSpec(source_id, "file",
                                                   str(empty), "test"))
        if records or size or reason != "end_of_available_history":
            raise AssertionError("empty source was not distinguished")
        many = root / "many.log"
        many.write_text("x\n" * 200, encoding="utf-8")
        records, size, reason = collect(SourceSpec(source_id, "file",
                                                   str(many), "test"))
        if len(records) != 100 or size != 100 or reason != "record_limit":
            raise AssertionError("sample record limit failed")
        huge = root / "huge.log"
        huge.write_bytes(b"x" * (MAX_CONTENT_BYTES + 2))
        records, size, reason = collect(SourceSpec(source_id, "file",
                                                   str(huge), "test"))
        if records or size or reason != "content_limit":
            raise AssertionError("sample byte limit failed")
        for index in range(2):
            (root / f"group-{index}.log").write_text(f"g{index}\n",
                                                       encoding="utf-8")
        records, size, _ = collect(SourceSpec(source_id, "glob",
                                              str(root / "group-*.log"), "test"))
        if records != ["g0", "g1"] or size != 4:
            raise AssertionError("glob sample failed")
        if list(root.rglob("*.db")):
            raise AssertionError("sample created a working cursor")
        barrier = threading.Barrier(2)
        published: list[dict[str, bytes]] = []
        lock = threading.Lock()
        original_producer = sample_module.Producer

        class CaptureProducer:
            def __init__(self, _config: dict):
                barrier.wait(timeout=5)

            def produce(self, _topic: str, _value: bytes, *, headers: dict,
                        on_delivery) -> None:
                with lock:
                    published.append(headers)
                on_delivery(None, None)

            def poll(self, _timeout: float) -> None:
                return None

        sample_module.Producer = CaptureProducer
        try:
            spec = SourceSpec(source_id, "glob", str(root / "group-*.log"), "test")
            identities = [(str(uuid4()), str(uuid4())) for _ in range(2)]
            with ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(
                    lambda pair: sample_module.run_sample(
                        spec, draft_id=pair[0], sample_run_id=pair[1],
                        topic="test", producer_config={}), identities))
        finally:
            sample_module.Producer = original_producer
        actual = [(header["draft_id"].decode(),
                   header["sample_run_id"].decode()) for header in published]
        if (len(published) != 4 or any(result["count"] != 2 for result in results)
                or any(actual.count(pair) != 2 for pair in identities)):
            raise AssertionError("parallel samples mixed draft or run IDs")
        print("Managed sample limits=" + json.dumps({
            "empty": True, "record_limit": 100,
            "content_limit_bytes": MAX_CONTENT_BYTES,
            "glob_records": len(records), "work_cursor_created": False,
            "parallel_draft_run_isolation": True}))
    finally:
        shutil.rmtree(root)


if __name__ == "__main__":
    main()
