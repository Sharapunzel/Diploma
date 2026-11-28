"""Opt-in, bounded timing summaries for isolated ingest measurements."""

from __future__ import annotations

import json
import logging
from collections import Counter, deque
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from datetime import UTC, datetime
from statistics import median
from threading import RLock
from time import monotonic, perf_counter_ns
from uuid import UUID

# The API runs under Uvicorn's default logging config, which attaches a stderr
# handler to "uvicorn" but leaves the application logger without a handler.
# Use that existing handler so opt-in measurements reach docker compose logs.
LOGGER = logging.getLogger("uvicorn.error")
MAX_SAMPLES_PER_STAGE = 1024
SUMMARY_INTERVAL_SECONDS = 10.0
SUMMARY_RECORD_LIMIT = 100
_NOOP_SPAN = nullcontext()


class _Stage:
    def __init__(self) -> None:
        self.count = 0
        self.total_ns = 0
        self.maximum_ns = 0
        self.samples: deque[int] = deque(maxlen=MAX_SAMPLES_PER_STAGE)

    def add(self, duration_ns: int) -> None:
        self.count += 1
        self.total_ns += duration_ns
        self.maximum_ns = max(self.maximum_ns, duration_ns)
        self.samples.append(duration_ns)

    def summary(self) -> dict[str, int | float]:
        values = sorted(self.samples)
        return {
            "count": self.count,
            "sample_count": len(values),
            "mean_ms": round(self.total_ns / self.count / 1_000_000, 3),
            "p50_ms": round(median(values) / 1_000_000, 3),
            "p95_ms": round(values[max(0, (95 * len(values) + 99) // 100 - 1)] / 1_000_000, 3),
            "max_ms": round(self.maximum_ns / 1_000_000, 3),
        }


class IngestTiming:
    """Bounded summaries shared by a source owner and its DB tasks."""

    def __init__(self, source_id: UUID) -> None:
        self.source_id = str(source_id)
        self._lock = RLock()
        self._started = monotonic()
        self._stages: dict[str, _Stage] = {}
        self._outcomes: Counter[str] = Counter()
        self._records = 0

    def record(self, stage: str, duration_ns: int) -> None:
        if duration_ns < 0:
            raise ValueError("duration_ns must be nonnegative")
        with self._lock:
            self._stages.setdefault(stage, _Stage()).add(duration_ns)

    def completed(self, outcome: str) -> None:
        with self._lock:
            self._outcomes[outcome] += 1
            self._records += 1
            self.flush()

    def flush(self, *, force: bool = False) -> None:
        with self._lock:
            elapsed = monotonic() - self._started
            if not self._stages and not self._outcomes:
                return
            if not force and self._records < SUMMARY_RECORD_LIMIT and elapsed < SUMMARY_INTERVAL_SECONDS:
                return
            summary = {
                "source_id": self.source_id,
                "observed_at": datetime.now(UTC).isoformat(),
                "window_seconds": round(elapsed, 3),
                "records": self._records,
                "outcomes": dict(sorted(self._outcomes.items())),
                "stages": {name: item.summary() for name, item in sorted(self._stages.items())},
            }
            LOGGER.info("ingest_benchmark_timing %s", json.dumps(summary, separators=(",", ":")))
            self._stages.clear()
            self._outcomes.clear()
            self._records = 0
            self._started = monotonic()


@contextmanager
def _measured(timing: IngestTiming, stage: str) -> Iterator[None]:
    started = perf_counter_ns()
    try:
        yield
    finally:
        timing.record(stage, perf_counter_ns() - started)


def span(timing: IngestTiming | None, stage: str):
    """Keep the disabled path free of clock calls and stored observations."""
    return _measured(timing, stage) if timing is not None else _NOOP_SPAN
