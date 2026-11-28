"""Repeatable small Zstandard level comparison for ECS archive frames.

Run: python -B scripts/benchmark_archive_codec.py
"""

import json
import random
import time
from datetime import UTC, datetime, timedelta

import zstandard


def sample() -> bytes:
    randomizer = random.Random(48)
    start = datetime(2026, 1, 1, tzinfo=UTC)
    rows = []
    for index in range(5000):
        row = {
            "id": f"00000000-0000-4000-8000-{index:012x}",
            "source_identity": "10000000-0000-4000-8000-000000000001",
            "ecs_data": {
                "@timestamp": (start + timedelta(seconds=index)).isoformat(),
                "event": {"action": randomizer.choice(["login", "logout", "denied"])},
                "source": {"ip": f"192.0.2.{randomizer.randint(1, 254)}"},
                "message": f"Synthetic IIS request {index % 32}: status {index % 5}",
            },
            "raw": f"2026-01-01 GET /item/{index % 64} {index % 5} " + "agent=synthetic " * 8,
        }
        rows.append(json.dumps(row, separators=(",", ":"), sort_keys=True).encode())
    return b"\n".join(rows)


def main() -> None:
    payload = sample()
    print(f"synthetic_ecs_bytes={len(payload)}")
    for level in (1, 3, 6, 9):
        compressor = zstandard.ZstdCompressor(level=level)
        decoder = zstandard.ZstdDecompressor()
        compressed = compressor.compress(payload)
        assert decoder.decompress(compressed, max_output_size=len(payload)) == payload
        start = time.perf_counter()
        for _ in range(20):
            compressor.compress(payload)
        elapsed = time.perf_counter() - start
        print(
            f"level={level} compressed_bytes={len(compressed)} "
            f"ratio={len(payload) / len(compressed):.3f} "
            f"encode_mib_per_s={len(payload) * 20 / elapsed / 1048576:.1f}"
        )


if __name__ == "__main__":
    main()
