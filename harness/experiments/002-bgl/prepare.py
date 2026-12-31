"""Build the agent input and a separate, window-level key for Loghub BGL."""

import argparse
import csv
import hashlib
import json
import re
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from zipfile import ZipFile

ARCHIVE_SHA256 = "d67fd82a711aea0157a9b83175892c6ee60e384a2ddf5bc51f39118453816da8"
ROW_COUNT = 4_747_963
WINDOW = 900
MISSING = {"-", "NULL", "UNKNOWN_LOCATION"}
NODE = re.compile(r"R[A-Za-z0-9:-]+")
COMPONENTS = {
    "KERNEL", "APP", "MMCS", "LINKCARD", "BGLMASTER",
    "DISCOVERY", "HARDWARE", "MONITOR", "CMCS", "SERV_NET",
}
LEVELS = {"INFO", "WARNING", "ERROR", "SEVERE", "FATAL", "FAILURE"}


def iso(second):
    return datetime.fromtimestamp(second, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse(line):
    line = line.rstrip(b"\r\n")
    parts = line.split(None, 9)
    timestamp = int(parts[1])
    node = parts[3].decode("ascii")
    if node in MISSING:
        node = "UNKNOWN"
    elif not NODE.fullmatch(node):
        raise ValueError("Unexpected node format")
    # Some RAS lines omit the repeated node. Never treat severity as component.
    component = provider = level = "UNKNOWN"
    # A few damaged records have free text directly after the timestamp.
    # Keep that text, without guessing a component or using the alert label.
    for index in (6, 5):
        if parts[index] in (b"RAS", b"NULL"):
            provider = parts[index].decode("ascii")
            component = parts[index + 1].decode("ascii")
            if component not in COMPONENTS:
                raise ValueError("Unexpected component")
            level = parts[index + 2].decode("ascii")
            if level not in LEVELS:
                raise ValueError(f"Unexpected log level {level!r}")
            body = parts[9:] if index == 6 else line.split(None, 8)[8:]
            break
    else:
        body = line.split(None, 5)[5:]
    text = body[0].decode("utf-8", errors="backslashreplace") if body else ""
    text = text.replace("\x00", "\\x00")
    return timestamp, node, component, provider, level, text, parts[0] != b"-"


def prepare(archive, output, full):
    with archive.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != ARCHIVE_SHA256:
            raise ValueError("Expected the original BGL.zip from Loghub, Zenodo 8196385")
    output.mkdir(exist_ok=False, parents=True)
    (output / "input").mkdir()
    (output / "reference").mkdir()
    totals, positives = Counter(), Counter()
    prev, first, unknown, missing = -1, None, 0, 0
    empty_text = max_bytes = 0
    filename = "BGL-full.jsonl" if full else "BGL.jsonl"
    source_hash = hashlib.sha256()
    with ZipFile(archive) as z, z.open("BGL.log") as lines, (
        output / "input" / filename
    ).open("xb") as target:
        for i, line in enumerate(lines, 1):
            t, node, component, provider, level, text, alert = parse(line)
            if t < prev:
                raise ValueError(f"Unordered timestamp at row {i}")
            if t != prev:
                stamp = iso(t)
                prev = t
            if first is None:
                first = t
            start = t - t % WINDOW
            totals[start] += 1
            if alert:
                positives[start] += 1
            unknown += component == "UNKNOWN"
            missing += node == "UNKNOWN"
            record = {"ts": stamp, "node": node, "component": component}
            if full:
                if text in ("", "-"):
                    text = "[no message]"
                    empty_text += 1
                record.update(provider=provider, level=level, message=text)
            payload = json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"
            max_bytes = max(max_bytes, len(payload))
            target.write(payload)
            source_hash.update(payload)
    if sum(totals.values()) != ROW_COUNT:
        raise ValueError("Incomplete BGL input")
    with (output / "reference" / "windows.csv").open("x", encoding="ascii", newline="") as stream:
        out = csv.writer(stream)
        out.writerow(["start_utc", "events", "alert_events", "has_alert", "phase"])
        nonempty = sorted(totals)
        anchor, warm_end = nonempty[1], nonempty[512] + WINDOW
        calibration_end = warm_end + 14 * 86400
        for start in range(nonempty[0], nonempty[-1] + WINDOW, WINDOW):
            if start < anchor or start == nonempty[-1]:
                phase = "edge"
            elif not totals[start]:
                phase = "empty"
            elif start < warm_end:
                phase = "warmup"
            elif start < calibration_end:
                phase = "calibration"
            else:
                phase = "test"
            out.writerow([iso(start), totals[start], positives[start], int(positives[start] > 0), phase])
    print(json.dumps(dict(rows=ROW_COUNT, first=iso(first), last=iso(prev),
                          anchor=iso(anchor), warm_end=iso(warm_end),
                          calibration_end=iso(calibration_end), test_end=iso(nonempty[-1]),
                          unknown_component=unknown, unknown_node=missing,
                          empty_text=empty_text, max_bytes=max_bytes,
                          input_sha256=source_hash.hexdigest()), indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("output", type=Path, help="New directory for an independent source and reference")
    parser.add_argument("--full", action="store_true", help="Include subsystem, severity and message for 3A and 3B")
    args = parser.parse_args()
    prepare(args.archive, args.output, args.full)
