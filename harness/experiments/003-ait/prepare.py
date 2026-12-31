"""Reproduce the eight AIT-LDS inputs without loading labels or IDS outputs."""

import argparse
import hashlib
import json
import re
import struct
import time
import zlib
from datetime import datetime, timezone
from http.client import IncompleteRead
from pathlib import Path
from urllib.request import Request, urlopen
from zipfile import ZipFile

RECORD = "https://zenodo.org/records/5789064/files/"
SOURCES = ("apache", "audit", "dns", "vpn")
STANDS = ("fox", "russellmitchell")
AUDIT = re.compile(rb"^type=\S+ msg=audit\((\d+)\.(\d{3}):\d+\):")


def fetch(url, start, end):
    """Fetch only the requested slice. Never fall back to a multi-GB download."""
    request = Request(url, headers={
        "Range": f"bytes={start}-{end}", "Accept-Encoding": "identity",
    })
    for attempt in range(3):
        try:
            with urlopen(request, timeout=60) as response:
                prefix = f"bytes {start}-{end}/"
                if response.status != 206 or not response.headers.get("Content-Range", "").startswith(prefix):
                    raise ValueError("Expected HTTP 206 with the requested byte range")
                data = response.read(end - start + 2)
                if len(data) != end - start + 1:
                    raise IOError("Incomplete ZIP range")
                return data
        except (OSError, IncompleteRead):
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)


def download(entry):
    url = RECORD + entry["stand"] + ".zip"
    start = entry["offset"]
    stop = start + entry["compressed"] + 257
    block = b"".join(
        fetch(url, i, min(i + 500_000, stop) - 1)
        for i in range(start, stop, 500_000)
    )
    name_len, extra_len = struct.unpack_from("<HH", block, 26)
    name = block[30:30 + name_len].decode("utf-8")
    if block[:4] != b"PK\x03\x04" or name != entry["file"] or block[8:10] != b"\x08\x00":
        raise ValueError(f"Unexpected ZIP member at {start}")
    pos = 30 + name_len + extra_len
    decoder = zlib.decompressobj(-15)
    data = decoder.decompress(block[pos:pos + entry["compressed"]], entry["size"] + 1)
    if not decoder.eof or decoder.unused_data:
        raise ValueError(f"Invalid compressed data for {name}")
    return data


def read(entry, archives):
    if archives is None:
        data = download(entry)
    else:
        with ZipFile(archives / (entry["stand"] + ".zip")) as archive:
            with archive.open(entry["file"]) as member:
                data = member.read(entry["size"] + 1)
    if (len(data) != entry["size"] or hashlib.sha256(data).hexdigest() != entry["sha256"]
            or not data.endswith(b"\n") or data.count(b"\n") != entry["rows"]):
        raise ValueError(f"Unexpected file content for {entry['file']}")
    return data


def audit_line(line):
    match = AUDIT.match(line)
    if not match:
        raise ValueError("Unexpected audit timestamp")
    utc = datetime.fromtimestamp(int(match[1]), timezone.utc)
    return utc.strftime("%Y-%m-%dT%H:%M:%S").encode("ascii") + b"." + match[2] + b"Z " + line


def prepare(output, archives, source):
    entries = json.loads(Path(__file__).with_name("files.json").read_text(encoding="utf-8"))
    chosen = SOURCES if source == "all" else (source,)
    output.mkdir(parents=True, exist_ok=False)
    for stand in STANDS:
        for kind in chosen:
            name = f"{stand}-{kind}.log"
            parts = [e for e in entries if (e["stand"], e["source"]) == (stand, kind)]
            if not parts:
                raise ValueError(f"No inputs for {name}")
            manifest = []
            offset = 0
            with (output / (name + ".part")).open("xb") as target:
                for entry in parts:
                    data = read(entry, archives)
                    if kind == "audit":
                        data = b"".join(audit_line(line) for line in data.splitlines(keepends=True))
                    written = target.write(data)
                    manifest.append({"member": entry["file"], "first_line": offset + 1,
                                     "last_line": offset + entry["rows"],
                                     "first_byte": target.tell() - written})
                    offset += entry["rows"]
            with (output / (name + ".map.json")).open("x", encoding="utf-8") as index:
                json.dump(manifest, index, indent=2)
                index.write("\n")
            (output / (name + ".part")).rename(output / name)
            print(name, offset, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="New directory for the agent inputs")
    parser.add_argument("--source", choices=(*SOURCES, "all"), default="apache")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--archives", type=Path, help="Directory with the two original ZIP files")
    mode.add_argument("--download", action="store_true", help="Read selected ranges from Zenodo")
    args = parser.parse_args()
    prepare(args.output, args.archives, args.source)
