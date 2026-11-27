"""Generate a repeatable, entirely synthetic IIS W3C test log."""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUTPUT = PROJECT_ROOT / "scripts" / "fixtures" / "iis_w3c_3000.log"
DEFAULT_START = datetime(2026, 10, 18, tzinfo=timezone.utc)
FIELDS = (
    "date time s-ip cs-method cs-uri-stem cs-uri-query s-port cs-username "
    "c-ip cs(User-Agent) sc-status sc-substatus sc-win32-status time-taken"
)
NORMAL_PATHS = ("/", "/login", "/account", "/api/session", "/health", "/static/app.js")


def line_for(index: int, start: datetime, interval_ms: int) -> str:
    occurred_at = start + timedelta(milliseconds=index * interval_ms)
    unusual = 2400 <= index % 3000 < 2500
    if unusual:
        client = f"203.0.113.{1 + index % 200}"
        path = f"/admin/{index % 80}"
        status = 503 if index % 4 == 0 else 404
        duration_ms = 3500 + index % 1200
    else:
        client = f"198.51.100.{1 + index % 16}"
        path = NORMAL_PATHS[index % len(NORMAL_PATHS)]
        status = 200 if index % 25 else 401
        duration_ms = 25 + index % 180

    method = "POST" if path in ("/login", "/api/session") else "GET"
    return (
        f"{occurred_at:%Y-%m-%d %H:%M:%S} 192.0.2.10 {method} {path} "
        f"rid={index:08d} 443 - {client} SyntheticClient/1.0 "
        f"{status} 0 0 {duration_ms}\n"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--rows", type=int, default=3000)
    parser.add_argument("--start", default=DEFAULT_START.isoformat())
    parser.add_argument("--interval-ms", type=int, default=7200)
    args = parser.parse_args()

    if args.rows < 1 or args.interval_ms < 1:
        parser.error("--rows and --interval-ms must be positive")
    if args.output is None and (
        args.rows != 3000
        or args.start != DEFAULT_START.isoformat()
        or args.interval_ms != 7200
    ):
        parser.error("--output is required when changing the fixed 3000-row fixture")
    try:
        start = datetime.fromisoformat(args.start.replace("Z", "+00:00"))
    except ValueError as error:
        parser.error(f"invalid --start: {error}")
    if start.tzinfo is None:
        parser.error("--start must include a time zone")
    start = start.astimezone(timezone.utc)

    output = (args.output or DEFAULT_OUTPUT).resolve()
    if not output.is_relative_to(PROJECT_ROOT):
        parser.error("--output must be inside the project")
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8", newline="\n") as stream:
        stream.write("#Software: Synthetic IIS W3C test fixture\n")
        stream.write("#Version: 1.0\n")
        stream.write(f"#Date: {start:%Y-%m-%d %H:%M:%S}\n")
        stream.write(f"#Fields: {FIELDS}\n")
        for index in range(args.rows):
            stream.write(line_for(index, start, args.interval_ms))


if __name__ == "__main__":
    main()
