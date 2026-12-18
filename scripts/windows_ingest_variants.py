"""Reproduce the Windows 0.1.10 file input without running an installed service.

The MSI supplies Fluent Bit and its DLL. The isolated profile runs the Python
receiver and client, using a fresh HTTPS client per group for the old release.
"""

from __future__ import annotations

import re
from pathlib import Path

from managed_agent.fluent_config import SourceSpec, render
from managed_agent.ingest import IngestClient

FINAL_FLUSH = "0.7"
_ORIGINAL = {"windows-baseline", "base", "off", "buffer", "two", "reuse"}
_CANDIDATE = {"windows-final", "windows-recovery", "windows-observer"}
_TRIAL_FLUSH = {
    "windows-dense": "1.8", "windows-paced": "1.5", "windows-faster": "1.0",
    "windows-load": "0.5", "windows-load-peer": "0.5", "windows-six": "0.5",
    "windows-six-peer": "0.5", "windows-trial": "0.7",
}


def render_baseline(spec: SourceSpec, *, state_dir: Path, ca_file: Path,
                    shared_key: str, receiver_port: int) -> str:
    """Pinned Windows Tail output from 0.1.10 (fluent_config.py blob b03e2458)."""
    spec.validate(windows=True)
    if spec.kind not in {"file", "glob"}:
        raise ValueError("the comparison requires Windows Tail")
    if not re.fullmatch(r"[0-9a-f]{64}", shared_key) or not 1024 <= receiver_port <= 65535:
        raise ValueError("invalid local receiver configuration")
    if any(c in str(path) for path in (state_dir, ca_file) for c in "\r\n\x00"):
        raise ValueError("invalid state path")
    state = state_dir.as_posix()
    path = Path(spec.selector)
    selector = str(path) if spec.kind == "glob" else path.as_posix()
    return f"""[SERVICE]
    Flush 0.1
    Grace 3
    Log_Level info
    Storage.Path {state}/storage
    Storage.Sync full
    Storage.Max_Chunks_Up 1

[INPUT]
    Name tail
    Path {selector}
    DB {state}/cursor.db
    DB.Sync full
    Read_from_Head {'On' if spec.read_from_head else 'Off'}
    Refresh_Interval {spec.refresh_interval}
    Rotate_Wait {spec.rotate_wait}
    Path_Key __diploma_path
    Offset_Key __diploma_offset
    Buffer_Max_Size 2M
    Skip_Long_Lines On
    Truncate_Long_Lines Off
    Windows.Path_Encoding utf8
    Tag {spec.tag}
    Storage.Type filesystem
    Storage.Pause_On_Chunks_Overlimit On

[FILTER]
    Name record_modifier
    Match {spec.tag}
    Uuid_key delivery_id

[OUTPUT]
    Name forward
    Match {spec.tag}
    Host 127.0.0.1
    Port {receiver_port}
    Require_ack_response On
    Workers 1
    Retry_Limit False
    tls On
    tls.verify On
    tls.verify_hostname On
    tls.vhost localhost
    tls.ca_file {ca_file.as_posix()}
    Shared_Key {shared_key}
    Self_Hostname {spec.tag}.local
"""


def _check_https(delivery: IngestClient, spec: SourceSpec, *, reuse: bool) -> None:
    """Exercise the actual work-client lifetime twice without sending data."""
    server = delivery.state.get("server")
    ca = delivery.state.get("ca_path")
    source = delivery.state.source(spec.source_id)
    if not server or not ca or source is None or source[0] != spec:
        raise RuntimeError("Missing or inconsistent test input registration")
    args = server, Path(ca), spec.source_id, "work"
    try:
        with delivery._connection(*args) as first:
            pass
        with delivery._connection(*args) as second:
            if (first is second) != reuse or first.is_closed == reuse or second.is_closed:
                raise RuntimeError("Unexpected HTTPS client reuse between groups")
    finally:
        delivery.close()
    if not first.is_closed or not second.is_closed:
        raise RuntimeError("HTTPS preflight left an open client")


def _settings(config: str) -> dict[tuple[str, str], str]:
    """Read the small classic config generated for this profile, never log secrets."""
    settings = {}
    sections = []
    for line in config.splitlines():
        if not line:
            continue
        if line.startswith("[") and line.endswith("]"):
            sections.append(line[1:-1])
            continue
        parts = line.split(maxsplit=1)
        if not sections or len(parts) != 2:
            raise RuntimeError("Invalid Fluent Bit setting")
        key, value = parts
        name = sections[-1], key.lower()
        if name in settings:
            raise RuntimeError("Duplicate Fluent Bit setting")
        settings[name] = value
    if sections != ["SERVICE", "INPUT", "FILTER", "OUTPUT"]:
        raise RuntimeError("Unexpected Fluent Bit sections")
    return settings


def _check_baseline(settings, spec, ca_file, shared_key, receiver_port):
    # Check the emitted Forward section, including the absence of connection overrides.
    output = {key: value for (section, key), value in settings.items() if section == "OUTPUT"}
    if settings.get(("SERVICE", "flush")) != "0.1" or output != {
        "name": "forward", "match": spec.tag, "host": "127.0.0.1", "port": str(receiver_port),
        "require_ack_response": "On", "workers": "1", "retry_limit": "False",
        "tls": "On", "tls.verify": "On", "tls.verify_hostname": "On", "tls.vhost": "localhost",
        "tls.ca_file": ca_file.as_posix(), "shared_key": shared_key, "self_hostname": f"{spec.tag}.local",
    }:
        raise RuntimeError("Invalid 0.1.10 Flush or Forward defaults")


def checked_config(case: str, spec: SourceSpec, delivery: IngestClient, *,
                   state_dir: Path, ca_file: Path, shared_key: str, receiver_port: int,
                   drain: bool = False) -> str:
    """Validate all effective settings before the profile starts its Tail clock."""
    if (case not in _ORIGINAL | _CANDIDATE | _TRIAL_FLUSH.keys()
            or (drain and case not in {"windows-recovery", "windows-observer"})):
        raise ValueError("unsupported Windows Tail comparison case")
    params = {"state_dir": state_dir, "ca_file": ca_file,
              "shared_key": shared_key, "receiver_port": receiver_port}
    original = render_baseline(spec, **params)
    expected = _settings(original)
    _check_baseline(expected, spec, ca_file, shared_key, receiver_port)
    reconnect = case not in {"windows-baseline", "base"}
    reuse = case not in _ORIGINAL or case == "reuse"
    if reconnect:
        expected["OUTPUT", "net.keepalive"] = "Off"
    if case in _ORIGINAL:
        config = original
        # The short diagnostics change one factor relative to the old release.
        if reconnect:
            config += "    net.keepalive Off\n"
        if case == "buffer":
            config = config.replace("    Name tail\n", "    Name tail\n    Buffer_Chunk_Size 128k\n")
            expected["INPUT", "buffer_chunk_size"] = "128k"
        if case == "two":
            config = config.replace("Storage.Max_Chunks_Up 1\n", "Storage.Max_Chunks_Up 2\n")
            expected["SERVICE", "storage.max_chunks_up"] = "2"
    else:
        config = render(spec, **params, windows=True, drain=drain)
        if case in _TRIAL_FLUSH:
            config = re.sub(r"(?m)^    Flush [0-9.]+$", f"    Flush {_TRIAL_FLUSH[case]}", config)
        expected["SERVICE", "flush"] = _TRIAL_FLUSH.get(case, FINAL_FLUSH)
        if drain:
            expected["SERVICE", "flush"] = "0.1"
            expected["INPUT", "db"] = (state_dir / "drain.db").as_posix()
            expected["INPUT", "path"] = (state_dir / "__no_input_while_draining__").as_posix()
    actual = _settings(config)
    if actual != expected:
        raise RuntimeError(f"Unexpected Fluent Bit configuration for {case}")
    _check_https(delivery, spec, reuse=reuse)
    print(f"Tail {case}: Flush={actual['SERVICE', 'flush']} "
          f"Forward.keepalive={actual.get(('OUTPUT', 'net.keepalive'), 'default')} "
          f"HTTPS.reuse={reuse} drain={drain}", flush=True)
    return config
