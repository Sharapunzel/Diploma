"""Validated per-source Fluent Bit 5.2.1 configuration."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path, PurePosixPath, PureWindowsPath
from uuid import UUID

_UNIT = re.compile(r"[A-Za-z0-9_.@:-]+\.(?:service|scope|socket|timer)")
_CHANNEL = re.compile(r"[A-Za-z0-9_. /-]+")
TAIL_BUFFER_MAX_SIZE_BYTES = 2 * 1024 * 1024


@dataclass(frozen=True)
class SourceSpec:
    source_id: str
    kind: str  # file, glob, journald, winevtlog
    selector: str
    topic: str = ""  # Stored only to read old SQLite state; never sent by this agent.
    read_from_head: bool = True
    refresh_interval: int = 1
    rotate_wait: int = 5
    interval_sec: int = 1

    @property
    def tag(self) -> str:
        return "managed." + UUID(self.source_id).hex

    def validate(self, *, windows: bool) -> None:
        UUID(self.source_id)
        if self.kind not in {"file", "glob", "journald", "winevtlog"}:
            raise ValueError("unsupported source kind")
        if self.kind == "journald" and windows:
            raise ValueError("journald is only available on Linux")
        if self.kind == "winevtlog" and not windows:
            raise ValueError("winevtlog is only available on Windows")
        if any(c in self.selector for c in "\r\n\x00") or not self.selector.strip():
            raise ValueError("invalid source selector")
        if (type(self.read_from_head) is not bool
                or type(self.refresh_interval) is not int or not 1 <= self.refresh_interval <= 60
                or type(self.rotate_wait) is not int or not 5 <= self.rotate_wait <= 120
                or type(self.interval_sec) is not int or not 1 <= self.interval_sec <= 60):
            raise ValueError("invalid source reading parameters")
        if self.kind in {"file", "glob"}:
            path = PureWindowsPath(self.selector) if windows else PurePosixPath(self.selector)
            if not path.is_absolute():
                raise ValueError("source path must be absolute")
            has_glob = any(char in self.selector for char in "*?[]")
            if ((self.kind == "file" and has_glob)
                    or (self.kind == "glob" and (not has_glob or
                        windows and any(char in self.selector for char in "?[]")))):
                raise ValueError("file/glob selector mismatch")
        elif self.kind == "journald" and not _UNIT.fullmatch(self.selector):
            raise ValueError("invalid systemd unit")
        elif self.kind == "winevtlog" and not _CHANNEL.fullmatch(self.selector):
            raise ValueError("invalid Windows Event Log channel")


def render(spec: SourceSpec, *, state_dir: Path, ca_file: Path,
           shared_key: str, receiver_port: int, windows: bool, drain: bool = False,
           probe: bool = False) -> str:
    """Produce one independent source process, DB and filesystem queue."""
    # ForwardReceiver closes the TLS session after one whole-group ACK. Reusing
    # it makes the next flush wait for a retry while Tail is paused at one chunk.
    # A drain uses a placeholder Tail even for Event Log. Keep the original kind.
    reconnect = windows and spec.kind in {"file", "glob"} and not probe
    # With one active chunk, Flush paces catch-up. At 0.1 s the Windows
    # sender can put most of a large file into Kafka ahead of the consumer.
    # Preserve the short interval for samples and for already queued data.
    flush = "0.7" if reconnect and not drain else "0.1"
    if drain:
        absent = state_dir / "__no_input_while_draining__"
        spec = SourceSpec(spec.source_id, "file", absent.as_posix(), spec.topic)
    spec.validate(windows=windows)
    if not re.fullmatch(r"[0-9a-f]{64}", shared_key):
        raise ValueError("invalid Secure Forward key")
    if not 1024 <= receiver_port <= 65535:
        raise ValueError("invalid local receiver port")
    for path in (state_dir, ca_file):
        if any(c in str(path) for c in "\r\n\x00"):
            raise ValueError("invalid state path")
    state = state_dir.as_posix()
    ca = ca_file.as_posix()
    if spec.kind in {"file", "glob"}:
        # Fluent Bit 5.2.1 on Windows accepts a literal file with '/' but its
        # tail glob scanner finds no matches unless the pattern uses '\\'.
        selector = (str(Path(spec.selector)) if windows and spec.kind == "glob"
                    else Path(spec.selector).as_posix())
        input_config = ("    Name tail\n"
                        f"    Path {selector}\n"
                        f"    DB {state}/{'drain' if drain else 'cursor'}.db\n"
                        "    DB.Sync full\n"
                        f"    Read_from_Head {'On' if spec.read_from_head else 'Off'}\n"
                        f"    Refresh_Interval {spec.refresh_interval}\n"
                        f"    Rotate_Wait {spec.rotate_wait}\n")
        # Service metadata for proving progress through the original file
        # boundary. Neither value is added to the source log or ECS payload.
        input_config += "    Path_Key __diploma_path\n    Offset_Key __diploma_offset\n"
        input_config += (f"    Buffer_Max_Size {TAIL_BUFFER_MAX_SIZE_BYTES // (1024 * 1024)}M\n"
                         "    Skip_Long_Lines On\n"
                         "    Truncate_Long_Lines Off\n")
        if windows:
            input_config += "    Windows.Path_Encoding utf8\n"
    elif spec.kind == "journald":
        input_config = ("    Name systemd\n"
                        f"    Systemd_Filter _SYSTEMD_UNIT={spec.selector}\n"
                        f"    DB {state}/cursor.db\n"
                        f"    Read_From_Tail {'Off' if spec.read_from_head else 'On'}\n")
    else:
        input_config = ("    Name winevtlog\n"
                        f"    Channels {spec.selector}\n"
                        f"    DB {state}/cursor.db\n"
                        f"    Read_Existing_Events {'True' if spec.read_from_head else 'False'}\n"
                        f"    Interval_Sec {spec.interval_sec}\n")
    return ("[SERVICE]\n"
            f"    Flush {flush}\n"
            "    Grace 3\n"
            "    Log_Level info\n"
            f"    Storage.Path {state}/storage\n"
            "    Storage.Sync full\n"
            "    Storage.Max_Chunks_Up 1\n\n"
            "[INPUT]\n"
            + input_config
            + f"    Tag {spec.tag}\n"
            "    Storage.Type filesystem\n"
            "    Storage.Pause_On_Chunks_Overlimit On\n\n"
            "[FILTER]\n"
            "    Name record_modifier\n"
            f"    Match {spec.tag}\n"
            "    Uuid_key delivery_id\n\n"
            "[OUTPUT]\n"
            "    Name forward\n"
            f"    Match {spec.tag}\n"
            "    Host 127.0.0.1\n"
            f"    Port {receiver_port}\n"
            "    Require_ack_response On\n"
            "    Workers 1\n"
            "    Retry_Limit False\n"
            "    tls On\n"
            "    tls.verify On\n"
            "    tls.verify_hostname On\n"
            "    tls.vhost localhost\n"
            f"    tls.ca_file {ca}\n"
            f"    Shared_Key {shared_key}\n"
            f"    Self_Hostname {spec.tag}.local\n"
            + ("    net.keepalive Off\n" if reconnect else ""))
