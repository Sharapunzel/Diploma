"""Bounded initial file snapshot and Tail's start-offset boundary."""

import hashlib
from io import BytesIO
from uuid import uuid4

import msgpack

from managed_agent.fluent_config import SourceSpec
from managed_agent.forward import MessageReader, decode_packet
from managed_agent.history import (
    _last_record_start,
    initial_files,
    verify_initial_files,
)


def test_last_record_start_matches_fluent_bit_521_observation():
    assert _last_record_start(BytesIO(b"a1\na2\n"), 6) == 3
    assert _last_record_start(BytesIO(b"b1\n"), 3) == 0
    assert _last_record_start(BytesIO(b""), 0) == 0
    assert _last_record_start(BytesIO(b"a1\na2"), 5) is None
    assert _last_record_start(BytesIO(b"a1\n\n"), 4) is None


def test_glob_snapshot_records_each_file_and_detects_rotation(tmp_path):
    (tmp_path / "a.log").write_bytes(b"a1\na2\n")
    (tmp_path / "b.log").write_bytes(b"b1\n")
    spec = SourceSpec(str(uuid4()), "glob", str(tmp_path / "*.log"))
    snapshot = initial_files(spec)
    assert snapshot["state"] == "prepared"
    assert {item["last_record_start"] for item in snapshot["files"]} == {0, 3}
    def digest(*offsets):
        value = bytes(32)
        for offset in offsets:
            value = hashlib.sha256(value + offset.to_bytes(8, "big")).digest()
        return value.hex()
    assert {(item["record_count"], item["offsets_digest"])
            for item in snapshot["files"]} == {(2, digest(0, 3)), (1, digest(0))}
    snapshot["state"] = "captured"
    assert verify_initial_files(snapshot)["state"] == "known"
    (tmp_path / "a.log").unlink()
    (tmp_path / "a.log").write_bytes(b"replacement\n")
    assert verify_initial_files(snapshot)["state"] == "unknown"


def test_empty_match_and_unterminated_line_are_conservative(tmp_path):
    spec = SourceSpec(str(uuid4()), "glob", str(tmp_path / "*.log"))
    assert initial_files(spec)["reason"] == "no_matching_files"
    (tmp_path / "a.log").write_bytes(b"unterminated")
    snapshot = initial_files(spec)
    assert snapshot["files"][0]["last_record_start"] is None


def test_initial_prefix_content_survives_append_but_rejects_rewrite(tmp_path):
    path = tmp_path / "origin.log"
    path.write_bytes(b"aaa\nbbb\n")
    snapshot = initial_files(SourceSpec(str(uuid4()), "file", str(path)))
    assert snapshot["state"] == "prepared"
    snapshot["state"] = "captured"
    with path.open("ab") as handle:
        handle.write(b"later\n")
    assert verify_initial_files(snapshot)["state"] == "known"
    with path.open("r+b") as handle:
        handle.write(b"xxx\nyyy\n")
    assert verify_initial_files(snapshot) == {
        "state": "unknown", "reason": "initial_content_changed"}
    path.write_bytes(b"a\n")
    assert verify_initial_files(snapshot)["reason"] == "file_truncated"
    path.write_bytes(b"zzz\nyyy\nmore\n")
    assert verify_initial_files(snapshot)["reason"] == "initial_content_changed"


def test_nonhistorical_inputs_are_not_applicable(tmp_path):
    journal = SourceSpec(str(uuid4()), "journald", "sshd.service")
    file_from_end = SourceSpec(str(uuid4()), "file", str(tmp_path / "a.log"),
                               read_from_head=False)
    assert initial_files(journal)["applicability"] == "not_applicable"
    assert initial_files(file_from_end)["applicability"] == "not_applicable"


def test_invalid_tail_coordinates_do_not_block_log_delivery():
    tag, records, chunk = decode_packet(["managed.test", [[0, {
        "delivery_id": str(uuid4()), "log": "synthetic",
        "__diploma_path": "bad\npath", "__diploma_offset": 0}]], {"chunk": "safe"}])
    assert tag == "managed.test" and chunk == "safe"
    assert records[0]["log"] == "synthetic"
    assert "origin_path" not in records[0]


def test_non_utf8_event_field_keeps_forward_ack_and_delivery_id():
    delivery_id = str(uuid4())
    encoded = msgpack.packb([
        "managed.event",
        msgpack.packb([0, {"delivery_id": delivery_id,
                            "EventMessage": b"bad\xfftext"}], use_bin_type=True),
        {"chunk": "event-chunk"},
    ], use_bin_type=True)

    class Connection:
        def __init__(self):
            self.remaining = encoded

        def recv(self, _size):
            result, self.remaining = self.remaining, b""
            return result

    tag, records, chunk = decode_packet(MessageReader(Connection()).read())
    assert tag == "managed.event" and chunk == "event-chunk"
    assert records[0]["delivery_id"] == delivery_id
    assert "bad\ufffdtext" in records[0]["log"]
