"""Conservative source telemetry from durable positions and bounded agent reports."""

from __future__ import annotations

import hashlib
import json
import re
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from time import monotonic
from types import SimpleNamespace
from uuid import UUID

from ...event_archive_types import ArchiveFileError, FrameInfo
from ...repositories.protocols.telemetry import TelemetryRepository
from ...telemetry_values import MAX_PUBLIC_PATH
from ...telemetry_values import public_number as _public_number
from ...telemetry_values import public_path as _public_path

MAX_SOURCE_OFFSETS_PER_PASS = 30000
REPORT_STALE_AFTER_SECONDS = 30
CHECKPOINT_STALE_AFTER_SECONDS = 15
SERVICE_VALUES = {"running", "stopped", "faulted"}
INPUT_VALUES = {"prepared", "starting", "active", "draining", "paused", "faulted"}
READ_VALUES = {"reading", "paused", "stopped", "failed"}
SOURCE_KINDS = {"file", "glob", "journald", "winevtlog"}
TAIL_SKIP_WARNING = "Строка длиннее буфера Tail, часть журнала пропущена"
INITIAL_REASONS = {
    "enumeration_timeout",
    "file_limit_exceeded",
    "no_matching_files",
    "file_identity_unavailable",
    "duplicate_match",
    "file_unavailable",
    "initial_bytes_limit",
    "file_changed_during_snapshot",
    "initial_snapshot_missing",
    "initial_snapshot_unconfirmed",
}
INITIAL_FILE_REASONS = {
    "identity_check_timeout",
    "initial_digest_unavailable",
    "file_rotated",
    "file_truncated",
    "initial_content_changed",
    "initial_file_unavailable",
    "initial_snapshot_unconfirmed",
}
FINAL_HISTORY_REASONS = {
    "file_rotated",
    "file_truncated",
    "initial_content_changed",
    "initial_coordinates_mismatch",
    "initial_result_missing",
    "last_line_boundary_unavailable",
    "tail_line_skipped",
}


def _time(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _code(value: object) -> str:
    return (
        value
        if isinstance(value, str) and re.fullmatch(r"[a-z][a-z0-9_]{0,63}", value)
        else "other"
    )


def _state(
    state: str,
    value=None,
    *,
    observed_at=None,
    received_at=None,
    reason: str | None = None,
    action: str | None = None,
) -> dict:
    return {
        "state": state,
        "value": value,
        "observed_at": observed_at,
        "received_at": received_at,
        "reason": reason,
        "action": action,
    }


def _public_text(value: object, limit: int = MAX_PUBLIC_PATH) -> str | None:
    return (
        value
        if type(value) is str
        and 0 < len(value) <= limit
        and all(ord(char) >= 32 and ord(char) != 127 for char in value)
        else None
    )


def _public_timestamp(value: object) -> str | None:
    if type(value) is not str or len(value) > 64:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed.isoformat() if parsed.tzinfo and parsed.utcoffset() is not None else None


def _public_read_boundary(value: object) -> dict | None:
    if not isinstance(value, dict) or value.get("status") != "known":
        return None
    files = value.get("files")
    if not isinstance(files, list) or len(files) > 64:
        return None
    projected = []
    for row in files:
        if not isinstance(row, dict):
            return None
        path, inode, offset = (
            _public_path(row.get("path")),
            _public_number(row.get("inode")),
            _public_number(row.get("offset")),
        )
        if path is None or inode is None or offset is None:
            return None
        projected.append({"path": path, "inode": inode, "offset": offset})
    return {"status": "known", "files": projected}


def _public_delivery(value: object) -> dict | None:
    if not isinstance(value, dict) or value.get("status") != "known":
        return None
    count = _public_number(value.get("confirmed_records_since_start"))
    progressed = _public_timestamp(value.get("last_progress_at"))
    files = value.get("files")
    if count is None or progressed is None or not isinstance(files, dict) or len(files) > 64:
        return None
    projected = {}
    for path, offset in files.items():
        safe_path, safe_offset = _public_path(path), _public_number(offset)
        if safe_path is None or safe_offset is None:
            return None
        projected[safe_path] = safe_offset
    return {
        "status": "known",
        "confirmed_records_since_start": count,
        "last_progress_at": progressed,
        "files": projected,
    }


def _public_initial_boundary(value: object) -> dict | None:
    if not isinstance(value, dict):
        return None
    if value.get("applicability") == "not_applicable":
        return (
            {"applicability": "not_applicable", "state": "not_applicable", "files": []}
            if value.get("state") == "not_applicable"
            else None
        )
    if value.get("applicability") != "applicable":
        return None
    if value.get("state") != "captured":
        reason = value.get("reason")
        return {
            "applicability": "applicable",
            "state": "unknown",
            "reason": reason
            if type(reason) is str and reason in INITIAL_REASONS
            else "initial_snapshot_unconfirmed",
            "files": [],
        }
    files = value.get("files")
    if not isinstance(files, list) or not 0 < len(files) <= 32:
        return {
            "applicability": "applicable",
            "state": "unknown",
            "reason": "initial_snapshot_unconfirmed",
            "files": [],
        }
    projected = []
    for row in files:
        if not isinstance(row, dict):
            break
        path = _public_path(row.get("path"))
        numbers = {
            key: _public_number(row.get(key)) for key in ("inode", "device", "size", "record_count")
        }
        last_start = row.get("last_record_start")
        if (
            path is None
            or any(number is None for number in numbers.values())
            or numbers["inode"] == 0
            or numbers["record_count"] > numbers["size"]
            or last_start is not None
            and (_public_number(last_start) is None or last_start >= max(1, numbers["size"]))
        ):
            break
        projected.append({"path": path, **numbers, "last_record_start": last_start})
    if len(projected) != len(files) or len({row["path"] for row in projected}) != len(files):
        return {
            "applicability": "applicable",
            "state": "unknown",
            "reason": "initial_snapshot_unconfirmed",
            "files": [],
        }
    return {
        "applicability": "applicable",
        "state": "captured",
        "observed_at": _public_timestamp(value.get("observed_at")),
        "files": projected,
    }


def _public_history(value: object, initial: object) -> dict:
    history = dict(value) if isinstance(value, dict) else {}
    boundary = _public_initial_boundary(initial)
    history["initial_boundary"] = boundary
    raw_captured = isinstance(initial, dict) and initial.get("state") == "captured"
    if raw_captured and (boundary is None or boundary["state"] != "captured"):
        history.update(
            applicability="applicable",
            code="unconfirmed",
            reason="initial_snapshot_unconfirmed",
            files=[],
        )
        return history
    if boundary is None or boundary["state"] != "captured":
        history["files"] = []
        if history.get("code") == "complete":
            history.update(code="unconfirmed", reason="initial_snapshot_unconfirmed")
        return history
    expected = {(row["path"], row["inode"], row["size"]): row for row in boundary["files"]}
    raw_files = history.get("files")
    invalid = not isinstance(raw_files, list) or len(raw_files) > 32
    found = {}
    for row in raw_files if isinstance(raw_files, list) and len(raw_files) <= 32 else []:
        if not isinstance(row, dict):
            invalid = True
            continue
        path = _public_path(row.get("path"))
        key = (path, _public_number(row.get("inode")), _public_number(row.get("initial_size")))
        if path is None or key not in expected or key in found:
            invalid = True
            continue
        found[key] = row
    projected = []
    for key, file in expected.items():
        row = found.get(key)
        if row is None:
            invalid = True
            continue
        metrics = {}
        for name in (
            "confirmed_initial_records",
            "read_offset",
            "confirmed_delivery_offset",
            "processed_offset",
            "processed_records",
        ):
            raw = row.get(name)
            metrics[name] = _public_number(raw) if raw is not None else None
            if raw is not None and metrics[name] is None:
                invalid = True
        saved = row.get("initial_last_record_saved")
        if type(saved) is not bool:
            invalid = True
            saved = False
        projected.append(
            {
                "path": file["path"],
                "inode": file["inode"],
                "initial_size": file["size"],
                "last_record_start": file["last_record_start"],
                "initial_record_count": file["record_count"],
                **metrics,
                "initial_last_record_saved": saved,
            }
        )
    history["files"] = projected
    if invalid and history.get("code") == "complete":
        history.update(code="unconfirmed", reason="initial_progress_unavailable")
    return history


def _service_field(agent, now: datetime, observed_at: str | None = None) -> dict:
    received_at = agent.last_observations_received_at
    service = (
        (agent.observations or {}).get("service") if isinstance(agent.observations, dict) else None
    )
    if received_at is None:
        return _state("unknown", reason="agent_observation_missing")
    if type(service) is not str or service not in SERVICE_VALUES:
        return _state(
            "unknown",
            observed_at=observed_at,
            received_at=_time(received_at),
            reason="service_signal_unavailable",
            action="check_agent",
        )
    if service == "running" and getattr(agent, "revoked_at", None) is not None:
        return _state(
            "unknown",
            observed_at=observed_at,
            received_at=_time(received_at),
            reason="agent_revoked",
            action="check_agent",
        )
    fresh = now - received_at <= timedelta(seconds=REPORT_STALE_AFTER_SECONDS)
    return _state(
        "known" if fresh else "stale",
        service,
        observed_at=observed_at,
        received_at=_time(received_at),
        reason=None if fresh else "agent_report_stale",
        action=None if fresh else "check_agent",
    )


def _agent_observation(agent, entry, now: datetime) -> tuple[dict, dict | None]:
    received_at = agent.last_observations_received_at
    fresh = received_at is not None and now - received_at <= timedelta(
        seconds=REPORT_STALE_AFTER_SECONDS
    )
    observations = agent.observations if isinstance(agent.observations, dict) else {}
    sources = observations.get("sources")
    sources = sources if isinstance(sources, list) else []
    item = next(
        (row for row in sources if isinstance(row, dict) and row.get("source_id") == str(entry.id)),
        None,
    )
    if item is None:
        return _state(
            "unknown",
            reason="agent_report_missing",
            received_at=_time(received_at),
            action="check_agent",
        ), None
    if received_at is None:
        return _state("unknown", reason="agent_observation_missing", action="check_agent"), item
    revoked = agent.revoked_at is not None
    status = "known" if fresh and not revoked else "stale"
    delivery = _public_delivery(item.get("https_kafka_boundary"))
    observed_at = _public_timestamp(observations.get("observed_at"))

    def field(value, valid=True, reason="signal_unavailable"):
        return _state(
            status if valid and value is not None else "unknown",
            value if valid else None,
            observed_at=observed_at,
            received_at=_time(received_at),
            reason=("agent_revoked" if revoked else "agent_report_stale" if not fresh else None)
            if valid and value is not None
            else reason,
            action="check_agent" if revoked or not fresh or not valid else None,
        )

    queue_bytes = _public_number(item.get("queue_bytes"))
    read_boundary = _public_read_boundary(item.get("read_boundary"))
    read_state = item.get("read_state")
    read_status = read_state.get("status") if isinstance(read_state, dict) else None
    read_state = (
        {"status": read_status} if type(read_status) is str and read_status in READ_VALUES else None
    )
    settings = (
        getattr(entry, "applied_settings", None) or getattr(entry, "desired_settings", None) or {}
    )
    configured_kind = settings.get("kind") if isinstance(settings, dict) else None
    configured_selector = settings.get("selector") if isinstance(settings, dict) else None
    configured_kind = configured_kind or getattr(entry, "kind", None)
    configured_selector = configured_selector or getattr(entry, "selector", None)
    kind = (
        configured_kind
        if type(configured_kind) is str and configured_kind in SOURCE_KINDS
        else None
    )
    selector = _public_text(configured_selector)
    tail_warning = {"reason": TAIL_SKIP_WARNING} if entry.warning == TAIL_SKIP_WARNING else None
    raw_queue = item.get("queue_bytes")
    queue_reason = (
        "queue_measurement_limit"
        if isinstance(raw_queue, dict) and raw_queue.get("reason") == "queue_measurement_limit"
        else "queue_measurement_unavailable"
    )
    return _state(
        status,
        {
            "service": _service_field(agent, now, observed_at),
            "uptime_seconds": field(
                _public_number(observations.get("uptime_seconds")), reason="uptime_unavailable"
            ),
            "input_state": field(
                item.get("status")
                if type(item.get("status")) is str and item["status"] in INPUT_VALUES
                else None,
                reason="input_state_unavailable",
            ),
            "process_running": field(
                item.get("process_running") if type(item.get("process_running")) is bool else None,
                reason="process_state_unavailable",
            ),
            "process_uptime_seconds": field(
                _public_number(item.get("process_uptime_seconds")),
                reason="process_uptime_unavailable",
            ),
            "kind": field(kind, reason="source_kind_unavailable"),
            "selector": field(selector, reason="source_selector_unavailable"),
            "read_boundary": field(read_boundary, reason="read_position_unavailable"),
            "read_state": field(read_state, reason="read_state_unavailable"),
            "queue_bytes": field(queue_bytes, reason=queue_reason),
            "delivery": field(delivery, reason="delivery_confirmation_unavailable"),
            "tail_warning": field(tail_warning, reason="tail_warning_unavailable"),
        },
        observed_at=observed_at,
        received_at=_time(received_at),
        reason="agent_revoked" if revoked else None if fresh else "agent_report_stale",
        action="check_agent" if revoked or not fresh else None,
    ), item


def _history(
    entry,
    item: dict | None,
    agent_field: dict,
    previous: str | None,
    boundary_results: set[str],
    cohort_complete: set[str],
    cohort_invalid: set[str],
    cohort_progress: dict | None = None,
    drain_complete: bool = False,
    previous_reason: str | None = None,
) -> tuple[str, str | None]:
    snapshot = entry.initial_history
    if isinstance(snapshot, dict) and snapshot.get("state") == "captured":
        boundary = _public_initial_boundary(snapshot)
        if boundary is None or boundary["state"] != "captured":
            return "unconfirmed", "initial_snapshot_unconfirmed"
    if previous == "complete":
        return "complete", None
    if previous == "unconfirmed" and previous_reason in FINAL_HISTORY_REASONS:
        return "unconfirmed", previous_reason
    if snapshot is None:
        return (
            ("waiting", None)
            if entry.first_started_at is None
            else ("unconfirmed", "initial_snapshot_missing")
        )
    if snapshot.get("applicability") == "not_applicable":
        return "not_applicable", None
    if snapshot.get("state") != "captured":
        return "unconfirmed", snapshot.get("reason", "initial_snapshot_unconfirmed")
    if entry.warning == TAIL_SKIP_WARNING:
        return "unconfirmed", "tail_line_skipped"
    file_status = item.get("initial_files_status") if item else None
    if isinstance(file_status, dict) and file_status.get("state") != "known":
        candidate = file_status.get("reason")
        reason = (
            candidate
            if type(candidate) is str and candidate in INITIAL_FILE_REASONS
            else "initial_files_status_unavailable"
        )
        if agent_field["state"] == "known" or reason in FINAL_HISTORY_REASONS:
            return "unconfirmed", reason
    if cohort_invalid:
        return "unconfirmed", "initial_coordinates_mismatch"
    cursor = item.get("read_boundary") if item else None
    cursor_files = (
        cursor.get("files")
        if isinstance(cursor, dict) and cursor.get("status") == "known"
        else None
    )
    positions = (
        {
            (row.get("path"), row.get("inode")): row.get("offset")
            for row in cursor_files
            if isinstance(row, dict)
            and isinstance(row.get("path"), str)
            and type(row.get("inode")) is int
        }
        if isinstance(cursor_files, list) and len(cursor_files) <= 64
        else {}
    )
    incomplete_read = False
    delivery = _public_delivery(item.get("https_kafka_boundary")) if item else None
    for file in snapshot.get("files", []):
        if file["size"] == 0:
            continue
        if type(file.get("last_record_start")) is not int:
            return "unconfirmed", "last_line_boundary_unavailable"
        key = hashlib.sha256(file["path"].encode("utf-8")).hexdigest()
        progress = (cohort_progress or {}).get(key, {})
        full_scan = isinstance(progress, dict) and (
            progress.get("scanned_all") or file["path"] in cohort_complete
        )
        if drain_complete and full_scan:
            offset = positions.get((file["path"], file["inode"]))
            if type(offset) is int and offset < file["size"]:
                # The unread suffix is expected on a pause. A gap in the part
                # already read is different: all but the last line must be
                # present at its start, as must any acknowledged earlier line.
                ack = delivery["files"].get(file["path"]) if delivery else None
                scanned = progress.get("scanned_count")
                if scanned is not None and (
                    (offset >= file["last_record_start"] and scanned < file["record_count"] - 1)
                    or (type(ack) is int and ack < offset and progress["last_offset"] < ack)
                    or (scanned and (progress.get("first_offset") or 0) > 0)
                ):
                    return "unconfirmed", "initial_result_missing"
                # Check the other paths for proven losses before reporting
                # a recoverable pause. A stale short cursor never proves EOF.
                incomplete_read = True
            elif (type(offset) is int or file["path"] in cohort_complete) and (
                file["path"] not in boundary_results or file["path"] not in cohort_complete
            ):
                return "unconfirmed", "initial_result_missing"
    if incomplete_read and (
        agent_field["state"] == "known" or previous_reason == "initial_read_incomplete"
    ):
        return "unconfirmed", "initial_read_incomplete"
    if agent_field["state"] != "known" or item is None:
        return "processing", "agent_report_stale"
    if file_status is None or file_status.get("state") != "known":
        return "unconfirmed", "initial_files_status_unavailable"
    if not isinstance(cursor, dict) or cursor.get("status") != "known":
        return "processing", "read_position_unknown"
    if not isinstance(cursor_files, list) or len(cursor_files) > 64:
        return "processing", "read_position_unknown"
    for file in snapshot.get("files", []):
        if file["size"] == 0:
            continue
        offset = positions.get((file["path"], file["inode"]))
        if type(offset) is not int or offset < file["size"]:
            return "processing", "reading_initial_files"
        if file["path"] not in boundary_results or file["path"] not in cohort_complete:
            return "processing", "saving_initial_file_results"
    return "complete", None


class IngestTelemetryCollector:
    def __init__(self, repository: TelemetryRepository, archive_files=None):
        self.repository = repository
        self.archive_files = archive_files
        self.cursor: UUID | None = None

    def _scan_initial_cohort(
        self, source_id, files: list[dict], state, *,
        drain_at: str | None = None,
        drain_scope: tuple[str | None, dict | None] | None = None,
    ) -> tuple[set[str], set[str], dict]:
        """Compare a bounded page of durable Tail offsets with snapshot coordinates."""
        progress = dict(state.history_progress or {})
        complete: set[str] = set()
        invalid: set[str] = set()
        remaining = 3000
        for file in files:
            path = file["path"]
            if file["size"] == 0:
                complete.add(path)
                continue
            expected = file.get("record_count")
            expected_digest = file.get("offsets_digest")
            if (
                type(expected) is not int
                or expected < 0
                or not isinstance(expected_digest, str)
                or re.fullmatch(r"[0-9a-f]{64}", expected_digest) is None
            ):
                invalid.add(path)
                continue
            key = hashlib.sha256(path.encode("utf-8")).hexdigest()
            prior = progress.get(key, {})
            prior = prior if isinstance(prior, dict) else {}
            if prior.get("complete"):
                complete.add(path)
                continue
            if prior.get("invalid"):
                invalid.add(path)
                continue
            # A resume or another drain can add lower offsets on other partitions.
            # Invalidate even paths that will not fit in this pass's budget.
            scan_key = None
            if drain_at is not None:
                scope = json.dumps([drain_at, drain_scope, file], sort_keys=True)
                scan_key = hashlib.sha256(scope.encode()).hexdigest()
            if prior.get("scan_key", prior.get("drain_at")) != scan_key:
                prior = {}
                progress.pop(key, None)
            elif scan_key is not None and prior.get("scanned_all"):
                # Only the durable coordinates are fixed. _history still checks
                # current cursors, acknowledgements and file warnings on every pass.
                continue
            if remaining == 0:
                continue
            cursor = prior.get("cursor", -1)
            count = prior.get("count", 0)
            digest = prior.get("digest", bytes(32).hex())
            if (
                type(cursor) is not int
                or type(count) is not int
                or not isinstance(digest, str)
                or re.fullmatch(r"[0-9a-f]{64}", digest) is None
            ):
                cursor, count, digest = -1, 0, bytes(32).hex()
            limit = remaining
            offsets = self.repository.file_result_offsets(
                source_id, path, file["size"], cursor, limit
            )
            first = prior.get("first_offset") if cursor >= 0 else (offsets[0] if offsets else None)
            current = bytes.fromhex(digest)
            for offset in offsets:
                current = hashlib.sha256(current + offset.to_bytes(8, "big")).digest()
            count += len(offsets)
            remaining -= len(offsets)
            digest = current.hex()
            if count > expected or count == expected and digest != expected_digest:
                progress[key] = {"invalid": True}
                invalid.add(path)
            elif count == expected and digest == expected_digest:
                progress[key] = {"complete": True, "count": count}
                complete.add(path)
            elif len(offsets) < limit:
                # Active inputs start again from the beginning on their next pass.
                progress[key] = {
                    "cursor": -1,
                    "count": 0,
                    "digest": bytes(32).hex(),
                    "scanned_all": True,
                    "scan_key": scan_key,
                    "scanned_count": count,
                    "first_offset": first,
                    "last_offset": offsets[-1] if offsets else cursor,
                }
            else:
                progress[key] = {
                    "cursor": offsets[-1],
                    "count": count,
                    "digest": digest,
                    "scanned_all": False,
                    "first_offset": first,
                    "scan_key": scan_key,
                }
        state.history_progress = progress
        return complete, invalid, progress

    def _storage(self, source, committed, budget, total_ecs, now):
        if committed is None or budget <= 0:
            return _state("unknown", reason="result_baseline_incomplete")
        storage, extra = self.repository.storage_snapshot(
            source.id, source.connection_id, source.kafka_topic_identity, committed, budget
        )
        if storage is None:
            return _state("unknown", reason="result_baseline_incomplete")
        if not storage.baseline_complete:
            return _state("unknown", reason="legacy_deletion_baseline_unknown")
        if extra is None:
            return _state("unknown", reason="storage_coverage_incomplete")

        # Processing describes an immutable confirmed prefix. The archive can
        # already contain later events. This suffix never advances processing.
        saved = total_ecs + extra
        available = saved - storage.deleted_events
        hot = saved - storage.released_hot - storage.deleted_hot
        unarchived = available - storage.copied_events
        # Deleting an archive-only event leaves the cumulative release count
        # intact. The remaining archive-only events must still be represented.
        if not (
            0 <= storage.deleted_hot <= storage.deleted_events <= saved
            and 0 <= storage.deleted_events - storage.deleted_hot <= storage.released_hot
            and 0 <= storage.copied_events <= available
            and 0 <= unarchived <= hot <= available
        ):
            return _state("unknown", reason="storage_tally_inconsistent")
        estimated = (
            round(unarchived * storage.logical_bytes / storage.copied_events)
            if storage.copied_events
            else None
        )
        return _state(
            "known",
            {
                "unique_available_events": available,
                "hot_copies": hot,
                "archived_copies": storage.copied_events,
                "released_hot_copies": storage.released_hot,
                "unarchived_events": unarchived,
                "archived_logical_bytes": storage.logical_bytes,
                "archive_file_bytes": storage.archive_file_bytes,
                "unarchived_logical_bytes_estimate": estimated,
                "compression_ratio": round(storage.logical_bytes / storage.active_file_bytes, 3)
                if storage.active_file_bytes
                else None,
                "last_archive_progress_at": _time(storage.last_copied_at),
                "last_archive_error_at": _time(storage.last_error_at),
                "archive_error_reason": _code(storage.last_error_reason)
                if storage.last_error_reason
                else None,
                "last_archive_read_latency_ms": storage.last_read_latency_ms,
                "last_archive_read_at": _time(storage.last_read_at),
                "last_archive_read_error_reason": storage.last_read_error_reason,
                "archive_read": _state(
                    "error"
                    if storage.last_read_error_reason
                    else "known"
                    if storage.last_read_latency_ms is not None
                    else "unknown",
                    storage.last_read_latency_ms,
                    observed_at=_time(storage.last_read_at),
                    received_at=_time(now),
                    reason=storage.last_read_error_reason
                    or ("archive_read_not_measured" if storage.last_read_at is None else None),
                    action="check_archive" if storage.last_read_error_reason else None,
                ),
                "unarchived_estimate": _state(
                    "known" if estimated is not None else "unknown",
                    estimated,
                    observed_at=_time(storage.last_copied_at),
                    received_at=_time(now),
                    reason=None if estimated is not None else "archive_sample_unavailable",
                ),
            },
            observed_at=_time(now),
            received_at=_time(now),
        )

    def collect_one(self, now: datetime | None = None) -> bool:
        now = now or datetime.now(UTC)
        candidates = self.repository.candidate_sources(self.cursor, 32)
        if not candidates and self.cursor is not None:
            self.cursor = None
            candidates = self.repository.candidate_sources(None, 32)
        for source_id in candidates:
            self.cursor = source_id
            context = self.repository.source_context(source_id)
            if context is None:
                continue
            entry, agent, source = context
            state = self.repository.lock_state(source_id)
            if state is None:
                continue
            minute = now.replace(second=0, microsecond=0)
            if state.measured_at is not None and now - state.measured_at < timedelta(seconds=2):
                continue
            self._collect(source_id, entry, agent, source, state, now, minute)
            self.repository.commit()
            return True
        return False

    def _collect(self, source_id, entry, agent, source, state, now, minute):
        agent_field, item = _agent_observation(agent, entry, now)
        checkpoint = (
            self.repository.latest_checkpoint(source_id, source.kafka_topic_identity)
            if source.kafka_topic_identity
            else None
        )
        counters = dict(state.counts or {})
        totals = dict(counters.get("totals", {}))
        by_rule = {key: dict(value) for key, value in counters.get("by_rule", {}).items()}
        reasons = dict(counters.get("reasons", {}))
        reasons_by_rule = {
            key: dict(value) for key, value in counters.get("reasons_by_rule", {}).items()
        }
        rule_last_at = dict(counters.get("rule_last_at", {}))
        positions = dict(state.positions or {})
        if state.topic_identity is not None and state.topic_identity != source.kafka_topic_identity:
            positions = {}
        delta = {key: 0 for key in ("complete", "partial", "failed")}
        prior_minute = (
            state.measured_at.replace(second=0, microsecond=0)
            if state.measured_at is not None
            else None
        )
        minute_delta = dict(counters.get("minute_delta", {})) if prior_minute == minute else {}
        minute_rule_delta = (
            {key: dict(value) for key, value in counters.get("minute_rule_delta", {}).items()}
            if prior_minute == minute
            else {}
        )
        result_minutes: dict[datetime, dict[str, int]] = {}
        rule_minutes: dict[datetime, dict[str, dict[str, int]]] = {}
        gap = bool(
            source.kafka_topic_identity
            and self.repository.has_gap(source_id, source.kafka_topic_identity)
        )
        pending = _state(
            "unknown", reason="system_position_unavailable", action="check_source_processing"
        )
        coverage = "unknown"
        committed = None
        budget = MAX_SOURCE_OFFSETS_PER_PASS
        paused_boundary = False
        drain = entry.drain_boundary if isinstance(entry.drain_boundary, dict) else {}
        if entry.state == "paused":
            boundaries = drain.get("partitions")
            if (
                drain.get("topic_identity") == source.kafka_topic_identity
                and isinstance(boundaries, dict)
                and (bool(boundaries) or source.kafka_topic_identity is None)
                and len(boundaries) <= 64
                and all(
                    isinstance(key, str) and key.isdecimal() and type(value) is int and value >= 0
                    for key, value in boundaries.items()
                )
            ):
                checkpoint = SimpleNamespace(
                    partitions={
                        key: {"low": 0, "high": value, "committed": value}
                        for key, value in boundaries.items()
                    },
                    observed_at=now,
                )
                paused_boundary = True
            else:
                checkpoint = None
                pending = _state(
                    "unknown", reason="drain_boundary_missing", action="check_source_processing"
                )
        if gap or entry.state == "paused_with_gap":
            pending = _state("error", reason="processing_gap", action="inspect_source")
        elif checkpoint is not None and now - checkpoint.observed_at <= timedelta(
            seconds=CHECKPOINT_STALE_AFTER_SECONDS
        ):
            parts = checkpoint.partitions
            if (
                isinstance(parts, dict)
                and (bool(parts) or paused_boundary)
                and len(parts) <= 64
                and all(
                    isinstance(key, str) and key.isdecimal() and len(key) <= 10 for key in parts
                )
                and all(
                    isinstance(part, dict)
                    and all(
                        type(part.get(key)) is int and part[key] >= 0
                        for key in ("low", "high", "committed")
                    )
                    and part["low"] <= part["committed"] <= part["high"]
                    for part in parts.values()
                )
            ):
                pending = _state(
                    "known",
                    0
                    if paused_boundary
                    else sum(part["high"] - part["committed"] for part in parts.values()),
                    observed_at=drain.get("observed_at")
                    if paused_boundary
                    else _time(checkpoint.observed_at),
                    received_at=_time(now),
                )
                covered = True
                for partition_text, part in sorted(parts.items(), key=lambda pair: int(pair[0])):
                    partition = int(partition_text)
                    start = int(positions.get(partition_text, 0))
                    stop = part["committed"]
                    if start > stop or (start < part["low"] and start != 0):
                        covered = False
                        break
                    end = min(stop, start + budget)
                    if end > start:
                        rows = self.repository.outcomes(
                            source_id,
                            source.connection_id,
                            source.kafka_topic_identity,
                            partition,
                            start,
                            end,
                        )
                        if sum(int(row[3]) for row in rows) != end - start:
                            covered = False
                            break
                        for status, normalizer, duplicate, count, processed_at in rows:
                            if duplicate:
                                continue
                            status = _code(status)
                            if status not in delta:
                                continue
                            delta[status] += count
                            totals[status] = totals.get(status, 0) + count
                            rule = str(normalizer) if normalizer else "unassigned"
                            rule_counts = by_rule.setdefault(rule, {})
                            rule_counts[status] = rule_counts.get(status, 0) + count
                            if processed_at is not None:
                                bucket = processed_at.astimezone(UTC).replace(
                                    second=0, microsecond=0
                                )
                                bucket_counts = result_minutes.setdefault(bucket, {})
                                bucket_counts[status] = bucket_counts.get(status, 0) + count
                                rule_delta = rule_minutes.setdefault(bucket, {}).setdefault(
                                    rule, {}
                                )
                                rule_delta[status] = rule_delta.get(status, 0) + count
                            if processed_at and (
                                rule not in rule_last_at
                                or processed_at.isoformat() > rule_last_at[rule]
                            ):
                                rule_last_at[rule] = processed_at.isoformat()
                            if state.last_result_at is None or processed_at > state.last_result_at:
                                state.last_result_at = processed_at
                            if status in {"complete", "partial"} and (
                                state.last_ecs_at is None or processed_at > state.last_ecs_at
                            ):
                                state.last_ecs_at = processed_at
                        for normalizer, reason, count in self.repository.errors(
                            source_id,
                            source.connection_id,
                            source.kafka_topic_identity,
                            partition,
                            start,
                            end,
                        ):
                            reason = _code(reason)
                            reasons[reason] = reasons.get(reason, 0) + count
                            rule = str(normalizer) if normalizer else "unassigned"
                            rule_reasons = reasons_by_rule.setdefault(rule, {})
                            rule_reasons[reason] = rule_reasons.get(reason, 0) + count
                        positions[partition_text] = end
                        budget -= end - start
                    if end < stop:
                        covered = False
                coverage = "known" if covered else "unknown"
                if (
                    covered
                    and set(parts) == {str(i) for i in range(len(parts))}
                    and positions.keys() <= parts.keys()
                    and bool(parts) == bool(source.kafka_topic_identity)
                ):
                    committed = tuple(parts[str(i)]["committed"] for i in range(len(parts)))
            else:
                pending = _state("error", reason="system_position_invalid", action="inspect_source")
        if checkpoint is not None and pending["state"] == "unknown":
            pending = _state(
                "stale",
                reason="system_position_stale",
                observed_at=_time(checkpoint.observed_at),
                received_at=_time(now),
                action="check_source_processing",
            )
        state.topic_identity = source.kafka_topic_identity
        state.positions = positions
        for key, amount in result_minutes.get(minute, {}).items():
            minute_delta[key] = minute_delta.get(key, 0) + amount
        for rule, amounts in rule_minutes.get(minute, {}).items():
            rule_counts = minute_rule_delta.setdefault(rule, {})
            for status, amount in amounts.items():
                rule_counts[status] = rule_counts.get(status, 0) + amount
        state.counts = {
            "totals": totals,
            "by_rule": by_rule,
            "reasons": reasons,
            "reasons_by_rule": reasons_by_rule,
            "rule_last_at": rule_last_at,
            "minute_delta": minute_delta,
            "minute_rule_delta": minute_rule_delta,
        }
        if prior_minute != minute and self.archive_files is not None:
            sample = self.repository.sample_archive_frame(source_id)
            if sample is not None:
                part, frame = sample
                info = FrameInfo(
                    frame.ordinal,
                    frame.file_offset,
                    frame.compressed_bytes,
                    frame.uncompressed_bytes,
                    frame.event_count,
                    frame.raw_sha256,
                    frame.min_event_time,
                    frame.max_event_time,
                )
                started = monotonic()
                try:
                    self.archive_files.read_frame(
                        part.relative_path, part.id, info, part.file_bytes, part.index_bytes
                    )
                except (ArchiveFileError, OSError):
                    self.repository.record_archive_read(
                        source_id, now, None, "archive_read_unavailable"
                    )
                else:
                    self.repository.record_archive_read(
                        source_id, now, max(1, round((monotonic() - started) * 1000)), None
                    )
        storage_value = self._storage(
            source, committed, budget, totals.get("complete", 0) + totals.get("partial", 0), now
        )
        file_progress = []
        initial = entry.initial_history if isinstance(entry.initial_history, dict) else {}
        public_initial = _public_initial_boundary(initial)
        result_progress = {}
        boundary_results: set[str] = set()
        cohort_complete: set[str] = set()
        cohort_invalid: set[str] = set()
        cohort_progress: dict = {}
        drained = (
            paused_boundary
            and pending["state"] == "known"
            and pending["value"] == 0
            and coverage == "known"
        )
        if (
            initial.get("state") == "captured"
            and public_initial is not None
            and public_initial["state"] == "captured"
        ):
            files = initial.get("files", [])
            cohort_complete, cohort_invalid, cohort_progress = self._scan_initial_cohort(
                source_id, files, state,
                drain_at=drain.get("observed_at") if drained else None,
                drain_scope=(source.kafka_topic_identity, drain.get("partitions")),
            )
            result_progress = {
                path: (offset, count)
                for path, offset, count in self.repository.file_results(
                    source_id, [file["path"] for file in files]
                )
            }
            boundary_results = self.repository.file_boundary_results(source_id, files)
            raw_read = _public_read_boundary((item or {}).get("read_boundary")) or {}
            raw_files = raw_read.get("files")
            raw_files = raw_files if isinstance(raw_files, list) else []
            read_progress = {
                (row.get("path"), row.get("inode")): row.get("offset")
                for row in raw_files
                if isinstance(row, dict)
                and isinstance(row.get("path"), str)
                and type(row.get("inode")) is int
            }
            raw_delivery = _public_delivery((item or {}).get("https_kafka_boundary")) or {}
            delivery_files = raw_delivery.get("files", {})
            for file in files:
                path = file["path"]
                processed_offset, processed_count = result_progress.get(path, (None, None))
                progress = cohort_progress.get(hashlib.sha256(path.encode("utf-8")).hexdigest(), {})
                file_progress.append(
                    {
                        "path": path,
                        "inode": file["inode"],
                        "initial_size": file["size"],
                        "last_record_start": file.get("last_record_start"),
                        "initial_record_count": file.get("record_count"),
                        "confirmed_initial_records": progress.get("scanned_count", progress.get("count"))
                        if isinstance(progress, dict)
                        else None,
                        "read_offset": read_progress.get((path, file["inode"])),
                        "confirmed_delivery_offset": delivery_files.get(path)
                        if isinstance(delivery_files, dict)
                        else None,
                        "processed_offset": processed_offset,
                        "processed_records": processed_count,
                        "initial_last_record_saved": path in boundary_results,
                    }
                )
        history_state, history_reason = _history(
            entry,
            item,
            agent_field,
            state.initial_history_state,
            boundary_results,
            cohort_complete,
            cohort_invalid,
            cohort_progress,
            drained,
            state.initial_history_reason,
        )
        state.initial_history_state = history_state
        state.initial_history_reason = history_reason
        current_result_delta = {key: result_minutes.get(minute, {}).get(key, 0) for key in delta}
        snapshot = {
            "measured_at": _time(now),
            "agent": agent_field,
            "pending": pending,
            "processing": _state(
                coverage,
                {
                    "totals": totals,
                    "by_rule": by_rule,
                    "reasons": reasons,
                    "reasons_by_rule": reasons_by_rule,
                    "rule_last_at": rule_last_at,
                    "last_result_at": _time(state.last_result_at),
                    "last_ecs_at": _time(state.last_ecs_at),
                    "delta": current_result_delta,
                },
                observed_at=_time(state.last_result_at),
                received_at=_time(now),
                reason=None if coverage == "known" else "counter_catching_up",
            ),
            "storage": storage_value,
            "history": {
                "applicability": "not_applicable"
                if history_state == "not_applicable"
                else "applicable",
                "code": None if history_state == "not_applicable" else history_state,
                "reason": history_reason,
                "initial_boundary": public_initial if history_state != "not_applicable" else None,
                "files": file_progress,
            },
            "input_state": entry.state,
            "input_warning": entry.warning,
            "drain_warning": entry.drain_warning,
            "source_id": str(source_id),
            "agent_id": str(agent.id),
            "normalizer_id": str(source.normalizer_id) if source.normalizer_id else None,
            "desired_agent_revision": agent.desired_revision,
            "applied_agent_revision": agent.applied_revision,
            "desired_input_revision": entry.desired_revision,
            "applied_input_revision": entry.applied_revision,
            "agent_report_stale_after_seconds": REPORT_STALE_AFTER_SECONDS,
        }
        state.current = snapshot
        state.measured_at = now
        minute_values = {
            key: snapshot[key] for key in ("measured_at", "pending", "processing", "storage")
        }
        minute_values["history"] = {
            key: snapshot["history"][key] for key in ("applicability", "code", "reason")
        }
        minute_values["delta"] = minute_delta
        minute_values["rule_delta"] = minute_rule_delta
        touched_hours = {minute.replace(minute=0)}
        for bucket, amounts in result_minutes.items():
            if (
                bucket == minute
                or bucket < now - timedelta(days=90)
                or bucket > now + timedelta(minutes=1)
            ):
                continue
            hour = bucket.replace(minute=0)
            if bucket >= now - timedelta(days=7):
                self.repository.add_minute_results(source_id, bucket, amounts, rule_minutes[bucket])
                touched_hours.add(hour)
            else:
                self.repository.add_hour_results(source_id, hour, amounts)
        self.repository.save_minute(source_id, minute, minute_values)
        for hour in touched_hours:
            self.repository.rollup_hour(source_id, hour)
        if prior_minute != minute:
            self.repository.prune(source_id, now)


class IngestTelemetryReadService:
    def __init__(self, repository):
        self.repository = repository

    def source(self, source_id: UUID, now: datetime | None = None) -> dict | None:
        context = self.repository.source_context(source_id)
        if context is None:
            return None
        entry, agent, source = context
        now = now or datetime.now(UTC)
        state = self.repository.state(source_id)
        current = deepcopy(state.current) if state and state.current else {}
        agent_field, _ = _agent_observation(agent, entry, now)
        current.update(
            {
                "source_id": str(source_id),
                "agent_id": str(agent.id),
                "normalizer_id": str(source.normalizer_id) if source.normalizer_id else None,
                "measured_at": _time(state.measured_at) if state else None,
                "agent": agent_field,
                "pending": current.get("pending")
                or _state("unknown", reason="measurement_pending"),
                "processing": current.get("processing")
                or _state("unknown", reason="measurement_pending"),
                "storage": current.get("storage")
                or _state("unknown", reason="measurement_pending"),
                "history": current.get("history")
                or {
                    "applicability": "not_applicable"
                    if entry.initial_history
                    and entry.initial_history.get("applicability") == "not_applicable"
                    else "applicable",
                    "code": None
                    if entry.initial_history
                    and entry.initial_history.get("applicability") == "not_applicable"
                    else "waiting"
                    if entry.first_started_at is None
                    else "unconfirmed",
                    "reason": None if entry.first_started_at is None else "measurement_pending",
                    "initial_boundary": _public_initial_boundary(entry.initial_history),
                },
                "input_state": entry.state,
                "input_warning": entry.warning,
                "drain_warning": entry.drain_warning,
                "desired_agent_revision": agent.desired_revision,
                "applied_agent_revision": agent.applied_revision,
                "desired_input_revision": entry.desired_revision,
                "applied_input_revision": entry.applied_revision,
                "agent_report_stale_after_seconds": REPORT_STALE_AFTER_SECONDS,
                "last_read_progress_at": _time(entry.last_read_progress_at),
                "last_delivery_received_at": _time(entry.last_delivery_received_at),
            }
        )
        current["history"] = _public_history(current["history"], entry.initial_history)
        command = self.repository.latest_source_command(agent.id, entry.id, entry.created_at)
        current["command"] = (
            {
                "state": command.state,
                "kind": command.kind,
                "transition_at": _time(command.updated_at),
                "reason": _code((command.outcome or {}).get("reason"))
                if command.outcome and command.outcome.get("reason")
                else None,
            }
            if command is not None
            else None
        )
        # A stale materialization does not certify a current zero.
        if (
            state is None
            or state.measured_at is None
            or now - state.measured_at > timedelta(seconds=30)
        ):
            for name in ("pending", "processing", "storage"):
                old = current[name]
                if old["state"] == "known":
                    current[name] = {**old, "state": "stale", "reason": "measurement_stale"}
        return current

    def live(self, source_id: UUID, now: datetime | None = None) -> dict | None:
        """Current source evidence and only the two mutable graph buckets."""
        now = now or datetime.now(UTC)
        telemetry = self.source(source_id, now)
        if telemetry is None:
            return None
        minute = now.replace(second=0, microsecond=0)
        hour = minute.replace(minute=0)
        points = {}
        for granularity, bucket, span in (
            ("minute", minute, timedelta(minutes=1)),
            ("hour", hour, timedelta(hours=1)),
        ):
            rows = self.repository.series(source_id, granularity, bucket, bucket + span, None, 1)
            points[f"{granularity}_point"] = (
                {"at": _time(rows[0].bucket), **rows[0].values} if rows else None
            )
        return {"telemetry": telemetry, **points}

    def agent_summary(self, now: datetime | None = None) -> dict:
        now = now or datetime.now(UTC)
        total, running, stopped = self.repository.agent_summary(now)
        return {
            "total": total,
            "confirmed_running": running,
            "confirmed_stopped_or_faulted": stopped,
            "unknown": total - running - stopped,
            "report_stale_after_seconds": REPORT_STALE_AFTER_SECONDS,
            "measured_at": _time(now),
        }

    def agent(self, agent_id: UUID, limit: int, offset: int) -> dict | None:
        agent = self.repository.agent(agent_id)
        if agent is None:
            return None
        entries = self.repository.agent_inputs(agent_id, limit, offset)
        sources = [self.source(entry.source_id) for entry in entries if entry.source_id]
        command = self.repository.latest_command(agent_id)
        received_at = agent.last_report_at
        observations = agent.observations if isinstance(agent.observations, dict) else {}
        service_field = _service_field(
            agent, datetime.now(UTC), _public_timestamp(observations.get("observed_at"))
        )
        return {
            "agent_id": str(agent.id),
            "name": agent.name,
            "host_name": agent.host_name,
            "os_kind": agent.os_kind,
            "last_report_received_at": _time(received_at),
            "service": service_field,
            "sources": sources,
            "total_inputs": self.repository.agent_input_count(agent_id),
            "limit": limit,
            "offset": offset,
            "desired_revision": agent.desired_revision,
            "applied_revision": agent.applied_revision,
            "command": {
                "state": command.state,
                "kind": command.kind,
                "transition_at": _time(command.updated_at),
                "reason": _code((command.outcome or {}).get("reason"))
                if command.outcome and command.outcome.get("reason")
                else None,
            }
            if command
            else None,
        }

    def normalizer(self, normalizer_id: UUID, source_id: UUID) -> dict | None:
        source = self.source(source_id)
        if source is None or source["normalizer_id"] != str(normalizer_id):
            return None
        processing = source["processing"]
        value = processing.get("value") or {}
        rule = str(normalizer_id)
        state = self.repository.state(source_id)
        interval = (
            (state.counts or {}).get("minute_rule_delta", {}).get(rule, {})
            if state is not None
            else {}
        )
        return {
            "normalizer_id": rule,
            "source_id": str(source_id),
            "processing_state": processing["state"],
            "totals": value.get("by_rule", {}).get(rule, {}),
            "last_result_at": value.get("rule_last_at", {}).get(rule),
            "errors": value.get("reasons_by_rule", {}).get(rule, {}),
            "interval_results": interval,
            "interval_seconds": 60,
            "measured_at": source["measured_at"],
        }

    def series(
        self,
        source_id: UUID,
        granularity: str,
        start: datetime,
        end: datetime,
        after: datetime | None,
        limit: int,
    ) -> dict | None:
        if self.repository.source_context(source_id) is None:
            return None
        rows = self.repository.series(source_id, granularity, start, end, after, limit + 1)
        selected = rows[:limit]
        return {
            "source_id": str(source_id),
            "granularity": granularity,
            "interval_seconds": 60 if granularity == "minute" else 3600,
            "points": [{"at": _time(row.bucket), **row.values} for row in selected],
            "next_cursor": _time(selected[-1].bucket) if len(rows) > limit else None,
        }
