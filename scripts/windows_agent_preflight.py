"""Validate read-only managed-agent and telemetry exports before Windows maintenance."""

from __future__ import annotations

from uuid import UUID

from managed_agent.fluent_config import SourceSpec

PAGE_SIZE = 50
_TERMINAL = {"applied", "failed", "superseded"}
_INPUT_COMMANDS = {
    "prepare_source", "sample_source", "activate_source", "stop_source",
    "resume_source", "remove_source",
}
_AGENT_COMMANDS = _INPUT_COMMANDS | {"stop_all_sources", "update_endpoint", "replace_credentials"}


def _require(condition: bool) -> None:
    if not condition:
        raise ValueError("Invalid server preflight")


def _number(value: int) -> int:
    _require(type(value) is int and value >= 0)
    return value


def _identifier(value: str) -> str:
    _require(isinstance(value, str) and str(UUID(value)) == value)
    return value


def normalize_settings(settings: dict) -> dict:
    """Apply the same defaults and Windows validation as AgentRuntime._prepare."""
    try:
        _require(isinstance(settings, dict) and not settings.keys() - {
            "kind", "selector", "read_from_head", "refresh_interval", "rotate_wait", "interval_sec",
        })
        spec = SourceSpec(str(UUID(int=0)), **settings)
        _require(isinstance(spec.selector, str) and len(spec.selector) <= 1024
                 and all(ord(c) >= 32 for c in spec.selector))
        spec.validate(windows=True)
        # State.put_source stores all four options, whereas the server omits
        # the options unused by this input kind.
        if spec.kind == "winevtlog":
            _require(spec.refresh_interval == 1 and spec.rotate_wait == 5)
        else:
            _require(spec.interval_sec == 1)
        return {
            "kind": spec.kind, "selector": spec.selector, "read_from_head": spec.read_from_head,
            "refresh_interval": spec.refresh_interval, "rotate_wait": spec.rotate_wait,
            "interval_sec": spec.interval_sec,
        }
    except (TypeError, ValueError):
        raise ValueError("Invalid Windows input settings") from None


def _server_settings(settings: dict) -> dict:
    required = {"interval_sec"} if settings["kind"] == "winevtlog" else {
        "refresh_interval", "rotate_wait",
    }
    _require("read_from_head" in settings and required <= settings.keys())
    return normalize_settings(settings)


def _input(row: dict, revision: int) -> dict:
    source = row["source_id"]
    if source is not None:
        _identifier(source)
    state, started = row["state"], row["frozen"]
    _require(type(started) is bool and state in {"paused", "prepared", "cancelled", "removed"})
    _require(not started or (source is not None and state in {"paused", "removed"}))
    _require(state != "paused" or source is not None)
    _require(state != "cancelled" or source is None)
    _require(row["drain_warning"] is None and row["uncertain_delivery_risk_accepted_at"] is None)
    command = row["command"]
    _require(command["kind"] in _INPUT_COMMANDS and command["state"] in _TERMINAL
             and 0 < _number(command["revision"]) <= revision)
    if state == "removed":
        _require(command["kind"] == "remove_source" and command["state"] == "applied")

    desired = _server_settings(row["desired_settings"])
    applied = _number(row["applied_revision"])
    wanted = _number(row["desired_revision"])
    _require(0 < wanted <= revision and applied <= wanted)
    # A draft can be cancelled before the prepare report is recorded.
    cancelled = source is None and state in {"cancelled", "removed"}
    if applied:
        settings = _server_settings(row["applied_settings"])
        _require((cancelled and applied < wanted) or (applied == wanted and settings == desired))
    else:
        _require(cancelled and row["applied_settings"] == {})
        settings = desired
    return {"source": source, "revision": applied, "started": started,
            "settings": settings, "state": state}


def _card(card: dict, agent: str) -> tuple[dict, dict]:
    _require(card["agent_id"] == agent and card["os_kind"] == "windows"
             and card["registered"] is True and card["revoked"] is False
             and card["deleted"] is False and card["revoke_pending"] is False)
    # Commands are issued in revision order. A historical failed command
    # can hold back applied_revision even when the last command is terminal.
    revision = _number(card["terminal_revision"])
    _require(_number(card["desired_revision"]) == revision
             and _number(card["applied_revision"]) <= revision)
    endpoint = card["endpoint"]["command"]
    if endpoint is not None:
        _require(endpoint["state"] in _TERMINAL and 0 < _number(endpoint["revision"]) <= revision)
    rotation = card["access_rotation"]
    if rotation is not None:
        _require(rotation["state"] == rotation["ingest"] == rotation["control"] == "applied")

    _require(isinstance(card["inputs"], list))
    inputs, rows, sources = {}, {}, set()
    for row in card["inputs"]:
        key = _identifier(row["input_id"])
        _require(row["agent_id"] == agent and key not in inputs)
        item = _input(row, revision)
        if item["source"] is not None:
            _require(item["source"] not in sources)
            sources.add(item["source"])
        inputs[key], rows[key] = item, row
    # Heartbeats can advance between the GETs. Compare the full bindings,
    # settings, revisions and commands independently of input order.
    stable = {k: v for k, v in card.items() if k not in {"last_seen_at", "observations", "inputs"}}
    stable["inputs"] = rows
    return {"revision": revision, "inputs": inputs}, stable


def _evidence(field: dict, live: bool):
    _require(field["state"] == "known" or (not live and field["state"] == "stale"))
    return field["value"]


def _source(source: dict, row: dict, card: dict, live: bool) -> list | None:
    _require(source["agent_id"] == card["agent_id"] and source["input_state"] == row["state"]
             and source["input_warning"] == row["warning"] and source["drain_warning"] is None)
    for name in ("desired", "applied"):
        _require(_number(source[f"{name}_agent_revision"]) == card[f"{name}_revision"]
                 and _number(source[f"{name}_input_revision"]) == row[f"{name}_revision"])
    command = source["command"]
    _require(command["state"] in _TERMINAL)
    # The source card also considers stop_all_sources, which has no input_id
    # and thus never replaces the last individual command in managed-agents.
    if command["kind"] == "stop_all_sources":
        _require(command["state"] == "applied" and row["state"] == "paused")
    else:
        _require(command["kind"] == row["command"]["kind"]
                 and command["state"] == row["command"]["state"])
    if row["state"] == "removed":
        return None
    report = _evidence(source["agent"], live)
    status = _evidence(report["input_state"], live)
    # On a failed first activation the binding already exists. The server
    # reverts to prepared, while the agent records a failed child startup.
    failed_start = (row["state"] == "prepared" and command["kind"] == "activate_source"
                    and command["state"] == "failed" and status == "faulted")
    _require(status == row["state"] or failed_start)
    _require(_evidence(report["process_running"], live) is False
             and _number(_evidence(report["queue_bytes"], live)) == 0)
    if row["state"] == "paused":
        _require(_number(_evidence(source["pending"], live)) == 0)
        # A large glob can exceed the server preview limit. Always check
        # the complete local DB, and corroborate every published position.
        boundary = report.get("read_boundary")
        if boundary and boundary["state"] != "unknown":
            value = _evidence(boundary, live)
            _require(value["status"] == "known" and isinstance(value["files"], list))
            return sorted([[f["path"], _number(f["inode"]), _number(f["offset"])]
                           for f in value["files"]])
    return None


def _pages(pages: list, card: dict, live: bool, inputs: dict) -> None:
    # The repository paginates ALL entries by input UUID before filtering
    # unbound drafts. A valid intermediate page can have no sources at all.
    ordered = sorted(card["inputs"].values(), key=lambda row: row["input_id"])
    total = len(ordered)
    offsets = range(0, max(total, 1), PAGE_SIZE)
    _require(isinstance(pages, list) and len(pages) == len(offsets))
    for offset, page in zip(offsets, pages, strict=True):
        _require(_number(page["total_inputs"]) == total and _number(page["limit"]) == PAGE_SIZE
                 and _number(page["offset"]) == offset and page["agent_id"] == card["agent_id"]
                 and page["os_kind"] == card["os_kind"]
                 and _number(page["desired_revision"]) == card["desired_revision"]
                 and _number(page["applied_revision"]) == card["applied_revision"])
        command = page["command"]
        if card["terminal_revision"]:
            _require(command["kind"] in _AGENT_COMMANDS and command["state"] in _TERMINAL)
        else:
            _require(command is None)
        _require(command == pages[0]["command"])
        service = _evidence(page["service"], live)
        _require(service == "running" or (not live and service == "stopped"))
        expected = {row["source_id"]: row for row in ordered[offset:offset + PAGE_SIZE]
                    if row["source_id"] is not None}
        _require(isinstance(page["sources"], list) and len(page["sources"]) == len(expected))
        for source in page["sources"]:
            row = expected.pop(source["source_id"])
            files = _source(source, row, card, live)
            if files is not None:
                _require(inputs[row["input_id"]]["settings"]["kind"] in {"file", "glob"})
                inputs[row["input_id"]]["files"] = files


def checked_server(data: dict, agent: UUID, *, live: bool) -> dict:
    """Check both registration reads and every telemetry page without retaining raw reports."""
    try:
        _require(type(live) is bool)
        result, first = _card(data["before"], str(agent))
        latest, second = _card(data["after"], str(agent))
        _require(result == latest and first == second)
        _pages(data["pages"], first, live, result["inputs"])
        return result
    except (KeyError, TypeError, AttributeError, ValueError):
        # Neither malformed server values nor identifiers belong in the operator log.
        raise ValueError("Invalid server preflight") from None
