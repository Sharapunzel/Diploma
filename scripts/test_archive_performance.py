"""Focused checks for the TASK-49 cohort measurement helpers."""

import pytest
from archive_performance import _search, _stable_id, _write_input
from generate_iis_test_log import DEFAULT_START, line_for


def test_synthetic_cohort_uses_only_generator_events(tmp_path):
    path = tmp_path / "cohort.log"
    _write_input(path, 3)
    assert path.read_text(encoding="utf-8").splitlines(keepends=True) == [
        line_for(index, DEFAULT_START, 7200) for index in range(3)
    ]


def test_search_collects_cursor_pages_and_rejects_missing_cursor():
    class Api:
        def __init__(self):
            self.calls = []

        def request(self, method, path, payload, timeout):
            self.calls.append((method, path, payload, timeout))
            if len(self.calls) == 1:
                return {"items": [{"id": "first"}], "has_more": True,
                        "next_cursor": "continuation"}
            return {"items": [{"id": "second"}], "has_more": False,
                    "next_cursor": None}

    api = Api()
    rows, durations = _search(api, "source", {"limit": 1})
    assert [row["id"] for row in rows] == ["first", "second"]
    assert len(durations) == 2
    assert api.calls[1][2]["cursor"] == "continuation"

    class BrokenApi:
        def request(self, method, path, payload, timeout):
            return {"items": [], "has_more": True, "next_cursor": None}

    with pytest.raises(RuntimeError, match="omitted its next cursor"):
        _search(BrokenApi(), "source", {"limit": 1})


def test_stable_id_uses_persisted_identity_for_randomized_opaque_tokens():
    identities = {("source", "rid=00000100"): "persisted-uuid"}
    first = {"id": "opaque-1", "fields": {"url": {"query": "rid=00000100"}}}
    second = {"id": "opaque-2", "fields": {"url": {"query": "rid=00000100"}}}
    assert _stable_id(first, "source", identities) == "persisted-uuid"
    assert _stable_id(second, "source", identities) == "persisted-uuid"
    with pytest.raises(RuntimeError, match="unknown cohort event"):
        _stable_id(second, "different-source", identities)
