"""Verify Windows benchmark settings before starting the reader."""

import hashlib
from contextlib import closing
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

from managed_agent import ingest
from managed_agent.fluent_config import SourceSpec
from managed_agent.state import State
from scripts import windows_ingest_variants as variants

SPEC = SourceSpec("00000000-0000-4000-8000-000000000066", "file", "C:/input/file.jsonl")
PARAMS = {"state_dir": Path("C:/state"), "ca_file": Path("C:/state/forward.pem"),
          "shared_key": "a" * 64, "receiver_port": 26543}


@pytest.fixture
def preflight(tmp_path, monkeypatch):
    ca = tmp_path / "ingest.pem"
    ca.write_bytes(b"synthetic trust")
    clients = []

    def connect(server, ca_file, *, timeout):
        assert ca_file == ca
        assert timeout.connect == 5 and timeout.read == 50
        client = httpx.Client(base_url=server, transport=httpx.MockTransport(
            lambda request: pytest.fail("Preflight must not make HTTP requests")))
        clients.append(client)
        return client

    monkeypatch.setattr(ingest, "_client", connect)
    with closing(State(tmp_path / "control.db")) as state:
        state.save_registration(str(uuid4()), "https://localhost:24562", str(ca))

        def check(case, reuse, *, spec=SPEC, drain=False):
            state.put_source(spec, "active", 1)
            client = ingest.IngestClient(state, tmp_path / "ingest.secret", windows=reuse)
            return variants.checked_config(case, spec, client, **PARAMS, drain=drain)

        yield check, clients
    assert all(client.is_closed for client in clients)


def test_candidate_changes_never_rewrite_the_010_baseline(preflight, monkeypatch):
    check, _ = preflight
    before = check("windows-baseline", False)
    # Exact output of 0.1.10 (git blob b03e2458) for the fixed, non-secret parameters above.
    assert hashlib.sha256(before.encode()).hexdigest() == (
        "07c94338ace4bcf309a0efe32ebbdeac6635e98718e0d22fc3267d0a8fbbc02a"
    )
    candidate = variants.render(SPEC, windows=True, **PARAMS)
    changed = candidate.replace(f"Flush {variants.FINAL_FLUSH}", "Flush 1.9")
    assert changed != candidate
    monkeypatch.setattr(variants, "render", lambda *args, **kwargs: changed)
    assert check("windows-baseline", False) == before
    with pytest.raises(RuntimeError, match="Fluent Bit configuration"):
        check("windows-final", True)


@pytest.mark.parametrize("case,flush,reconnect,reuse", [
    ("windows-baseline", "0.1", False, False),
    ("base", "0.1", False, False),
    ("off", "0.1", True, False),
    ("buffer", "0.1", True, False),
    ("two", "0.1", True, False),
    ("reuse", "0.1", True, True),
    ("windows-dense", "1.8", True, True),
    ("windows-paced", "1.5", True, True),
    ("windows-faster", "1.0", True, True),
    ("windows-load", "0.5", True, True),
    ("windows-load-peer", "0.5", True, True),
    ("windows-six", "0.5", True, True),
    ("windows-six-peer", "0.5", True, True),
    ("windows-trial", "0.7", True, True),
    ("windows-final", variants.FINAL_FLUSH, True, True),
    ("windows-observer", variants.FINAL_FLUSH, True, True),
    ("windows-recovery", variants.FINAL_FLUSH, True, True),
])
def test_effective_configuration_and_https_lifetime(preflight, case, flush, reconnect, reuse):
    check, clients = preflight
    config = check(case, reuse)
    assert f"    Flush {flush}\n" in config
    assert ("net.keepalive Off" in config) == reconnect
    assert ("Buffer_Chunk_Size 128k" in config) == (case == "buffer")
    assert ("Storage.Max_Chunks_Up 2" in config) == (case == "two")
    assert len(clients) == (1 if reuse else 2)


@pytest.mark.parametrize("case,reuse", [("windows-baseline", True), ("windows-final", False)])
def test_wrong_https_mode_aborts_comparison(preflight, case, reuse):
    check, _ = preflight
    with pytest.raises(RuntimeError, match="HTTPS client reuse"):
        check(case, reuse)


def test_recovery_checks_glob_and_drain_separately(preflight):
    check, _ = preflight
    spec = SourceSpec(str(uuid4()), "glob", "C:/input/*.jsonl")
    live = check("windows-recovery", True, spec=spec)
    drain = check("windows-recovery", True, spec=spec, drain=True)
    assert f"    Path {Path(spec.selector)}\n" in live
    assert "    DB C:/state/cursor.db\n" in live
    assert "    Path C:/state/__no_input_while_draining__\n" in drain
    assert "    DB C:/state/drain.db\n" in drain
    assert "    Flush 0.1\n" in drain
    assert "    net.keepalive Off\n" in drain


@pytest.mark.parametrize("case,drain", [("windows-baseline", True), ("unknown", False)])
def test_unexpected_comparison_modes_do_not_start(preflight, case, drain):
    check, clients = preflight
    with pytest.raises(ValueError, match="unsupported"):
        check(case, False, drain=drain)
    assert not clients


@pytest.mark.parametrize("case,original,replacement", [
    ("windows-baseline", "    Workers 1", "    Workers 1\n    net.keepalive Off"),
    ("windows-baseline", "    Flush 0.1", "    Flush 1.8"),
    ("windows-baseline", "    Require_ack_response On", "    Require_ack_response Off"),
    ("windows-final", "    net.keepalive Off", "    Net.Keepalive On"),
    ("windows-final", "    tls.verify On", "    tls.verify On\n    TLS.verify Off"),
    ("windows-final", "    tls.verify On", "    tls.verify Off"),
    ("windows-final", "[OUTPUT]", "[OUTPUT]\n[OUTPUT]"),
])
def test_ambiguous_or_drifted_settings_abort_without_disclosing_keys(
        preflight, monkeypatch, case, original, replacement):
    check, clients = preflight
    baseline = case == "windows-baseline"
    name = "render_baseline" if baseline else "render"
    render = getattr(variants, name)

    def tamper(*args, **kwargs):
        config = render(*args, **kwargs)
        assert original in config
        return config.replace(original, replacement)

    monkeypatch.setattr(variants, name, tamper)
    with pytest.raises(RuntimeError) as failure:
        check(case, not baseline)
    assert PARAMS["shared_key"] not in str(failure.value)
    assert not clients
