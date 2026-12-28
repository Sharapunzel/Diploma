"""Check pacing without waiting on the real clock or creating a broker."""

import io
from pathlib import Path
from unittest.mock import Mock, patch


def test_rate_and_payload(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "scripts"))
    import agent_test_profiles as profiles
    import managed_installed_https_scenarios as https
    from pipeline_feed import Tail

    (tmp_path / "ca.pem").write_text("fixture")
    runner = Mock(return_value=None)
    monkeypatch.setattr(https, "run_installed_https_smoke", runner)
    monkeypatch.setattr(profiles, "verify_api_metadata", Mock())
    monkeypatch.setattr(profiles, "verify_kafka_metadata", Mock())
    profiles.run_pipeline_cases([], "isolated", {}, tmp_path, {}, [], "calibrate", None, 5)
    assert runner.call_args.kwargs["pipeline_rate"] == 5

    reference = None
    for rate in (5, 17, 200):
        tail = Tail("test", {}, rate)
        tail.started = 100.0
        tail.pipe = Mock(stdin=io.BytesIO())
        tail.stop.wait = Mock(side_effect=[False, False, True])
        with patch("pipeline_feed.time.monotonic", return_value=100):
            tail._send()
        assert abs(tail.stop.wait.call_args_list[1].args[0] - 10 / rate) < 1e-8
        lines = tail.pipe.stdin.getvalue().splitlines()
        assert len(lines) == 20
        assert all(len(line) == 35 and line[20:32] == f"p{i:010d} ".encode() for i, line in enumerate(lines))
        payload = [s[20:] for s in lines]
        if reference is None:
            reference = payload
        assert reference == payload
