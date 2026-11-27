"""Short Events-page control for the isolated TASK-46 baseline."""

from __future__ import annotations

import os
from collections.abc import Callable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NPM = "npm.cmd" if os.name == "nt" else "npm"


def check_ingest_events_ui(
    command: Callable,
    env: dict[str, str],
    source_id: str,
    rid: str,
    event_timestamp: str,
    admin_username: str,
    admin_password: str,
) -> None:
    """Assert one stored synthetic record is visible through the real React page."""
    run = Path(env["TEMP"]).resolve()
    if not run.is_relative_to(ROOT / ".test_runs" / "runs"):
        raise RuntimeError("Browser control requires an isolated run directory")
    browser_env = {
        **env,
        "TASK46_BROWSER_SOURCE": source_id,
        "TASK46_BROWSER_RID": rid,
        "TASK46_BROWSER_EVENT_TIMESTAMP": event_timestamp,
        "TASK46_BROWSER_USERNAME": admin_username,
        "TASK46_BROWSER_PASSWORD": admin_password,
        "PLAYWRIGHT_BASE_URL": f"http://127.0.0.1:{env['PROXY_BIND'].rsplit(':', 2)[1]}",
    }
    if not browser_env.get("PLAYWRIGHT_CHROME_PATH"):
        for candidate in (
            r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
        ):
            if Path(candidate).is_file():
                browser_env["PLAYWRIGHT_CHROME_PATH"] = candidate
                break
    command(
        [NPM, "run", "test:browser", "--", "ingest_baseline.live.spec.ts", "--output",
         str(run / "ingest-browser")],
        env=browser_env,
        cwd=ROOT / "frontend",
        timeout=90,
    )
