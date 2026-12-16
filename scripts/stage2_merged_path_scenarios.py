"""One opt-in check of the merged installed-agent-to-finding path.

The caller owns an isolated Compose project and the installed Tail container.
Only synthetic lines are written to that container's disposable input file.
"""

from __future__ import annotations

import json
import secrets
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import httpx
from sqlalchemy import func, select

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))

from app.cli import ADMIN_ROLE_ID
from app.core.security import hash_password
from app.db import Database
from app.models import (
    AggregateClosure,
    AggregateMembership,
    AggregateTimeExclusion,
    EventArchiveEvent,
    Finding,
    ManagedInput,
    ParsedLog,
    ProcessedKafkaRecord,
)
from app.repositories.sqlalchemy import SqlAlchemyUserRepository
from managed_installed_https_scenarios import _event_codec, _https_origin, _run, _wait


def _nonempty_online_suffix(items: list[dict]) -> list[dict] | None:
    latest = [point for point in items if point["origin"] == "online"][:16]
    if len(latest) != 16:
        return None
    newest = latest[0]["window_index"]
    for offset, point in enumerate(latest):
        if (point["window_index"] != newest - offset
                or point["payload_state"] != "present"
                or point["time_basis"] != "event_time"
                or point["event_count"] < 1):
            return None
        if point["completeness"] == "unknown":
            # The continuous producer has already sent later, future-dated
            # windows. They are reported as exclusions at this snapshot; the
            # present point still has exact nonempty membership for training.
            if point["completeness_reason"] != "event_time_exclusions":
                return None
        elif point["completeness"] != "complete":
            return None
    return latest


def run_stage2_merged_path(
    database: Database, env: dict[str, str], run: Path,
    compose: list[str], command, container: str, agent_id: UUID,
    input_id: UUID, source_id: UUID,
) -> None:
    """Prove that a released Tail event is a member of a detected finding."""
    username = "stage2-merged-" + uuid4().hex[:12]
    password = secrets.token_urlsafe(24)
    with database.session_factory() as session:
        SqlAlchemyUserRepository(session).create_local(
            username, hash_password(password), "Stage 2 merged path", ADMIN_ROLE_ID)
        session.commit()

    origin = _https_origin(env)
    producer_started = False
    with httpx.Client(base_url=origin, verify=str(run / "ca.pem"),
                      trust_env=False, timeout=30) as client:
        login = client.post("/api/v1/auth/local/login", json={
            "username": username, "password": password,
        })
        login.raise_for_status()
        csrf = {"X-CSRF-Token": login.json()["csrf_token"]}

        def request(method: str, path: str, body=None, *, status: int = 200,
                    key: str | None = None):
            headers = dict(csrf) if method != "GET" else {}
            if key is not None:
                headers["Idempotency-Key"] = key
            response = client.request(method, "/api/v1/" + path,
                                      json=body, headers=headers)
            if response.status_code != status:
                raise RuntimeError(f"merged path {path}: HTTP {response.status_code}: "
                                   + response.text[:500])
            return response.json()

        try:
            def input_running() -> bool:
                with database.session_factory() as session:
                    item = session.get(ManagedInput, input_id)
                    return item.state == "active" and item.first_started_at is not None

            _wait("merged Tail active", input_running)
            with database.session_factory() as session:
                if session.scalar(select(func.count()).select_from(ParsedLog).where(
                        ParsedLog.source_id == source_id)):
                    raise RuntimeError("Merged source had an ECS event before the synthetic cohort")

            # The worker is deliberately started after the first Tail records
            # have been released, so the aggregate must read that history from
            # the archive instead of relying on a parallel hot copy.
            # Aggregate creation previews a completed window. The first
            # working window starts after creation; Tail lines below are newer.
            anchor = datetime.now(UTC).replace(microsecond=0) - timedelta(seconds=9)
            rule = {"features": [{"key": "n", "name": "Events", "op": "count"}]}
            schedule = {"boundary": anchor.isoformat(), "timezone": "UTC",
                        "duration_seconds": 3}
            body = {"source_id": str(source_id), "aggregate_rule": rule,
                    "schedule": schedule, "window_start_utc": anchor.isoformat(),
                    "time_basis": "event_time"}
            checked = request("POST", "aggregates/validate", {
                k: body[k] for k in ("source_id", "aggregate_rule", "schedule")
            })
            request("POST", "aggregates/preview", body)
            aggregate = request("POST", "aggregates", {
                **body, "name": "Stage 2 merged path", "rule_hash": checked["rule_hash"],
            }, status=201, key=str(uuid4()))
            aggregate_id = UUID(aggregate["id"])
            request("POST", f"aggregates/{aggregate_id}/start", {}, key=str(uuid4()))

            _run("docker", "exec", container, "sh", "-c",
                 "touch /tmp/stage2-produce && "
                 "(while test -e /tmp/stage2-produce; do "
                 "printf '%s baseline\\n' \"$(date -u -d '+45 seconds' '+%Y-%m-%d %H:%M:%S')\" "
                 ">> /tmp/managed-agent.log; sleep 0.25; done) "
                 ">/tmp/stage2-producer.log 2>&1 &")
            producer_started = True

            def archived_baseline_id() -> UUID | None:
                with database.session_factory() as session:
                    archive_id = session.scalar(select(EventArchiveEvent.event_id).where(
                        EventArchiveEvent.source_identity == source_id).limit(1))
                    return (archive_id if archive_id is not None
                            and session.get(ParsedLog, archive_id) is None else None)

            _wait("installed Tail to archived ECS",
                  lambda: archived_baseline_id() is not None, seconds=120)
            archived_before_aggregate = archived_baseline_id()
            if archived_before_aggregate is None:
                raise RuntimeError("Archive release regressed before aggregate startup")
            with database.session_factory() as session:
                archived = session.get(EventArchiveEvent, archived_before_aggregate)
                if (archived.event_time is None or archived.event_time_reason is not None
                        or not anchor <= archived.event_time <= datetime.now(UTC) + timedelta(seconds=50)):
                    raise RuntimeError("First released ECS time is ineligible for the aggregate: "
                                       + json.dumps({
                                           "event_time": (archived.event_time.isoformat()
                                                          if archived.event_time else None),
                                           "reason": archived.event_time_reason,
                                           "anchor": anchor.isoformat(),
                                       }))
            command([*compose, "up", "--build", "-d", "--wait",
                     "aggregate-worker", "detector-worker"], env=env, timeout=240)

            def points():
                return request("GET", f"aggregates/{aggregate_id}/points?limit=100")["items"]

            try:
                _wait("sixteen archived-input aggregate windows",
                      lambda: _nonempty_online_suffix(points()) is not None, seconds=120)
            except RuntimeError:
                with database.session_factory() as session:
                    hot = session.execute(select(
                        func.count(), func.min(ParsedLog.event_time_utc),
                        func.max(ParsedLog.event_time_utc)).where(
                            ParsedLog.source_identity == source_id)).one()
                    archived = session.execute(select(
                        func.count(), func.min(EventArchiveEvent.event_time),
                        func.max(EventArchiveEvent.event_time)).where(
                            EventArchiveEvent.source_identity == source_id)).one()
                    archive_reasons = session.execute(select(
                        EventArchiveEvent.event_time_reason, func.count()).where(
                            EventArchiveEvent.source_identity == source_id)
                        .group_by(EventArchiveEvent.event_time_reason)).all()
                    source_ids = session.execute(select(
                        EventArchiveEvent.source_id, func.count()).where(
                            EventArchiveEvent.source_identity == source_id)
                        .group_by(EventArchiveEvent.source_id)).all()
                    outcomes = session.execute(select(
                        ProcessedKafkaRecord.result_status, func.count()).where(
                            ProcessedKafkaRecord.source_id == source_id)
                        .group_by(ProcessedKafkaRecord.result_status)).all()
                    exclusions = session.execute(select(
                        AggregateTimeExclusion.reason, func.count()).where(
                            AggregateTimeExclusion.aggregate_id == aggregate_id)
                        .group_by(AggregateTimeExclusion.reason)).all()
                    membership_count = session.scalar(select(func.count()).select_from(
                        AggregateMembership).join(
                            AggregateClosure,
                            AggregateClosure.origin_point_id == AggregateMembership.closure_id)
                        .where(AggregateClosure.aggregate_id == aggregate_id))
                recent = points()[:20]
                print("Merged path aggregate diagnostics: " + json.dumps({
                    "source_id": str(source_id), "anchor": anchor.isoformat(),
                    "now": datetime.now(UTC).isoformat(),
                    "hot": [str(value) for value in hot],
                    "archive": [str(value) for value in archived],
                    "archive_time_reasons": [(str(k), v) for k, v in archive_reasons],
                    "archive_source_ids": [(str(k), v) for k, v in source_ids],
                    "delivery_outcomes": outcomes,
                    "exclusions": exclusions,
                    "memberships": membership_count,
                    "recent_points": [{k: point.get(k) for k in (
                        "window_index", "start_utc", "end_utc", "origin",
                        "event_count", "completeness", "completeness_reason")}
                                      for point in recent],
                }, default=str), flush=True)
                raise
            with database.session_factory() as session:
                first_archive_member = session.scalar(
                    select(AggregateMembership.event_id)
                    .join(AggregateClosure,
                          AggregateClosure.origin_point_id == AggregateMembership.closure_id)
                    .where(AggregateClosure.aggregate_id == aggregate_id,
                           AggregateMembership.event_id == archived_before_aggregate)
                    .limit(1))
                if first_archive_member is None or session.get(ParsedLog, first_archive_member):
                    raise RuntimeError("Aggregate lacks a released installed-agent event member")

            created = request("POST", "detectors", {
                "aggregate_id": str(aggregate_id), "name": "Stage 2 merged RCF",
                "accelerated": False,
                "config": {"trees": 20, "sample_size": 8, "output_after": 8},
            }, status=201, key=str(uuid4()))
            detector_id = UUID(created["detector_id"])
            request("POST", f"detectors/{detector_id}/start", status=202,
                    key=str(uuid4()))

            def detector_running() -> bool:
                card = request("GET", f"detectors/{detector_id}")
                if card["execution_state"] == "failed":
                    raise RuntimeError("Merged path detector failed: " + str(card))
                return card["execution_state"] == "running"

            _wait("merged path detector running", detector_running, seconds=180)

            # Future event time lets HTTPS, Kafka, ECS and release finish before
            # the shock window closes. It remains an online window because the
            # aggregate and detector were both running before this append.
            shock_at = datetime.now(UTC).replace(microsecond=0) + timedelta(seconds=60)
            shock_text = "".join(
                f"{shock_at:%Y-%m-%d %H:%M:%S} shock_{number:03d}\n"
                for number in range(250)
            )
            _run("docker", "exec", "-i", container, "sh", "-c",
                 "cat >> /tmp/managed-agent.log", input_text=shock_text)

            def shock_released() -> bool:
                with database.session_factory() as session:
                    archived = session.scalar(select(func.count()).select_from(EventArchiveEvent).where(
                        EventArchiveEvent.source_identity == source_id,
                        EventArchiveEvent.event_time == shock_at))
                    hot = session.scalar(select(func.count()).select_from(ParsedLog).where(
                        ParsedLog.source_id == source_id,
                        ParsedLog.event_time_utc == shock_at.replace(tzinfo=None)))
                    return archived is not None and archived >= 250 and hot == 0

            _wait("shock ECS release with original IDs", shock_released, seconds=150)

            def finding_members():
                with database.session_factory() as session:
                    return list(session.execute(
                        select(Finding.id, AggregateMembership.event_id)
                        .join(AggregateMembership,
                              Finding.working_point_id == AggregateMembership.closure_id)
                        .join(AggregateClosure,
                              AggregateClosure.origin_point_id == Finding.working_point_id)
                        .join(EventArchiveEvent,
                              EventArchiveEvent.event_id == AggregateMembership.event_id)
                        .where(Finding.detector_id == detector_id,
                               AggregateClosure.aggregate_id == aggregate_id,
                               EventArchiveEvent.source_identity == source_id,
                               EventArchiveEvent.event_time == shock_at)
                        .limit(50)))

            _wait("finding linked to released Tail UUID", finding_members, seconds=120)
            candidates = finding_members()
            codec = _event_codec(env)
            finding_id = None
            shock_id = None
            for candidate_finding, candidate_event in candidates:
                card = client.get(
                    f"/api/v1/events/sources/{source_id}/events/{codec.encode(candidate_event)}")
                card.raise_for_status()
                if card.json()["details"]["raw"].endswith("shock_000"):
                    finding_id, shock_id = candidate_finding, candidate_event
                    break
                if " shock_" in card.json()["details"]["raw"]:
                    finding_id, shock_id = candidate_finding, candidate_event
                    break
            if finding_id is None or shock_id is None:
                raise RuntimeError("Finding membership did not resolve to a shock event API card")

            params = {"timestamp_from": anchor.isoformat(),
                      "timestamp_to": (shock_at + timedelta(seconds=30)).isoformat(),
                      "detector_id": str(detector_id), "limit": 100}
            listing = client.get("/api/v1/findings", params=params)
            listing.raise_for_status()
            if str(finding_id) not in {row["id"] for row in listing.json()["items"]}:
                raise RuntimeError("Linked finding missing from public finding list")
            card = request("GET", f"findings/{finding_id}")
            if (card["source_id"] != str(source_id)
                    or card["detector_id"] != str(detector_id)
                    or card["grade"] <= 0 or card["event_range"] is None):
                raise RuntimeError("Public finding card lost source, detector or event range")
            start = datetime.fromisoformat(card["event_range"]["timestamp_from"])
            end = datetime.fromisoformat(card["event_range"]["timestamp_to"])
            if not start <= shock_at <= end:
                raise RuntimeError("Finding event range omits the linked archived Tail event")
            print("Stage 2 merged path passed: " + json.dumps({
                "agent_id": str(agent_id), "input_id": str(input_id),
                "source_id": str(source_id), "archived_event_id": str(shock_id),
                "aggregate_id": str(aggregate_id), "detector_id": str(detector_id),
                "finding_id": str(finding_id), "finding_grade": card["grade"],
            }), flush=True)
        finally:
            if producer_started:
                _run("docker", "exec", container, "rm", "-f", "/tmp/stage2-produce")
