"""Synthetic managed-agent HTTPS-to-ECS scenario on an isolated Compose profile."""

from __future__ import annotations

import json
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

import httpx
from sqlalchemy import func, select

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))

from app.db import Database
from app.models import (
    AgentDelivery,
    ManagedInput,
    ManagedSample,
    ManagedTopic,
    Normalizer,
    ParsedLog,
    ProcessedKafkaRecord,
    Source,
)
from app.repositories.sqlalchemy.managed_agents import SqlAlchemyManagedAgentRepository
from app.services.implementations.managed_agents import (
    ManagedAgentService,
)


def _wait(label: str, condition, seconds: int = 90) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.5)
    raise RuntimeError(f"Managed HTTPS scenario timed out: {label}")


def _rule() -> dict:
    return {"format_version": 1, "variants": [{
        "key": "plain", "priority": 1,
        "when": {"kind": "prefix", "value": "ok"},
        "blocks": [
            {"key": "message", "kind": "map_ecs", "target": "message",
             "source": {"ref": "log"}, "required": True},
            {"key": "event_time", "kind": "map_ecs", "target": "@timestamp",
             "source": {"literal": "2026-12-03T00:00:00Z"}, "required": True},
        ],
    }]}


def _assert_network_boundary(project: str, production: bool) -> None:
    def bindings(service: str) -> dict:
        result = subprocess.run(["docker", "inspect", f"{project}-{service}-1"],
                                text=True, capture_output=True, check=True, timeout=15)
        return json.loads(result.stdout)[0]["HostConfig"]["PortBindings"] or {}

    ingest = bindings("agent-ingest")
    proxy = bindings("proxy")
    kafka = bindings("kafka")
    if ingest:
        raise RuntimeError("agent ingest HTTP was published outside Compose")
    if production and (kafka or set(proxy) != {"443/tcp"}):
        raise RuntimeError("production published Kafka or non-HTTPS proxy port")
    print("Managed runtime network boundary confirmed", flush=True)


def run_managed_https_smoke(_compose: list[str], env: dict[str, str],
                            project: str, run: Path, *, production: bool) -> None:
    origin = (env["PUBLIC_ORIGIN"] if production else
              "https://localhost:" + env["DEV_HTTPS_BIND"].split(":")[1])
    ca = run / "ca.pem"
    database = Database(env["TEST_DATABASE_URL"])
    try:
        _assert_network_boundary(project, production)
        with httpx.Client(base_url=origin, verify=str(ca), trust_env=False,
                          timeout=50) as client:
            readiness = ["not attempted"]

            def api_ready() -> bool:
                try:
                    response = client.get("/api/v1/health/ready", timeout=5)
                    readiness[0] = f"HTTP {response.status_code}"
                    return response.status_code == 200
                except httpx.HTTPError as exc:
                    readiness[0] = type(exc).__name__
                    return False

            try:
                _wait("HTTPS API readiness", api_ready)
            except RuntimeError as exc:
                raise RuntimeError(f"{exc}; last result: {readiness[0]}") from exc
            # The generated CA is local to this profile. System trust must reject it.
            try:
                with httpx.Client(base_url=origin, verify=True,
                                  trust_env=False, timeout=5) as untrusted:
                    untrusted.post("/api/v1/agent-control/enroll", json={})
            except httpx.ConnectError:
                pass
            else:
                raise RuntimeError("untrusted HTTPS certificate was accepted")

            with database.session_factory() as session:
                service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
                created = service.create_agent("synthetic managed edge", "linux")
                agent_id = UUID(created["agent_id"])
                normalizer = Normalizer(name=f"managed-rule-{uuid4()}", rule=_rule())
                second_normalizer = Normalizer(
                    name=f"managed-second-rule-{uuid4()}", rule=_rule())
                session.add_all([normalizer, second_normalizer])
                session.commit()
                normalizer_id = normalizer.id
                second_normalizer_id = second_normalizer.id
            enrolled = client.post("/api/v1/agent-control/enroll", json={
                "protocol_version": "agent_control_v1", "code": created["registration_code"],
                "verifier": str(uuid4()),
                "host_name": "synthetic-edge", "os_kind": "linux",
            })
            enrolled.raise_for_status()
            identity = enrolled.json()
            if identity["agent_id"] != str(agent_id):
                raise RuntimeError("enrollment identity changed")
            print("Managed HTTPS enrollment confirmed", flush=True)
            replay = client.post("/api/v1/agent-control/enroll", json={
                "protocol_version": "agent_control_v1", "code": created["registration_code"],
                "verifier": str(uuid4()),
                "os_kind": "linux",
            })
            if replay.status_code != 401:
                raise RuntimeError("registration code was reusable")
            control_headers = {"Authorization": f"Bearer {identity['control_secret']}",
                               "X-Agent-ID": str(agent_id)}
            ingest_headers = {"Authorization": f"Bearer {identity['ingest_secret']}",
                              "X-Agent-ID": str(agent_id)}
            report_seq = 0
            revision = 0

            def poll() -> dict:
                response = client.post("/api/v1/agent-control/poll", headers=control_headers,
                                       json={"protocol_version": "agent_control_v1",
                                             "agent_id": str(agent_id), "revision": revision})
                response.raise_for_status()
                command = response.json()["command"]
                if command is None:
                    raise RuntimeError("expected a managed command")
                return command

            def apply(command: dict, outcome: dict | None = None) -> None:
                nonlocal report_seq, revision
                report_seq += 1
                revision = command["revision"]
                response = client.post("/api/v1/agent-control/report", headers=control_headers,
                                       json={"protocol_version": "agent_control_v1",
                                             "agent_id": str(agent_id),
                                             "report_seq": report_seq,
                                             "command_id": command["command_id"],
                                             "revision": revision, "status": "applied",
                                             "observed_at": datetime.now(UTC).isoformat(),
                                             "outcome": outcome or {}, "observations": {}})
                response.raise_for_status()
                if response.json()["report_seq"] != report_seq:
                    raise RuntimeError("control report was not confirmed")

            def topic_ready(source_id: UUID | None) -> bool:
                with database.session_factory() as session:
                    return session.scalar(select(ManagedTopic.id).where(
                        ManagedTopic.agent_id == agent_id,
                        ManagedTopic.source_id == source_id,
                        ManagedTopic.state == "ready").limit(1)) is not None

            _wait("agent sample topic", lambda: topic_ready(None))
            print("Managed sample topic provisioned", flush=True)
            with database.session_factory() as session:
                entry = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).create_input(agent_id, {
                    "kind": "file", "selector": "/var/log/synthetic-managed.log",
                    "read_from_head": True,
                })
                input_id = entry.id
            prepare = poll()
            if prepare["type"] != "prepare_source" or prepare["input_id"] != str(input_id):
                raise RuntimeError("input preparation command mismatch")
            apply(prepare)
            with database.session_factory() as session:
                sample_run = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).sample(input_id)
                draft_id = session.get(ManagedInput, input_id).draft_id
            sample_command = poll()
            if sample_command["type"] != "sample_source":
                raise RuntimeError("sample command mismatch")
            sample = {"protocol_version": "agent_ingest_v1", "batch_id": str(uuid4()),
                      "agent_id": str(agent_id), "input_id": str(input_id),
                      "kind": "sample", "draft_id": str(draft_id),
                      "sample_run_id": str(sample_run),
                      "records": [{"delivery_id": str(uuid4()), "ordinal": 0,
                                   "timestamp": datetime.now(UTC).isoformat(),
                                   "log": "ok sample only"}]}
            response = client.post("/api/v1/agent-ingest/batches", headers=ingest_headers,
                                   json=sample)
            response.raise_for_status()
            apply(sample_command, {"count": 1})
            with database.session_factory() as session:
                entry = session.get(ManagedInput, input_id)
                if not entry.sample_ready or session.scalar(select(func.count()).select_from(
                        ManagedSample).where(ManagedSample.input_id == input_id)) != 1:
                    raise RuntimeError("sample was not isolated and persisted")
                print("Managed sample persisted outside ECS", flush=True)
                source = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).activate(
                    input_id, "synthetic source", normalizer_id)
                source_id = source.id
            _wait("work topic", lambda: topic_ready(source_id))
            activate = poll()
            if activate["type"] != "activate_source":
                raise RuntimeError("activation command mismatch")
            apply(activate)
            print("Managed source activated through control channel", flush=True)

            with database.session_factory() as session:
                second_entry = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).create_input(agent_id, {
                    "kind": "file", "selector": "/var/log/synthetic-managed-second.log",
                    "read_from_head": True,
                })
                second_input_id = second_entry.id
            second_prepare = poll()
            if (second_prepare["type"] != "prepare_source"
                    or second_prepare["input_id"] != str(second_input_id)):
                raise RuntimeError("second input preparation command mismatch")
            apply(second_prepare)
            with database.session_factory() as session:
                second_sample_run = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).sample(second_input_id)
                second_draft_id = session.get(ManagedInput, second_input_id).draft_id
            second_sample_command = poll()
            if second_sample_command["type"] != "sample_source":
                raise RuntimeError("second sample command mismatch")
            second_sample = {"protocol_version": "agent_ingest_v1",
                             "batch_id": str(uuid4()), "agent_id": str(agent_id),
                             "input_id": str(second_input_id), "kind": "sample",
                             "draft_id": str(second_draft_id),
                             "sample_run_id": str(second_sample_run),
                             "records": [{"delivery_id": str(uuid4()), "ordinal": 0,
                                          "timestamp": datetime.now(UTC).isoformat(),
                                          "log": "ok second sample"}]}
            client.post("/api/v1/agent-ingest/batches", headers=ingest_headers,
                        json=second_sample).raise_for_status()
            apply(second_sample_command, {"count": 1})
            with database.session_factory() as session:
                second_source = ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).activate(
                    second_input_id, "synthetic second source", second_normalizer_id)
                second_source_id = second_source.id
            if second_input_id == input_id or second_source_id == source_id:
                raise RuntimeError("two inputs or work sources were conflated")
            _wait("second work topic", lambda: topic_ready(second_source_id))
            second_activate = poll()
            if second_activate["type"] != "activate_source":
                raise RuntimeError("second activation command mismatch")
            apply(second_activate)

            timestamp = datetime.now(UTC).isoformat()
            first, second, oversized = (str(uuid4()) for _ in range(3))

            def work(deliveries: list[dict], *, target_input: UUID = input_id,
                     target_source: UUID = source_id) -> dict:
                return {"protocol_version": "agent_ingest_v1", "batch_id": str(uuid4()),
                        "agent_id": str(agent_id), "input_id": str(target_input),
                        "source_id": str(target_source), "kind": "work",
                        "records": deliveries}

            def post_work_with_retry(batch: dict) -> None:
                # Topic ACL and producer metadata can converge after the DB
                # marks a new topic ready. Retry the identical delivery IDs.
                deadline = time.monotonic() + 90
                last = "not attempted"
                while time.monotonic() < deadline:
                    response = client.post("/api/v1/agent-ingest/batches",
                                           headers=ingest_headers, json=batch)
                    if response.status_code == 200:
                        if response.json()["confirmed_records"] != len(batch["records"]):
                            raise RuntimeError("Kafka callback count mismatch")
                        return
                    if response.status_code not in {429, 503}:
                        response.raise_for_status()
                    last = f"HTTP {response.status_code}: {response.text[:120]}"
                    time.sleep(1)
                raise RuntimeError(f"work delivery not confirmed: {last}")

            second_delivery = {"delivery_id": str(uuid4()),
                               "timestamp": timestamp, "log": "ok second source"}
            post_work_with_retry(work([second_delivery], target_input=second_input_id,
                                      target_source=second_source_id))

            originals = work([
                {"delivery_id": first, "timestamp": timestamp, "log": "ok same text"},
                {"delivery_id": second, "timestamp": timestamp, "log": "ok same text"},
            ])
            for batch in (originals, work([originals["records"][0]]),
                          work([{"delivery_id": oversized, "timestamp": timestamp,
                                 "payload_too_large": True}])):
                response = client.post("/api/v1/agent-ingest/batches",
                                       headers=ingest_headers, json=batch)
                response.raise_for_status()
                if response.json()["confirmed_records"] != len(batch["records"]):
                    raise RuntimeError("Kafka callback count mismatch")
            foreign = work([originals["records"][0]])
            foreign["input_id"] = str(second_input_id)
            if client.post("/api/v1/agent-ingest/batches", headers=ingest_headers,
                           json=foreign).status_code != 403:
                raise RuntimeError("foreign input was accepted")

            def durable() -> bool:
                with database.session_factory() as session:
                    records = list(session.scalars(select(ProcessedKafkaRecord).where(
                        ProcessedKafkaRecord.source_id == source_id)))
                    logs = list(session.scalars(select(ParsedLog).where(
                        ParsedLog.source_id == source_id)))
                    deliveries = list(session.scalars(select(AgentDelivery).where(
                        AgentDelivery.source_id == source_id)))
                    second_logs = list(session.scalars(select(ParsedLog).where(
                        ParsedLog.source_id == second_source_id)))
                    return (len(records) == 4 and len(logs) == 2
                            and len(deliveries) == 3
                            and len(second_logs) == 1
                            and second_logs[0].ecs_data.get("message") == "ok second source"
                            and sum(item.duplicate_of_id is not None for item in records) == 1
                            and sum(item.result_status == "failed" for item in records) == 1
                            and all(item.ecs_data.get("message") == "ok same text"
                                    for item in logs))

            _wait("four physical Kafka offsets and three unique durable results", durable)
            print("Managed delivery dedup and marker persisted", flush=True)
            boundary_logs = [
                "ok" + "a" * (1024 * 1024 - 2),
                "ok" + "\\" * 600_000,
                "ok" + '"' * 600_000,
                "ok" + "\x01" * 600_000,
                "ok" + "🙂" * 250_000,
            ]
            boundary_ids = [str(uuid4()) for _ in boundary_logs]
            for delivery_id, log in zip(boundary_ids, boundary_logs, strict=True):
                post_work_with_retry(work([{
                    "delivery_id": delivery_id, "timestamp": timestamp, "log": log,
                }]))

            def boundaries_durable() -> bool:
                with database.session_factory() as session:
                    count = session.scalar(select(func.count()).select_from(
                        AgentDelivery).where(AgentDelivery.delivery_id.in_(boundary_ids)))
                    return count == len(boundary_ids)

            _wait("five JSON expansion boundaries processed", boundaries_durable,
                  seconds=180)
            with database.session_factory() as session:
                rows = session.execute(select(
                    AgentDelivery.delivery_id, AgentDelivery.result_status,
                    ParsedLog.ecs_data).outerjoin(
                        ParsedLog, ParsedLog.processed_record_id ==
                        AgentDelivery.processed_record_id).where(
                            AgentDelivery.delivery_id.in_(boundary_ids))).all()
                messages = {str(delivery_id): (status, None if ecs is None else ecs.get("message"))
                            for delivery_id, status, ecs in rows}
                failures = [
                    (i, messages.get(delivery_id, ("missing", None))[0],
                     None if messages.get(delivery_id, (None, None))[1] is None
                     else len(messages[delivery_id][1]))
                    for i, (delivery_id, log) in enumerate(zip(
                        boundary_ids, boundary_logs, strict=True))
                    if messages.get(delivery_id) != ("complete", log)
                ]
                if failures:
                    raise RuntimeError(f"JSON boundary ECS mismatch (index, status, message length): {failures}")
            print("Managed UTF-8/JSON boundaries persisted without false markers", flush=True)
            with database.session_factory() as session:
                ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).stop_input(input_id)
            stop = poll()
            if stop["type"] != "stop_source":
                raise RuntimeError("stop command mismatch")
            apply(stop)

            def paused() -> bool:
                with database.session_factory() as session:
                    entry = session.get(ManagedInput, input_id)
                    source = session.get(Source, source_id)
                    return entry.state == "paused" and not source.is_enabled

            _wait("Kafka residue drained", paused)
            with database.session_factory() as session:
                if (session.get(ManagedInput, second_input_id).state != "active"
                        or not session.get(Source, second_source_id).is_enabled):
                    raise RuntimeError("pausing first source changed the second")
            second_after_pause = {"delivery_id": str(uuid4()),
                                  "timestamp": timestamp, "log": "ok second still active"}
            post_work_with_retry(work([second_after_pause], target_input=second_input_id,
                                      target_source=second_source_id))

            def second_still_active() -> bool:
                with database.session_factory() as session:
                    return session.scalar(select(func.count()).select_from(ParsedLog).where(
                        ParsedLog.source_id == second_source_id)) == 2

            _wait("second source survived first pause", second_still_active)
            print("Managed source paused after Kafka drain", flush=True)
            with database.session_factory() as session:
                ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).remove_input(input_id)
            remove = poll()
            if remove["type"] != "remove_source":
                raise RuntimeError("remove command mismatch")
            apply(remove)

            def removed() -> bool:
                with database.session_factory() as session:
                    entry = session.get(ManagedInput, input_id)
                    source = session.get(Source, source_id)
                    sample_count = session.scalar(select(func.count()).select_from(
                        ManagedSample).where(ManagedSample.input_id == input_id))
                    topic = session.scalar(select(ManagedTopic).where(
                        ManagedTopic.agent_id == agent_id,
                        ManagedTopic.source_id == source_id).limit(1))
                    return (entry.state == "removed" and source.is_archived
                            and not source.is_enabled and sample_count == 0
                            and (topic is None or topic.state == "removing"))

            _wait("removed source has no raw sample or active work topic", removed)
            with database.session_factory() as session:
                stop_result = ManagedAgentService(
                    SqlAlchemyManagedAgentRepository(session)
                ).stop_agent(agent_id)
            if stop_result["status"] != "stopping":
                raise RuntimeError("agent stop was not scheduled")
            stop_all = poll()
            if stop_all["type"] != "stop_all_sources":
                raise RuntimeError("agent stop command mismatch")
            apply(stop_all)

            def second_drained() -> bool:
                with database.session_factory() as session:
                    entry = session.get(ManagedInput, second_input_id)
                    return entry.state == "paused" and entry.drain_warning is None

            _wait("second source drained before agent revoke", second_drained)
            with database.session_factory() as session:
                ManagedAgentService(SqlAlchemyManagedAgentRepository(session)).revoke_agent(agent_id)
            if client.post("/api/v1/agent-ingest/batches", headers=ingest_headers,
                           json=work([originals["records"][0]])).status_code != 401:
                raise RuntimeError("revoked ingest secret was accepted")
            if client.post("/api/v1/agent-control/poll", headers=control_headers,
                           json={"protocol_version": "agent_control_v1",
                                 "agent_id": str(agent_id), "revision": revision}).status_code != 401:
                raise RuntimeError("revoked control secret was accepted")
            print("Managed HTTPS Nginx -> Kafka -> ECS, sample, dedup, marker, drain, remove and revoke passed",
                  flush=True)
    finally:
        database.dispose()
