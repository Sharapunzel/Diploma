"""An explicit legacy risk decision follows a real server drain attempt."""

import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from sqlalchemy import select
from test_legacy_source_removal55 import Security
from test_managed_agent_fix52_2 import _source as managed_source

from app.api.v1.endpoints.connections import router
from app.core.errors import DomainError
from app.dependencies import get_principal, get_source_service
from app.models import (
    Aggregate,
    AggregateClosure,
    AggregateSchedule,
    EventArchivePart,
    Finding,
    KafkaConnection,
    Normalizer,
    ParsedLog,
    ProcessedKafkaRecord,
    Source,
)
from app.repositories.sqlalchemy import SqlAlchemyUnitOfWork
from app.repositories.sqlalchemy.administration import SqlAlchemyNormalizerRepository
from app.repositories.sqlalchemy.connections import (
    SqlAlchemyKafkaConnectionRepository,
    SqlAlchemySourceRepository,
)
from app.repositories.sqlalchemy.managed_drain import SqlAlchemyManagedDrainStore
from app.services.implementations.connections import SourceServiceImpl
from app.services.implementations.legacy_source_drain import LegacySourceDrainService


class Metadata:
    def metadata_for_topic(self, *_args):
        return SimpleNamespace(
            cluster_identity="legacy-cluster",
            topics=[SimpleNamespace(identity="current-generation")],
        )


class UnavailableMetadata:
    def metadata_for_topic(self, *_args):
        raise TimeoutError("synthetic broker timeout")


def _consumer(monkeypatch, high=2):
    class Consumer:
        def __init__(self, _options):
            pass

        def list_topics(self, topic, timeout):
            return SimpleNamespace(
                topics={topic: SimpleNamespace(error=None, partitions={0: object()})}
            )

        def get_watermark_offsets(self, _partition, timeout):
            return 0, high

        def close(self):
            pass

    monkeypatch.setattr("confluent_kafka.Consumer", Consumer)
    monkeypatch.setattr(
        "confluent_kafka.TopicPartition", lambda topic, partition: (topic, partition)
    )


def _seed(database):
    connection_id, source_id, older_id, part_id, finding_id = (uuid4() for _ in range(5))
    schedule_id, aggregate_id, point_id = uuid4(), uuid4(), uuid4()
    now = datetime.now(UTC)
    end = now + timedelta(minutes=1)
    with database.session_factory() as session:
        normalizer = Normalizer(
            name=f"risk-rule-{uuid4()}", rule={"format_version": 1, "variants": []}
        )
        session.add_all(
            [
                KafkaConnection(
                    id=connection_id,
                    name=f"historical-{uuid4()}",
                    cluster_identity="legacy-cluster",
                    bootstrap_servers=["localhost:9092"],
                    security_protocol="PLAINTEXT",
                    extra_config={},
                ),
                normalizer,
            ]
        )
        session.flush()
        session.add_all(
            [
                Source(
                    id=older_id,
                    source_type="kafka",
                    name="Older source",
                    connection_id=connection_id,
                    topic_name="legacy-events",
                    kafka_topic_identity=None,
                    is_enabled=False,
                    is_archived=True,
                    origin_connection_name="Earlier connection",
                    removal_state="archived",
                ),
                Source(
                    id=source_id,
                    source_type="kafka",
                    name="Unknown source",
                    connection_id=connection_id,
                    topic_name="legacy-events",
                    kafka_topic_identity=None,
                    normalizer_id=normalizer.id,
                    is_enabled=False,
                    is_archived=False,
                ),
                ProcessedKafkaRecord(
                    connection_id=connection_id,
                    connection_identity=connection_id,
                    kafka_topic_identity=None,
                    source_id=older_id,
                    normalizer_id=normalizer.id,
                    kafka_topic="legacy-events",
                    kafka_partition=0,
                    kafka_offset=0,
                    result_status="complete",
                    backend_received_at=now,
                    backend_processed_at=now,
                ),
                ParsedLog(
                    source_id=source_id,
                    source_identity=source_id,
                    connection_id=connection_id,
                    normalizer_id=normalizer.id,
                    normalizer_version=1,
                    normalizer_name=normalizer.name,
                    source_name="Unknown source",
                    connection_name="Historical connection",
                    kafka_topic="legacy-events",
                    kafka_partition=0,
                    kafka_offset=0,
                    deduplication_key=f"risk-{uuid4()}",
                    fluent_bit_collected_at=now,
                    backend_received_at=now,
                    backend_processed_at=now,
                    raw="saved event",
                    ecs_data={"message": "saved"},
                ),
                EventArchivePart(
                    id=part_id,
                    source_identity=source_id,
                    relative_path=f"synthetic-risk-{part_id}.zst",
                    format_version=1,
                    event_count=1,
                    uncompressed_bytes=100,
                    file_bytes=50,
                    index_bytes=10,
                    file_sha256="0" * 64,
                    sealed_at=now,
                ),
            ]
        )
        session.flush()
        session.add(
            AggregateSchedule(
                id=schedule_id,
                source_identity=source_id,
                anchor_utc=now,
                duration_seconds=60,
                semantic_basis="event_time",
            )
        )
        session.flush()
        session.add(
            Aggregate(
                id=aggregate_id,
                schedule_id=schedule_id,
                name="Saved aggregate",
                source_identity=source_id,
                source_name="Unknown source",
                source_type="kafka",
                rule={},
                rule_hash="synthetic",
                original_boundary="synthetic",
                timezone="UTC",
                created_at=now,
                created_by=uuid4(),
                request_key=f"risk-{uuid4()}",
                request_hash="synthetic",
                semantic_basis="event_time",
                execution_mode="event_time",
            )
        )
        session.flush()
        session.add(
            AggregateClosure(
                origin_point_id=point_id,
                aggregate_id=aggregate_id,
                schedule_id=schedule_id,
                source_identity=source_id,
                window_index=0,
                start_utc=now,
                end_utc=end,
                time_basis="event_time",
                origin="archive",
                snapshot_reference_at=end,
                closed_at=end,
                payload_state="cleared",
                point_kind="working",
            )
        )
        session.flush()
        session.add(
            Finding(
                id=finding_id,
                detector_id=uuid4(),
                working_point_id=point_id,
                created_at=now,
                data={"source_id": str(source_id)},
            )
        )
        session.commit()
        parsed_id = session.scalar(select(ParsedLog.id).where(ParsedLog.source_id == source_id))
        return connection_id, source_id, older_id, normalizer.id, parsed_id, part_id, finding_id


def _service(session, uow=None):
    return SourceServiceImpl(
        SqlAlchemySourceRepository(session),
        SqlAlchemyKafkaConnectionRepository(session),
        SqlAlchemyNormalizerRepository(session),
        uow or SqlAlchemyUnitOfWork(session),
        Metadata(),
        5,
    )


def _app(service, rights, actor):
    app = FastAPI()
    app.include_router(router)

    @app.exception_handler(DomainError)
    async def domain_error(_request, exc):
        return JSONResponse({"code": exc.code}, status_code=exc.status_code)

    app.dependency_overrides[get_principal] = lambda: (
        None,
        SimpleNamespace(id=actor[0]),
        SimpleNamespace(permissions=rights),
    )
    app.dependency_overrides[get_source_service] = lambda: service
    return app


def _worker(database, metadata=None):
    return LegacySourceDrainService(
        SqlAlchemyManagedDrainStore(database), metadata or Metadata(), Security(), 5
    )


def test_legacy_risk_requires_worker_then_preserves_history_and_actor(
    isolated_migration_database,
    monkeypatch,
):
    _, database = isolated_migration_database
    _consumer(monkeypatch)
    connection_id, source_id, older_id, normalizer_id, parsed_id, part_id, finding_id = _seed(
        database
    )
    actor = [uuid4()]
    first_actor = actor[0]
    rights = {"sources.read"}
    with database.session_factory() as session:
        service = _service(session)
        app = _app(service, rights, actor)
        source_url = f"/sources/{source_id}"
        risk_url = f"{source_url}/accept-unproven-removal"
        unverified = {"observed_removal_unknown_checked_at": "2026-01-01T00:00:00Z"}
        with TestClient(app) as client:
            assert client.post(risk_url, json=unverified).status_code == 403
            rights.add("sources.write")
            assert client.post(risk_url, json=unverified).status_code == 409
            started = client.delete(source_url)
            assert started.status_code == 202
            assert started.json()["removal_warning"] is None
            assert started.json()["removal_unknown_checked_at"] is None
            assert not started.json()["removal_risk_accepted"]
            assert client.post(risk_url, json=unverified).status_code == 409
            assert client.delete(source_url).json()["removal_unknown_checked_at"] is None
            assert not _worker(database).reconcile_one()
            session.expire_all()
            checked = client.get(source_url).json()
            assert checked["removal_warning"] == "identity_history_unknown"
            assert checked["removal_unknown_checked_at"] is not None
            assert checked["normalizer_id"] == str(normalizer_id)
            assert not checked["is_archived"]
            observed = {
                "observed_removal_unknown_checked_at": checked["removal_unknown_checked_at"]
            }
            assert (
                client.delete(source_url).json()["removal_unknown_checked_at"]
                == checked["removal_unknown_checked_at"]
            )
            assert not _worker(database).reconcile_one()
            session.expire_all()
            assert (
                client.get(source_url).json()["removal_unknown_checked_at"]
                == checked["removal_unknown_checked_at"]
            )
            assert not _worker(database, UnavailableMetadata()).reconcile_one()
            session.expire_all()
            blocked = client.get(source_url).json()
            assert blocked["removal_warning"] == "kafka_metadata_unavailable"
            assert client.post(risk_url, json=observed).status_code == 409
            session.rollback()  # A real request closes its session after the rejection.
            assert not _worker(database).reconcile_one()
            session.expire_all()
            fresh = client.get(source_url).json()
            assert fresh["removal_warning"] == "identity_history_unknown"
            assert fresh["removal_unknown_checked_at"] != checked["removal_unknown_checked_at"]
            assert client.post(risk_url, json=observed).status_code == 409
            session.expire_all()
            assert client.get(source_url).json()["normalizer_id"] == str(normalizer_id)
            assert not client.get(source_url).json()["is_archived"]
            observed = {"observed_removal_unknown_checked_at": fresh["removal_unknown_checked_at"]}
            removed = client.post(risk_url, json=observed)
            assert removed.status_code == 200
            result = removed.json()
            assert result["id"] == str(source_id)
            assert result["is_archived"] and not result["is_enabled"]
            assert result["removal_state"] == "archived"
            assert result["removal_warning"] == "unproven_backlog_risk_accepted"
            assert result["removal_risk_accepted"]
            assert result["removal_risk_accepted_by_user_id"] == str(first_actor)
            assert result["removal_risk_reason"] == "identity_history_unknown"
            assert result["removal_risk_accepted_at"] is not None
            assert result["normalizer_id"] is None
            actor[0] = uuid4()
            repeated = client.post(risk_url, json=observed)
            assert repeated.status_code == 200
            assert repeated.json()["removal_risk_accepted_by_user_id"] == str(first_actor)
            assert repeated.json()["removal_risk_accepted_at"] == result["removal_risk_accepted_at"]
            assert (
                client.delete(source_url).json()["removal_risk_accepted_at"]
                == result["removal_risk_accepted_at"]
            )
    with database.session_factory() as reopened:
        source = reopened.get(Source, source_id)
        assert source.removal_boundary is None
        assert source.origin_connection_name is not None
        assert source.connection_id == connection_id
        assert source.removal_risk_accepted_by_user_id == first_actor
        assert reopened.get(Source, older_id).is_archived
        assert reopened.get(ParsedLog, parsed_id).source_id == source_id
        assert reopened.get(EventArchivePart, part_id).source_identity == source_id
        assert reopened.get(Finding, finding_id).data["source_id"] == str(source_id)
        assert (
            reopened.scalar(
                select(ProcessedKafkaRecord.id).where(ProcessedKafkaRecord.source_id == older_id)
            )
            is not None
        )
        reopened.add(
            Source(
                id=uuid4(),
                source_type="kafka",
                name="Replacement source",
                connection_id=connection_id,
                topic_name="replacement-events",
                kafka_topic_identity="replacement-generation",
                normalizer_id=normalizer_id,
                is_enabled=False,
                is_archived=False,
            )
        )
        reopened.commit()  # The archived source released its normalizer.


def test_legacy_risk_rejects_broker_errors_other_states_and_pending_revoke(
    isolated_migration_database,
    monkeypatch,
):
    _, database = isolated_migration_database
    _consumer(monkeypatch)
    _, source_id, _, normalizer_id, *_ = _seed(database)
    actor = [uuid4()]
    with database.session_factory() as session:
        service = _service(session)
        service.delete(source_id)
        url = f"/sources/{source_id}/accept-unproven-removal"
        unverified = {"observed_removal_unknown_checked_at": "2026-01-01T00:00:00Z"}
        with TestClient(_app(service, {"sources.write"}, actor)) as client:
            assert not _worker(database, UnavailableMetadata()).reconcile_one()
            session.expire_all()
            assert session.get(Source, source_id).removal_warning == "kafka_metadata_unavailable"
            assert session.get(Source, source_id).removal_unknown_checked_at is None
            assert client.post(url, json=unverified).status_code == 409
            normalizer = session.get(Normalizer, normalizer_id)
            normalizer.rule = {"format_version": 0}
            session.commit()
            assert not _worker(database).reconcile_one()
            session.expire_all()
            assert session.get(Source, source_id).removal_warning == "normalizer_unavailable"
            assert client.post(url, json=unverified).status_code == 409
            normalizer.rule = {"format_version": 1, "variants": []}
            session.commit()
            assert not _worker(database).reconcile_one()
            session.expire_all()
            source = session.get(Source, source_id)
            assert source.removal_warning == "identity_history_unknown"
            observed = {
                "observed_removal_unknown_checked_at": source.removal_unknown_checked_at.isoformat()
            }
            source.removal_warning = "offset_history_incomplete"
            session.commit()
            assert client.post(url, json=observed).status_code == 409
            source.removal_warning = "identity_history_unknown"
            source.removal_state = "revoking"
            session.commit()
            assert client.post(url, json=observed).status_code == 409
            source.removal_state = "draining"
            source.removal_operation_id = uuid4()  # Missing or pending revoke is never enough.
            session.commit()
            assert client.post(url, json=observed).status_code == 409
            source.removal_operation_id = None
            session.commit()
            assert not _worker(database, UnavailableMetadata()).reconcile_one()
            session.expire_all()
            assert session.get(Source, source_id).removal_warning == "kafka_metadata_unavailable"
            assert client.post(url, json=observed).status_code == 409


def test_legacy_risk_rejects_managed_source_and_rolls_back_failed_commit(
    isolated_migration_database,
    monkeypatch,
):
    _, database = isolated_migration_database
    _consumer(monkeypatch)
    _, source_id, *_ = _seed(database)
    managed_agent_id, _, _, managed_source_id, _ = managed_source(database)
    assert managed_agent_id is not None
    actor = [uuid4()]
    with database.session_factory() as session:
        service = _service(session)
        with TestClient(_app(service, {"sources.write"}, actor)) as client:
            response = client.post(
                f"/sources/{managed_source_id}/accept-unproven-removal",
                json={"observed_removal_unknown_checked_at": "2026-01-01T00:00:00Z"},
            )
            assert response.status_code == 409
            assert response.json()["code"] == "managed_source_lifecycle_required"
        service.delete(source_id)
    assert not _worker(database).reconcile_one()

    class FailingUnitOfWork(SqlAlchemyUnitOfWork):
        def commit(self):
            self.session.flush()
            raise RuntimeError("synthetic transaction failure")

    with database.session_factory() as session:
        service = _service(session, FailingUnitOfWork(session))
        checked_at = session.get(Source, source_id).removal_unknown_checked_at
        with pytest.raises(RuntimeError, match="synthetic transaction failure"):
            service.accept_unproven_removal(source_id, actor[0], checked_at)
    with database.session_factory() as reopened:
        source = reopened.get(Source, source_id)
        assert source.removal_state == "draining" and not source.is_archived
        assert source.normalizer_id is not None
        assert not source.removal_risk_accepted
        assert source.removal_risk_accepted_by_user_id is None


def test_legacy_risk_migration_downgrades_only_without_evidence(
    isolated_migration_database,
    monkeypatch,
):
    url, database = isolated_migration_database
    environment = {**os.environ, "DATABASE_URL": url}
    environment.pop("DATABASE_URL_FILE", None)
    backend = Path(__file__).resolve().parents[1]

    def alembic(*args):
        return subprocess.run(
            [sys.executable, "-B", "-m", "alembic", *args],
            cwd=backend,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )

    assert alembic("downgrade", "0045_managed_delivery_risk").returncode == 0
    assert alembic("upgrade", "head").returncode == 0
    _consumer(monkeypatch)
    _, source_id, *_ = _seed(database)
    with database.session_factory() as session:
        _service(session).delete(source_id)
    assert not _worker(database).reconcile_one()
    failed = alembic("downgrade", "0045_managed_delivery_risk")
    assert failed.returncode != 0
    assert "legacy removal attempt and risk decisions must be preserved" in failed.stderr
