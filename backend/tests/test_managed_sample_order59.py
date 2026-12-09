"""A managed input probe keeps its actual read order and working state."""

import json
from datetime import UTC, datetime
from uuid import uuid4, uuid5

import pytest
from fastapi import HTTPException
from pydantic import ValidationError
from sqlalchemy import select

from app.core.errors import DomainError
from app.models import (
    KafkaConnection,
    ManagedAgent,
    ManagedCommand,
    ManagedInput,
    ManagedSample,
    ManagedTopic,
)
from app.repositories.sqlalchemy.managed_agents import SqlAlchemyManagedAgentRepository
from app.repositories.sqlalchemy.managed_ingest import SqlAlchemyManagedIngestStore
from app.schemas.agent_ingest import IngestBatch
from app.services.implementations.agent_ingest import ManagedIngestService
from app.services.implementations.managed_agents import ManagedAgentService


def _sample_batch(ordinals):
    return {
        "protocol_version": "agent_ingest_v1",
        "batch_id": uuid4(),
        "agent_id": uuid4(),
        "input_id": uuid4(),
        "kind": "sample",
        "draft_id": uuid4(),
        "sample_run_id": uuid4(),
        "records": [
            {
                "delivery_id": uuid4(),
                "timestamp": "2026-12-08T00:00:00Z",
                "log": f"line {index}",
                "ordinal": ordinal,
            }
            for index, ordinal in enumerate(ordinals)
        ],
    }


def _legacy_sample_batch(ordinals, *, agent_id, input_id, draft_id, sample_run_id):
    batch = _sample_batch(ordinals)
    batch.update(agent_id=agent_id, input_id=input_id, draft_id=draft_id,
                 sample_run_id=sample_run_id)
    for position, (record, ordinal) in enumerate(zip(batch["records"], ordinals, strict=True)):
        line = "same line" if ordinal in {0, 2} else f"line {ordinal} at {position}"
        record["log"] = line
        record["delivery_id"] = uuid5(sample_run_id,
                                       f"{draft_id}:{input_id}:{ordinal}:{line}")
        del record["ordinal"]
    return batch


def test_sample_batch_requires_verifiable_order_and_forbids_it_on_work():
    assert [
        record.ordinal for record in IngestBatch.model_validate(_sample_batch([0, 1, 2])).records
    ] == [0, 1, 2]
    for ordinals in ([0, 0], [100]):
        with pytest.raises(ValidationError):
            IngestBatch.model_validate(_sample_batch(ordinals))
    missing = _sample_batch([0])
    del missing["records"][0]["ordinal"]
    with pytest.raises(ValidationError):
        IngestBatch.model_validate(missing)
    work = _sample_batch([0])
    work.update(kind="work", source_id=uuid4(), draft_id=None, sample_run_id=None)
    with pytest.raises(ValidationError):
        IngestBatch.model_validate(work)


def test_legacy_sample_wire_recovers_global_order_and_rejects_bad_ids():
    batch = _legacy_sample_batch(
        [2, 0, 1], agent_id=uuid4(), input_id=uuid4(), draft_id=uuid4(),
        sample_run_id=uuid4(),
    )
    parsed = IngestBatch.model_validate_json(json.dumps(batch, default=str))
    assert [record.ordinal for record in parsed.records] == [2, 0, 1]
    assert parsed.records[0].log == parsed.records[1].log == "same line"

    batch["records"][0]["delivery_id"] = uuid5(batch["sample_run_id"], "wrong line")
    with pytest.raises(ValidationError, match="sample order cannot be verified"):
        IngestBatch.model_validate_json(json.dumps(batch, default=str))

    duplicate = _legacy_sample_batch(
        [1, 1], agent_id=uuid4(), input_id=uuid4(), draft_id=uuid4(),
        sample_run_id=uuid4(),
    )
    with pytest.raises(ValidationError, match="sample requires distinct ordinals"):
        IngestBatch.model_validate_json(json.dumps(duplicate, default=str))


def test_sample_rows_sort_by_ordinal_with_identical_created_at(
    isolated_migration_database,
):
    _, database = isolated_migration_database
    with database.session_factory() as session:
        connection = KafkaConnection(name=f"order-{uuid4()}", bootstrap_servers=["kafka:9092"])
        session.add(connection)
        session.flush()
        agent = ManagedAgent(
            id=uuid4(),
            name="sample agent",
            connection_id=connection.id,
            observations={},
            desired_settings={},
            applied_settings={},
        )
        settings = {"kind": "file", "selector": "/var/log/example.log"}
        entry = ManagedInput(
            id=uuid4(),
            agent_id=agent.id,
            draft_id=uuid4(),
            desired_settings=settings,
            applied_settings=settings,
            desired_revision=1,
            applied_revision=1,
            sample_run_id=uuid4(),
            state="prepared",
        )
        session.add_all((agent, entry))
        session.flush()
        created_at = datetime(2026, 12, 8, tzinfo=UTC)
        for ordinal in (2, 0, 1):
            session.add(
                ManagedSample(
                    id=uuid4(),
                    input_id=entry.id,
                    draft_id=entry.draft_id,
                    sample_run_id=entry.sample_run_id,
                    delivery_id=uuid4(),
                    ordinal=ordinal,
                    timestamp="2026-12-08T00:00:00Z",
                    log=f"line {ordinal}",
                    created_at=created_at,
                )
            )
        session.commit()
        samples = SqlAlchemyManagedAgentRepository(session).samples(
            entry.id, entry.draft_id, entry.sample_run_id
        )
        assert [(sample.ordinal, sample.log) for sample in samples] == [
            (0, "line 0"),
            (1, "line 1"),
            (2, "line 2"),
        ]


def test_legacy_sample_chunks_and_retry_keep_original_order(isolated_migration_database):
    _, database = isolated_migration_database
    with database.session_factory() as session:
        connection = KafkaConnection(name=f"legacy-sample-{uuid4()}",
                                     bootstrap_servers=["kafka:9092"])
        session.add(connection)
        session.flush()
        agent = ManagedAgent(id=uuid4(), name="legacy sample agent",
                             connection_id=connection.id, observations={},
                             desired_settings={}, applied_settings={})
        settings = {"kind": "file", "selector": "/var/log/example.log"}
        entry = ManagedInput(id=uuid4(), agent_id=agent.id, draft_id=uuid4(),
                             desired_settings=settings, applied_settings=settings,
                             desired_revision=1, applied_revision=1,
                             sample_run_id=uuid4(), state="prepared")
        topic = ManagedTopic(id=uuid4(), agent_id=agent.id,
                             name=f"managed.sample.{agent.id.hex}", state="ready")
        session.add_all((agent, entry, topic))
        session.commit()

        class Confirm:
            def publish(self, *_args, **_kwargs):
                return True

        ingest = ManagedIngestService(SqlAlchemyManagedIngestStore(database), Confirm())
        chunks = [IngestBatch.model_validate_json(json.dumps(
            _legacy_sample_batch(ordinals, agent_id=agent.id, input_id=entry.id,
                                 draft_id=entry.draft_id,
                                 sample_run_id=entry.sample_run_id), default=str))
            for ordinals in ([3, 1], [0, 2])]
        for batch in (*chunks, chunks[0]):
            assert ingest.publish(batch)["confirmed_records"] == 2
        saved = SqlAlchemyManagedAgentRepository(session).samples(
            entry.id, entry.draft_id, entry.sample_run_id)
        assert [row.ordinal for row in saved] == [0, 1, 2, 3]
        assert saved[0].log == saved[2].log == "same line"


def test_probe_working_input_without_changing_lifecycle(isolated_migration_database):
    _, database = isolated_migration_database
    with database.session_factory() as session:
        connection = KafkaConnection(name=f"probe-{uuid4()}", bootstrap_servers=["kafka:9092"])
        session.add(connection)
        session.flush()
        for state, allowed in (
            ("prepared", True),
            ("active", True),
            ("paused", True),
            ("activating", False),
            ("draining", False),
            ("removed", False),
        ):
            agent = ManagedAgent(
                id=uuid4(),
                name=f"sample agent {state}",
                connection_id=connection.id,
                control_secret_hash="registered",
                observations={},
                desired_settings={},
                applied_settings={},
            )
            settings = {"kind": "file", "selector": "/var/log/example.log"}
            entry = ManagedInput(
                id=uuid4(),
                agent_id=agent.id,
                draft_id=uuid4(),
                desired_settings=settings,
                applied_settings=settings,
                desired_revision=1,
                applied_revision=1,
                state=state,
                first_started_at=(datetime.now(UTC) if state != "prepared" else None),
            )
            topic = ManagedTopic(
                id=uuid4(), agent_id=agent.id, name=f"managed.sample.{agent.id.hex}", state="ready"
            )
            session.add_all((agent, entry, topic))
            session.commit()
            service = ManagedAgentService(SqlAlchemyManagedAgentRepository(session))
            if allowed:
                run_id = service.sample(entry.id)
                assert entry.sample_run_id == run_id
                assert entry.state == state
                assert entry.applied_settings == settings
                if state == "active":

                    class Confirm:
                        def publish(self, *_args, **_kwargs):
                            return True

                    ingest = ManagedIngestService(SqlAlchemyManagedIngestStore(database), Confirm())
                    batch = _sample_batch([1, 0])
                    batch.update(
                        agent_id=agent.id,
                        input_id=entry.id,
                        draft_id=entry.draft_id,
                        sample_run_id=run_id,
                    )
                    wire_batch = IngestBatch.model_validate(batch)
                    assert ingest.publish(wire_batch)["confirmed_records"] == 2
                    assert [
                        (row.ordinal, row.log) for row in service.input_samples(entry.id)[1]
                    ] == [(0, "line 1"), (1, "line 0")]
                    command = session.scalar(
                        select(ManagedCommand).where(
                            ManagedCommand.input_id == entry.id,
                            ManagedCommand.kind == "sample_source",
                        )
                    )
                    command.state = "applied"
                    session.commit()
                    next_run = service.sample(entry.id)
                    assert next_run != run_id
                    assert service.input_samples(entry.id)[1] == []
                    with pytest.raises(HTTPException) as stale:
                        ingest.publish(wire_batch)
                    assert stale.value.status_code == 403
            else:
                with pytest.raises(DomainError, match="input not sampleable"):
                    service.sample(entry.id)
