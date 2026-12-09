"""Validate managed ingest admission and fence uncertain Kafka deliveries."""

from __future__ import annotations

import hashlib
import hmac
import json
from uuid import UUID

from fastapi import HTTPException

from ...agent_ingest_producer import DeliveryProducer
from ...repositories.protocols.managed_ingest import ManagedIngestStore, ManagedIngestUnit
from ...schemas.agent_ingest import MAX_LOG, IngestBatch, IngestRecord


class ManagedIngestService:
    _SAMPLEABLE_STATES = frozenset({"prepared", "active", "paused"})
    def __init__(self, store: ManagedIngestStore, producer: DeliveryProducer):
        self.store = store
        self.producer = producer

    @staticmethod
    def _record_hash(record: IngestRecord) -> str:
        value = json.dumps(record.model_dump(mode="json", exclude_none=True),
                           sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(value).hexdigest()

    @staticmethod
    def _uncertain(unit: ManagedIngestUnit, batch: IngestBatch):
        return [unit.uncertain(batch.input_id, record.delivery_id) for record in batch.records]

    def authenticate(self, agent_id: UUID, secret: str) -> None:
        with self.store.open() as unit:
            agent = unit.agent(agent_id)
            digest = hashlib.sha256(secret.encode("utf-8")).hexdigest()
            if (agent is None or agent.revoked_at is not None or agent.deleted_at is not None
                    or not agent.ingest_secret_hash
                    or not (hmac.compare_digest(agent.ingest_secret_hash, digest)
                            or agent.pending_ingest_secret_hash and hmac.compare_digest(
                                agent.pending_ingest_secret_hash, digest))):
                raise HTTPException(401, "Agent authentication failed")

    def _target(self, batch: IngestBatch, unit: ManagedIngestUnit | None = None) -> str:
        if unit is None:
            with self.store.open() as own_unit:
                return self._target(batch, own_unit)
        # Stop reports and drain acquire the same input lock. Work is fenced
        # before Kafka publish and rechecked after the marker commit.
        entry = unit.lock_input(batch.input_id)
        agent = unit.agent(batch.agent_id)
        if agent is None or agent.revoked_at is not None or agent.deleted_at is not None:
            raise HTTPException(401, "Agent authentication failed")
        if entry is None or entry.agent_id != batch.agent_id:
            raise HTTPException(403, "Input is unavailable")
        if batch.kind == "work":
            source = unit.source(batch.source_id)
            if (entry.source_id != batch.source_id or entry.state not in {
                    "activating", "active", "stopping", "resuming", "draining"}
                    or source is None or (not source.is_enabled and entry.state != "draining")
                    or source.is_archived):
                raise HTTPException(403, "Source is unavailable")
            if entry.state == "draining" and not all(
                    marker is not None and marker.payload_hash == self._record_hash(record)
                    for marker, record in zip(self._uncertain(unit, batch),
                                              batch.records, strict=True)):
                raise HTTPException(403, "Source is unavailable")
            topic = unit.ready_topic(batch.agent_id, batch.source_id)
        else:
            if (entry.draft_id != batch.draft_id or entry.sample_run_id != batch.sample_run_id
                    or entry.state not in self._SAMPLEABLE_STATES
                    or batch.source_id not in {None, entry.source_id}):
                raise HTTPException(403, "Sample is unavailable")
            existing = unit.samples(entry.id, batch.sample_run_id)
            known = {item.delivery_id: item for item in existing}
            for record in batch.records:
                previous = known.get(record.delivery_id)
                if previous is not None and (
                    previous.ordinal != record.ordinal
                    or previous.log != record.log
                ):
                    raise HTTPException(409, "Sample delivery ID payload changed")
            additional = {record.delivery_id: record for record in batch.records
                          if record.delivery_id not in known}
            ordinals = [item.ordinal for item in existing if item.ordinal is not None]
            ordinals.extend(record.ordinal for record in additional.values())
            if len(ordinals) != len(set(ordinals)):
                raise HTTPException(409, "Sample ordinal changed")
            if (len(existing) + len(additional) > 100 or
                    sum(len((item.log or "").encode("utf-8")) for item in existing) +
                    sum(len((item.log or "").encode("utf-8"))
                        for item in additional.values()) > MAX_LOG):
                raise HTTPException(413, "Sample exceeds limit")
            topic = unit.ready_topic(batch.agent_id, None)
        if topic is None:
            raise HTTPException(503, "Agent topic unavailable")
        return topic.name

    def _samples(self, batch: IngestBatch) -> None:
        with self.store.open() as unit:
            entry = unit.lock_input(batch.input_id)
            if (entry is None or entry.state not in self._SAMPLEABLE_STATES or
                    entry.sample_run_id != batch.sample_run_id or
                    entry.draft_id != batch.draft_id):
                raise HTTPException(503, "Sample state changed")
            for record in batch.records:
                unit.insert_sample(batch.input_id, batch.draft_id, batch.sample_run_id,
                                   record.delivery_id, record.ordinal, record.timestamp,
                                   record.log)
            saved = unit.samples(batch.input_id, batch.sample_run_id)
            if (len(saved) > 100 or
                    sum(len((item.log or "").encode("utf-8")) for item in saved) > MAX_LOG):
                raise HTTPException(503, "Sample limit unconfirmed")
            unit.commit()

    def publish(self, batch: IngestBatch) -> dict:
        source_id = batch.source_id if batch.kind == "work" else batch.input_id
        records = [record.model_dump(mode="json", exclude_none=True) for record in batch.records]
        if batch.kind == "sample":
            with self.store.open() as unit:
                topic = self._target(batch, unit)
                try:
                    confirmed = self.producer.publish(topic, batch.agent_id, source_id, records)
                except Exception:  # noqa: BLE001 -- Kafka outcome is unknown.
                    confirmed = False
                unit.commit()
            if not confirmed:
                raise HTTPException(503, "Kafka delivery unconfirmed")
            try:
                self._samples(batch)
            except Exception as error:
                raise HTTPException(503, "Sample persistence unconfirmed") from error
            return {"protocol_version": "agent_ingest_v1", "batch_id": str(batch.batch_id),
                    "confirmed_records": len(batch.records)}
        with self.store.open() as unit:
            self._target(batch, unit)
            # Persist the fence before Kafka can see a record. If the worker
            # dies at any later point, draining remains unresolved.
            for record, marker in zip(batch.records, self._uncertain(unit, batch), strict=True):
                payload_hash = self._record_hash(record)
                if marker is not None and marker.payload_hash != payload_hash:
                    raise HTTPException(409, "Delivery ID payload changed")
                if marker is None:
                    unit.add_uncertain(batch.input_id, record.delivery_id, payload_hash)
            unit.commit()
        with self.store.open() as unit:
            topic = self._target(batch, unit)
            try:
                confirmed = self.producer.publish(topic, batch.agent_id, source_id, records)
            except Exception:  # noqa: BLE001 -- Kafka outcome is unknown.
                confirmed = False
            if confirmed:
                for marker in self._uncertain(unit, batch):
                    if marker is not None:
                        unit.clear_uncertain(marker)
            unit.commit()
        if not confirmed:
            raise HTTPException(503, "Kafka delivery unconfirmed")
        return {"protocol_version": "agent_ingest_v1", "batch_id": str(batch.batch_id),
                "confirmed_records": len(batch.records)}
