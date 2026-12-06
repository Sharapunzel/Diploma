"""Complete managed stops after the server can prove the work boundary."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from uuid import UUID

from ...kafka import ConfluentKafkaMetadataClient, KafkaConnectionConfig
from ...kafka_security import KafkaSecurityProfile
from ...repositories.protocols.managed_drain import ManagedDrainStore, ManagedDrainUnit

LOG = logging.getLogger("app.managed_drain")
SCAN_LIMIT = 32


class ManagedDrainService:
    def __init__(self, store: ManagedDrainStore, metadata: ConfluentKafkaMetadataClient,
                 security: KafkaSecurityProfile, timeout: int = 5):
        self.store = store
        self.metadata = metadata
        self.security = security
        self.timeout = timeout
        self.cursor: UUID | None = None

    @staticmethod
    def _finish(unit: ManagedDrainUnit, entry, agent, source, any_gap: bool,
                boundary: dict) -> None:
        source.is_enabled = False
        entry.state = "paused_with_gap" if any_gap else "paused"
        entry.drain_warning = "retention_gap_confirmed" if any_gap else None
        entry.drain_boundary = boundary
        if (agent.revoke_pending and not unit.has_unfinished(agent.id)
                and not unit.has_pending_stop(agent.id)):
            agent.revoked_at = datetime.now(UTC)
            agent.revoke_pending = False
            agent.control_secret_hash = None
            agent.ingest_secret_hash = None
            agent.pending_control_secret_hash = None
            agent.pending_ingest_secret_hash = None
            for managed_topic in unit.lock_agent_topics(agent.id):
                managed_topic.state = "removing"
        elif agent.revoked_at is not None:
            managed_topic = unit.lock_source_topic(source.id)
            if managed_topic is not None:
                managed_topic.state = "removing"
        unit.commit()

    def _reconcile_candidate(self, input_id: UUID, agent_id: UUID) -> bool:
        from confluent_kafka import Consumer, TopicPartition

        client = None
        with self.store.open() as unit:
            # Control transitions acquire agent before input. Keep this order
            # through final topic release and revoke in the same transaction.
            agent = unit.lock_agent(agent_id)
            if agent is None:
                return False
            entry = unit.lock_input(input_id)
            if entry is None or entry.agent_id != agent_id or entry.state != "draining":
                return False
            source = unit.source(entry.source_id)
            if source is None:
                entry.drain_warning = "source_unavailable"
                unit.commit()
                return False
            topic = unit.topic(source.id)
            if not source.kafka_topic_identity:
                # Admission requires a ready managed topic. This case has
                # never opened work even if broker creation partly succeeded.
                never_opened = (entry.first_started_at is None and not source.is_enabled
                                and topic is not None and topic.topic_identity is None
                                and topic.state in {"pending", "creating", "error"}
                                and not unit.has_work_evidence(entry.id, source.id))
                if never_opened:
                    source = unit.lock_source(source.id)
                    self._finish(unit, entry, agent, source, False,
                                 {"topic_identity": None, "partitions": {},
                                  "observed_at": datetime.now(UTC).isoformat()})
                    return True
                entry.drain_warning = "topic_identity_unavailable"
                unit.commit()
                return False
            connection = unit.connection(source.connection_id)
            if connection is None:
                entry.drain_warning = "connection_unavailable"
                unit.commit()
                return False
            source_id, topic_name = source.id, source.topic_name
            topic_identity = source.kafka_topic_identity
            bootstrap = tuple(connection.bootstrap_servers)
            cluster_identity = connection.cluster_identity
            protocol = connection.security_protocol
            try:
                snapshot = self.metadata.metadata_for_topic(
                    KafkaConnectionConfig(bootstrap, protocol), topic_name, self.timeout)
                if (not snapshot.topics or snapshot.topics[0].identity != topic_identity
                        or snapshot.cluster_identity != cluster_identity):
                    entry.drain_warning = "topic_identity_unconfirmed"
                    unit.commit()
                    return False
                client = Consumer({
                    "bootstrap.servers": ",".join(bootstrap),
                    **self.security.client_options(bootstrap),
                    "group.id": f"diploma-source-drain-{source_id.hex}",
                    "enable.auto.commit": False,
                    "allow.auto.create.topics": False,
                })
                metadata = client.list_topics(topic=topic_name, timeout=self.timeout)
                kafka_topic = metadata.topics.get(topic_name)
                if kafka_topic is None or kafka_topic.error is not None:
                    entry.drain_warning = "kafka_metadata_unavailable"
                    unit.commit()
                    return False
                watermarks = {partition: client.get_watermark_offsets(
                    TopicPartition(topic_name, partition), timeout=self.timeout)
                    for partition in kafka_topic.partitions}
                any_gap = False
                for partition, (low, high) in watermarks.items():
                    covered, has_gap = unit.covered(source_id, topic_identity, partition, high)
                    any_gap |= has_gap
                    if not covered:
                        entry.drain_warning = "offset_history_incomplete"
                        LOG.warning("managed_drain_incomplete", extra={
                            "source_id": str(source_id), "partition": partition,
                            "low": low, "high": high,
                        })
                        unit.commit()
                        return False
                if unit.has_uncertain(entry.id):
                    entry.drain_warning = "kafka_delivery_unconfirmed"
                    unit.commit()
                    return False
                source = unit.lock_source(source_id)
                self._finish(unit, entry, agent, source, any_gap,
                             {"topic_identity": topic_identity,
                              "partitions": {str(partition): high
                                             for partition, (_low, high)
                                             in watermarks.items()},
                              "observed_at": datetime.now(UTC).isoformat()})
                return True
            except Exception as error:  # noqa: BLE001 -- preserve unknown drain state.
                LOG.warning("managed_drain_retry", extra={
                    "source_id": str(source_id), "category": type(error).__name__,
                })
                entry.drain_warning = "kafka_metadata_unavailable"
                unit.commit()
                return False
            finally:
                if client is not None:
                    client.close()

    def reconcile_one(self) -> bool:
        with self.store.open() as unit:
            candidates = unit.candidates(self.cursor, SCAN_LIMIT)
            if not candidates and self.cursor is not None:
                candidates = unit.candidates(None, SCAN_LIMIT)
        for input_id, agent_id in candidates:
            self.cursor = input_id
            if self._reconcile_candidate(input_id, agent_id):
                return True
        return False
