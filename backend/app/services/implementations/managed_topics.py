"""Reconcile server-owned Kafka topics and ACLs for managed agents."""

from __future__ import annotations

import logging
from uuid import UUID

from ...agent_kafka_admin import ConfluentAgentKafkaAdmin
from ...kafka import ConfluentKafkaMetadataClient, KafkaConnectionConfig
from ...repositories.protocols.managed_topics import ManagedTopicStore

LOG = logging.getLogger("app.managed_topic_provisioner")


class ManagedTopicService:
    def __init__(self, store: ManagedTopicStore, admin: ConfluentAgentKafkaAdmin,
                 metadata: ConfluentKafkaMetadataClient, password_file, timeout: int = 10):
        self.store = store
        self.admin = admin
        self.metadata = metadata
        self.password_file = password_file
        self.timeout = timeout
        self._last_topic_id: UUID | None = None

    def reconcile_one(self) -> bool:
        with self.store.open() as unit:
            topic = unit.next_topic(self._last_topic_id)
            if topic is None:
                return False
            topic_id = topic.id
            self._last_topic_id = topic_id
            was_pending = topic.state == "pending"
            removing = topic.state == "removing"
            agent = unit.agent(topic.agent_id)
            connection = unit.connection(agent.connection_id) if agent else None
            if connection is None or (agent.revoked_at is not None and not removing):
                topic.state = "error"
                unit.commit()
                return True
            config = KafkaConnectionConfig(tuple(connection.bootstrap_servers),
                                           connection.security_protocol)
            name = topic.name
            current_cluster = connection.cluster_identity
            unit.commit()
        try:
            snapshot = self.metadata.metadata_for_topic(config, name, self.timeout)
            existing = next(iter(snapshot.topics), None)
            if removing:
                if existing is not None:
                    self.admin.remove_write(config, name, "diploma-ingest", self.timeout)
                    self.admin.delete_topic(config, name, self.timeout)
                    snapshot = self.metadata.metadata_for_topic(config, name, self.timeout)
                    if snapshot.topics:
                        raise RuntimeError("topic deletion unconfirmed")
                with self.store.open() as unit:
                    current = unit.topic(topic_id, lock=True)
                    if current is not None and current.state == "removing":
                        current.state = "removed"
                        unit.commit()
                return True
            if was_pending and existing is not None:
                with self.store.open() as unit:
                    current = unit.topic(topic_id, lock=True)
                    if current is not None and current.state == "pending":
                        current.state = "error"
                        unit.commit()
                LOG.warning("managed_topic_name_conflict", extra={"topic_id": str(topic_id)})
                return True
            if existing is None:
                with self.store.open() as unit:
                    current = unit.topic(topic_id, lock=True)
                    if current is None or current.state not in {"pending", "creating"}:
                        return True
                    current.state = "creating"
                    unit.commit()
                try:
                    self.admin.create_topic(config, name, str(topic_id), self.timeout)
                except Exception as error:  # noqa: BLE001 -- metadata decides unknown callbacks.
                    LOG.warning("managed_topic_create_unconfirmed", extra={
                        "topic_id": str(topic_id), "category": type(error).__name__,
                    })
                snapshot = self.metadata.metadata_for_topic(config, name, self.timeout)
                existing = next(iter(snapshot.topics), None)
            if (existing is None or not existing.identity or not snapshot.cluster_identity
                    or current_cluster not in {None, snapshot.cluster_identity}):
                raise RuntimeError("topic generation unconfirmed")
            self.admin.set_credential(config, "diploma-ingest",
                                      self.password_file.read_text(encoding="utf-8").strip(),
                                      self.timeout)
            self.admin.grant_write(config, name, "diploma-ingest", self.timeout)
            with self.store.open() as unit:
                # Agent -> source -> topic -> connection, matching the stop
                # and drain transactions. Read the topic only to discover IDs.
                current = unit.topic(topic_id)
                if current is None:
                    return True
                agent = unit.agent(current.agent_id, lock=True)
                if agent is None or agent.revoked_at is not None:
                    return True
                source = unit.source(current.source_id, lock=True) if current.source_id else None
                current = unit.topic(topic_id, lock=True)
                if current is None or current.state not in {"pending", "creating"}:
                    return True
                connection = unit.connection(agent.connection_id, lock=True)
                if connection.cluster_identity not in {None, snapshot.cluster_identity}:
                    raise RuntimeError("Kafka cluster identity changed")
                if current.source_id is not None and (
                        source is None or source.id != current.source_id
                        or source.topic_name != current.name):
                    raise RuntimeError("reserved source changed")
                connection.cluster_identity = snapshot.cluster_identity
                current.topic_identity = existing.identity
                current.state = "ready"
                if source is not None:
                    source.kafka_topic_identity = existing.identity
                unit.commit()
        except Exception as error:  # noqa: BLE001 -- retry every transient broker/DB failure.
            LOG.warning("managed_topic_provisioning_retry", extra={
                "topic_id": str(topic_id), "category": type(error).__name__,
            })
            return False
        return True
