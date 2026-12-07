"""Archive an old Kafka source after the latest observed Kafka boundary is durable."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from uuid import UUID

from ...kafka import ConfluentKafkaMetadataClient, KafkaConnectionConfig
from ...kafka_security import KafkaSecurityProfile
from ...repositories.protocols.legacy_source_drain import LegacySourceDrainStore
from .connections import executable_rule

LOG = logging.getLogger("app.legacy_source_drain")


class LegacySourceDrainService:
    def __init__(
        self,
        store: LegacySourceDrainStore,
        metadata: ConfluentKafkaMetadataClient,
        security: KafkaSecurityProfile,
        timeout: int = 5,
    ):
        self.store = store
        self.metadata = metadata
        self.security = security
        self.timeout = timeout
        self.cursor: UUID | None = None

    def _reconcile_candidate(self, source_id: UUID) -> bool:
        from confluent_kafka import Consumer, TopicPartition

        client = None
        with self.store.open() as unit:
            source = unit.lock_source(source_id)
            if source is None or source.removal_state not in {"revoking", "draining"}:
                return False
            if source.is_archived:
                source.removal_state = "archived"
                source.removal_warning = None
                unit.commit()
                return True
            assignment = unit.legacy_assignment(source_id)
            if assignment is not None:
                operation = unit.legacy_operation(assignment.id)
                source.removal_warning = (
                    "acl_revocation_failed"
                    if operation is not None and operation.state == "failed"
                    else "acl_revocation_pending"
                )
                unit.commit()
                return False
            if source.removal_state == "revoking":
                source.removal_state = "draining"
                source.removal_warning = None
                unit.commit()
                return True
            if (
                source.kafka_topic_identity is None
                and source.connection_id is not None
                and unit.has_legacy_history(source.connection_id, source.topic_name)
            ):
                source.is_enabled = False
                normalizer = unit.normalizer(source.normalizer_id) if source.normalizer_id else None
                if normalizer is None or not executable_rule(normalizer.rule):
                    source.removal_warning = "normalizer_unavailable"
                    unit.commit()
                    return False
                operation = (
                    unit.removal_operation(source.removal_operation_id)
                    if source.removal_operation_id
                    else None
                )
                if source.removal_operation_id is not None and (
                    operation is None or operation.state != "succeeded"
                ):
                    source.removal_warning = (
                        "acl_revocation_failed"
                        if operation is not None and operation.state == "failed"
                        else "acl_revocation_pending"
                    )
                    unit.commit()
                    return False
                connection = unit.connection(source.connection_id)
                if connection is None:
                    source.removal_warning = "connection_unavailable"
                    unit.commit()
                    return False
                try:
                    config = KafkaConnectionConfig(
                        tuple(connection.bootstrap_servers), connection.security_protocol
                    )
                    snapshot = self.metadata.metadata_for_topic(
                        config, source.topic_name, self.timeout
                    )
                    if (
                        not snapshot.topics
                        or not snapshot.topics[0].identity
                        or snapshot.cluster_identity != connection.cluster_identity
                    ):
                        source.removal_warning = "topic_identity_unconfirmed"
                        unit.commit()
                        return False
                    client = Consumer(
                        {
                            "bootstrap.servers": ",".join(connection.bootstrap_servers),
                            **self.security.client_options(tuple(connection.bootstrap_servers)),
                            "group.id": f"diploma-legacy-drain-{source_id.hex}",
                            "enable.auto.commit": False,
                            "allow.auto.create.topics": False,
                        }
                    )
                    metadata = client.list_topics(topic=source.topic_name, timeout=self.timeout)
                    topic = metadata.topics.get(source.topic_name)
                    if topic is None or topic.error is not None or not topic.partitions:
                        source.removal_warning = "kafka_metadata_unavailable"
                        unit.commit()
                        return False
                    for partition in topic.partitions:
                        client.get_watermark_offsets(
                            TopicPartition(source.topic_name, partition), timeout=self.timeout
                        )
                except Exception as error:  # noqa: BLE001 -- no inferred old boundary.
                    LOG.warning(
                        "legacy_source_identity_check_retry",
                        extra={"source_id": str(source_id), "category": type(error).__name__},
                    )
                    source.removal_warning = "kafka_metadata_unavailable"
                    unit.commit()
                    return False
                finally:
                    if client is not None:
                        client.close()
                        client = None
                if (
                    source.removal_warning != "identity_history_unknown"
                    or source.removal_unknown_checked_at is None
                ):
                    checked_at = datetime.now(UTC)
                    if (
                        source.removal_unknown_checked_at is not None
                        and checked_at <= source.removal_unknown_checked_at
                    ):
                        checked_at = source.removal_unknown_checked_at + timedelta(microseconds=1)
                    source.removal_unknown_checked_at = checked_at
                source.removal_boundary = None
                source.removal_warning = "identity_history_unknown"
                unit.commit()
                return False
            if not source.is_enabled:
                normalizer = unit.normalizer(source.normalizer_id) if source.normalizer_id else None
                if normalizer is None or not executable_rule(normalizer.rule):
                    source.removal_warning = "normalizer_unavailable"
                    unit.commit()
                    return False
                if not source.kafka_topic_identity:
                    source.removal_warning = "topic_identity_unavailable"
                    unit.commit()
                    return False
                source.is_enabled = True
                source.removal_warning = None
                unit.commit()
                return True
            if source.connection_id is None or not source.kafka_topic_identity:
                source.removal_warning = "topic_identity_unavailable"
                unit.commit()
                return False
            connection = unit.connection(source.connection_id)
            if connection is None:
                source.removal_warning = "connection_unavailable"
                unit.commit()
                return False
            boundary = source.removal_boundary
            if (
                boundary is not None
                and boundary.get("topic_identity") != source.kafka_topic_identity
            ):
                source.removal_warning = "topic_identity_unconfirmed"
                unit.commit()
                return False
            try:
                config = KafkaConnectionConfig(
                    tuple(connection.bootstrap_servers), connection.security_protocol
                )
                snapshot = self.metadata.metadata_for_topic(config, source.topic_name, self.timeout)
                if (
                    not snapshot.topics
                    or snapshot.topics[0].identity != source.kafka_topic_identity
                    or snapshot.cluster_identity != connection.cluster_identity
                ):
                    source.removal_warning = "topic_identity_unconfirmed"
                    unit.commit()
                    return False
                client = Consumer(
                    {
                        "bootstrap.servers": ",".join(connection.bootstrap_servers),
                        **self.security.client_options(tuple(connection.bootstrap_servers)),
                        "group.id": f"diploma-legacy-drain-{source_id.hex}",
                        "enable.auto.commit": False,
                        "allow.auto.create.topics": False,
                    }
                )

                def highs() -> dict[str, int] | None:
                    metadata = client.list_topics(topic=source.topic_name, timeout=self.timeout)
                    topic = metadata.topics.get(source.topic_name)
                    if topic is None or topic.error is not None or not topic.partitions:
                        return None
                    return {
                        str(partition): client.get_watermark_offsets(
                            TopicPartition(source.topic_name, partition), timeout=self.timeout
                        )[1]
                        for partition in topic.partitions
                    }

                current = highs()
                if current is None:
                    source.removal_warning = "kafka_metadata_unavailable"
                    unit.commit()
                    return False
                if boundary is None or boundary.get("partitions") != current:
                    source.removal_boundary = {
                        "topic_identity": source.kafka_topic_identity,
                        "partitions": current,
                        "observed_at": datetime.now(UTC).isoformat(),
                    }
                    source.removal_warning = None
                    unit.commit()
                    return True
                any_gap = False
                for partition_text, high in current.items():
                    covered, gap = unit.covered(
                        source_id, source.kafka_topic_identity, int(partition_text), high
                    )
                    any_gap |= gap
                    if not covered:
                        source.removal_warning = "offset_history_incomplete"
                        unit.commit()
                        return False
                latest = highs()
                if latest is None:
                    source.removal_warning = "kafka_metadata_unavailable"
                    unit.commit()
                    return False
                if latest != current:
                    source.removal_boundary = {
                        "topic_identity": source.kafka_topic_identity,
                        "partitions": latest,
                        "observed_at": datetime.now(UTC).isoformat(),
                    }
                    source.removal_warning = "offset_history_incomplete"
                    unit.commit()
                    return True
                source.is_enabled = False
                source.is_archived = True
                source.normalizer_id = None
                source.removal_state = "archived"
                source.removal_warning = "retention_gap_confirmed" if any_gap else None
                source.updated_at = datetime.now(UTC)
                unit.commit()
                return True
            except Exception as error:  # noqa: BLE001 -- preserve unknown drain state
                LOG.warning(
                    "legacy_source_boundary_retry",
                    extra={
                        "source_id": str(source_id),
                        "category": type(error).__name__,
                    },
                )
                source.removal_warning = "kafka_metadata_unavailable"
                unit.commit()
                return False
            finally:
                if client is not None:
                    client.close()

    def reconcile_one(self) -> bool:
        with self.store.open() as unit:
            candidates = unit.legacy_candidates(self.cursor, 32)
            if not candidates and self.cursor is not None:
                candidates = unit.legacy_candidates(None, 32)
        for source_id in candidates:
            self.cursor = source_id
            if self._reconcile_candidate(source_id):
                return True
        return False
