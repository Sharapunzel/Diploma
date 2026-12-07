from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy.exc import IntegrityError

from ...core.errors import DomainError
from ...kafka import KafkaConnectionConfig, KafkaMetadataClient, KafkaMetadataError
from ...managed_identity import INTERNAL_CONNECTION_ID, INTERNAL_CONNECTION_NAME
from ...models import KafkaConnection, Source
from ...repositories.protocols import UnitOfWork
from ...repositories.protocols.administration import NormalizerRepository
from ...repositories.protocols.connections import KafkaConnectionRepository, SourceRepository
from ...schemas.connections import (
    KafkaConnectionCreate,
    KafkaConnectionPatch,
    SourceCreate,
    SourceNormalizerUpdate,
    SourcePatch,
)
from ..protocols.agents import AgentLifecycleService
from ..protocols.consumers import SourceConsumerLifecycle


def current_time() -> datetime:
    return datetime.now(UTC)


def fail(code: str, message: str, status: int = 404, details: dict | None = None) -> None:
    raise DomainError(code, message, status, details)


def kafka_error(error: KafkaMetadataError) -> None:
    if error.kind == "configuration":
        fail(
            "kafka_security_configuration_invalid",
            "Kafka security profile cannot be used for this address",
            503,
        )
    if error.kind == "timeout":
        fail("kafka_timeout", "Kafka metadata request timed out", 504)
    if error.kind == "tls":
        fail("kafka_tls_failed", "Kafka TLS trust or hostname verification failed", 503)
    if error.kind == "authentication":
        fail("kafka_authentication_failed", "Kafka credentials were rejected", 503)
    if error.kind == "authorization":
        fail("kafka_acl_denied", "Kafka ACL denied the operation", 503)
    fail("kafka_unavailable", "Kafka is unavailable", 503)


def metadata_for(client: KafkaMetadataClient, config: KafkaConnectionConfig, timeout: int):
    try:
        return client.metadata(config, timeout)
    except KafkaMetadataError as error:
        kafka_error(error)


def executable_rule(rule: object) -> bool:
    return (
        isinstance(rule, dict)
        and type(rule.get("format_version")) is int
        and rule["format_version"] == 1
    )


class KafkaConnectionServiceImpl:
    def __init__(
        self,
        repository: KafkaConnectionRepository,
        uow: UnitOfWork,
        client: KafkaMetadataClient,
        timeout: int,
        lifecycle: SourceConsumerLifecycle | None = None,
    ) -> None:
        self.repository, self.uow, self.client, self.timeout = repository, uow, client, timeout
        self.lifecycle = lifecycle

    def list(self, query: str | None, limit: int, offset: int) -> tuple[list[KafkaConnection], int]:
        return self.repository.list(query, limit, offset)

    def get(self, connection_id: UUID) -> KafkaConnection:
        connection = self.repository.find_by_id(connection_id)
        if connection is None:
            fail("connection_not_found", "Kafka connection not found")
        return connection

    def create(self, data: KafkaConnectionCreate) -> KafkaConnection:
        if data.id == INTERNAL_CONNECTION_ID or data.name == INTERNAL_CONNECTION_NAME:
            fail("managed_connection_reserved", "Managed Kafka connection is server-owned", 409)
        connection = KafkaConnection(
            id=data.id,
            name=data.name,
            bootstrap_servers=data.bootstrap_servers,
            # Legacy storage column remains for existing rows; it never selects
            # the effective server-owned Kafka security profile.
            security_protocol="PLAINTEXT",
        )
        try:
            self.repository.add(connection)
            self.uow.commit()
            return connection
        except IntegrityError as error:
            self.uow.rollback()
            constraint = getattr(getattr(error.orig, "diag", None), "constraint_name", "")
            fail(
                "connection_name_conflict"
                if constraint == "uq_kafka_connections_name"
                else "integrity_conflict",
                "Kafka connection conflicts with existing data",
                409,
            )
        except Exception:
            self.uow.rollback()
            raise

    def update(self, connection_id: UUID, data: KafkaConnectionPatch) -> KafkaConnection:
        connection = self.repository.find_by_id_for_update(connection_id)
        if connection is None:
            fail("connection_not_found", "Kafka connection not found")
        if (
            connection.id == INTERNAL_CONNECTION_ID
            or connection.name == INTERNAL_CONNECTION_NAME
            or data.name == INTERNAL_CONNECTION_NAME
        ):
            fail("managed_connection_reserved", "Managed Kafka connection is server-owned", 409)
        values = data.model_dump(exclude_unset=True)
        changing_config = any(key in values for key in ("bootstrap_servers", "security_protocol"))
        if changing_config and self.repository.has_agent_assignments(connection.id):
            fail(
                "agent_assignment_exists",
                "Revoke agent assignments before changing the Kafka connection",
                409,
            )
        if changing_config and self.repository.has_enabled_sources(connection.id):
            fail("source_enabled", "Enabled sources prevent connection changes", 409)
        if changing_config and self.repository.has_sources(connection.id):
            fail("source_exists", "Registered sources prevent Kafka cluster changes", 409)
        if changing_config:
            values["cluster_identity"] = None
        try:
            self.repository.update(connection, values, current_time())
            self.uow.commit()
            return connection
        except IntegrityError as error:
            self.uow.rollback()
            constraint = getattr(getattr(error.orig, "diag", None), "constraint_name", "")
            fail(
                "connection_name_conflict"
                if constraint == "uq_kafka_connections_name"
                else "integrity_conflict",
                "Kafka connection conflicts with existing data",
                409,
            )
        except Exception:
            self.uow.rollback()
            raise

    def delete(self, connection_id: UUID) -> None:
        connection = self.repository.find_by_id_for_update(connection_id)
        if connection is None:
            fail("connection_not_found", "Kafka connection not found")
        if connection.id == INTERNAL_CONNECTION_ID or connection.name == INTERNAL_CONNECTION_NAME:
            fail("managed_connection_reserved", "Managed Kafka connection is server-owned", 409)
        if self.repository.has_agent_assignments(connection.id):
            fail(
                "agent_assignment_exists",
                "Revoke assigned agents before deleting the Kafka connection",
                409,
            )
        if self.repository.has_sources(connection.id):
            fail("source_exists", "Remove active sources before deleting the Kafka connection", 409)
        try:
            self.repository.delete(connection)
            self.uow.commit()
            if self.lifecycle is not None:
                self.lifecycle.wake()
        except Exception:
            self.uow.rollback()
            raise

    def test(self, connection_id: UUID) -> dict:
        connection = self.get(connection_id)
        config = KafkaConnectionConfig(
            tuple(connection.bootstrap_servers), connection.security_protocol
        )
        self.uow.rollback()
        metadata = metadata_for(self.client, config, self.timeout)
        return {
            "status": "ok",
            "broker_count": metadata.broker_count,
            "topic_count": len(metadata.topics),
            "latency_ms": metadata.latency_ms,
        }

    def topics(self, connection_id: UUID, include_internal: bool) -> tuple[list[dict], int]:
        connection = self.get(connection_id)
        registered = self.repository.current_topic_ids(connection_id)
        config = KafkaConnectionConfig(
            tuple(connection.bootstrap_servers), connection.security_protocol
        )
        self.uow.rollback()
        metadata = metadata_for(self.client, config, self.timeout)
        topics = [
            topic
            for topic in metadata.topics
            if include_internal or not topic.name.startswith("__")
        ]
        topics.sort(key=lambda topic: topic.name)
        result = [
            {
                "name": topic.name,
                "partition_count": topic.partition_count,
                "is_registered": bool(
                    topic.identity and registered.get(topic.name) == topic.identity
                ),
            }
            for topic in topics
        ]
        return result, len(result)


class SourceServiceImpl:
    def __init__(
        self,
        sources: SourceRepository,
        connections: KafkaConnectionRepository,
        normalizers: NormalizerRepository,
        uow: UnitOfWork,
        client: KafkaMetadataClient,
        timeout: int,
        lifecycle: SourceConsumerLifecycle | None = None,
        agent_lifecycle: AgentLifecycleService | None = None,
    ) -> None:
        self.sources, self.connections, self.normalizers = sources, connections, normalizers
        self.uow, self.client, self.timeout = uow, client, timeout
        self.lifecycle = lifecycle
        self.agent_lifecycle = agent_lifecycle

    def list(self, query, connection_id, normalizer_id, is_enabled, limit, offset):
        return self.sources.list(query, connection_id, normalizer_id, is_enabled, limit, offset)

    def legacy_assignments(self, source_ids: list[UUID]) -> set[UUID]:
        return self.sources.assigned_source_ids(source_ids)

    def legacy_managed_ids(self, source_ids: list[UUID]) -> set[UUID]:
        return {
            source_id
            for source_id in source_ids
            if self.sources.managed_input_id(source_id) is not None
        }

    def get(self, source_id: UUID) -> Source:
        source = self.sources.find_by_id(source_id)
        if source is None or source.source_type != "kafka":
            fail("source_not_found", "Source not found")
        return source

    def _connection(self, connection_id: UUID) -> KafkaConnection:
        connection = self.connections.find_by_id(connection_id)
        if connection is None:
            fail("connection_not_found", "Kafka connection not found")
        if connection.id == INTERNAL_CONNECTION_ID or connection.name == INTERNAL_CONNECTION_NAME:
            fail("managed_connection_reserved", "Managed Kafka connection is server-owned", 409)
        return connection

    def _reject_managed(self, source_id: UUID) -> None:
        input_id = self.sources.managed_input_id(source_id)
        if input_id is not None:
            fail(
                "managed_source_lifecycle_required",
                "Use the managed input lifecycle route for this source",
                409,
                {"input_id": str(input_id), "path": f"/api/v1/managed-agents/inputs/{input_id}"},
            )

    def _check_topic(self, connection: KafkaConnection, topic_name: str):
        config = KafkaConnectionConfig(
            tuple(connection.bootstrap_servers), connection.security_protocol
        )
        self.uow.rollback()
        metadata = metadata_for(self.client, config, self.timeout)
        topic = next((item for item in metadata.topics if item.name == topic_name), None)
        if topic is None:
            fail("topic_not_found", "Kafka topic not found", 404)
        if not isinstance(topic.identity, str) or not topic.identity.strip():
            fail("topic_identity_unavailable", "Kafka topic identity is unavailable", 503)
        if not isinstance(metadata.cluster_identity, str) or not metadata.cluster_identity.strip():
            fail("cluster_identity_unavailable", "Kafka cluster identity is unavailable", 503)
        return topic, metadata.cluster_identity

    def _bind_cluster(self, connection: KafkaConnection, cluster_id: str) -> None:
        try:
            self.connections.bind_cluster(connection, cluster_id)
        except (IntegrityError, ValueError):
            self.uow.rollback()
            fail(
                "cluster_connection_conflict", "Kafka cluster is already registered or changed", 409
            )

    def create(self, data: SourceCreate) -> Source:
        connection = self._connection(data.connection_id)
        snapshot = (
            connection.id,
            tuple(connection.bootstrap_servers),
            connection.security_protocol,
            data.topic_name,
        )
        topic, cluster_id = self._check_topic(connection, data.topic_name)
        connection = self.connections.find_by_id_for_update(snapshot[0])
        if (
            connection is None
            or (
                connection.id,
                tuple(connection.bootstrap_servers),
                connection.security_protocol,
                data.topic_name,
            )
            != snapshot
        ):
            fail(
                "source_configuration_changed",
                "Connection configuration changed during Kafka check",
                409,
            )
        self._bind_cluster(connection, cluster_id)
        try:
            previous = self.sources.find_current_by_topic_for_update(connection.id, data.topic_name)
            stopped_source_id = None
            if previous is not None:
                if previous.removal_state is not None:
                    fail("source_removal_in_progress", "Source removal is in progress", 409)
                if previous.kafka_topic_identity in (None, topic.identity):
                    fail("source_topic_conflict", "Source already registered for topic", 409)
                if not self.sources.archive_recreated(
                    previous.id, previous.kafka_topic_identity, topic.identity
                ):
                    fail("source_configuration_changed", "Source configuration changed", 409)
                stopped_source_id = previous.id
            source = Source(
                id=data.id,
                name=data.name,
                connection_id=connection.id,
                topic_name=data.topic_name,
                kafka_topic_identity=topic.identity,
                is_enabled=False,
                normalizer_id=None,
                origin_connection_name=connection.name,
            )
            self.sources.add(source)
            self.uow.commit()
            if stopped_source_id is not None and self.lifecycle is not None:
                self.lifecycle.stop_source(stopped_source_id)
            return source
        except IntegrityError as error:
            self.uow.rollback()
            constraint = getattr(getattr(error.orig, "diag", None), "constraint_name", "")
            fail(
                "source_topic_conflict"
                if "sources_current_" in constraint
                else "integrity_conflict",
                "Source conflicts with existing data",
                409,
            )
        except Exception:
            self.uow.rollback()
            raise

    def update(self, source_id: UUID, data: SourcePatch) -> Source:
        source = self.get(source_id)
        if source.is_archived:
            fail("source_archived", "Archived source cannot be changed", 409)
        if source.removal_state is not None:
            fail("source_removal_in_progress", "Source removal is in progress", 409)
        values = data.model_dump(exclude_unset=True)
        if any(key in values for key in ("connection_id", "topic_name")):
            self._reject_managed(source_id)
        if any(
            key in values for key in ("connection_id", "topic_name")
        ) and self.sources.has_agent_assignment(source.id):
            fail(
                "agent_assignment_exists",
                "Remove the agent topic assignment before changing its source connection or topic",
                409,
            )
        if source.is_enabled and any(key in values for key in ("connection_id", "topic_name")):
            fail("source_enabled", "Enabled source connection or topic cannot change", 409)
        target_connection_id = values.get("connection_id", source.connection_id)
        target_topic = values.get("topic_name", source.topic_name)
        if "connection_id" not in values and "topic_name" not in values:
            source = self.sources.find_by_id_for_update(source_id)
            if source is None or source.is_archived:
                fail("source_archived", "Archived source cannot be changed", 409)
            if source.removal_state is not None:
                fail("source_removal_in_progress", "Source removal is in progress", 409)
        if "connection_id" in values or "topic_name" in values:
            connection = self._connection(target_connection_id)
            snapshot = (
                source.id,
                source.connection_id,
                source.topic_name,
                source.is_enabled,
                connection.id,
                tuple(connection.bootstrap_servers),
                connection.security_protocol,
                target_topic,
            )
            topic, cluster_id = self._check_topic(connection, target_topic)
            old_connection_id = snapshot[1]
            checked_target_connection_id = snapshot[4]
            connection_ids = sorted({old_connection_id, checked_target_connection_id}, key=str)
            locked_connections = {}
            for connection_id_to_lock in connection_ids:
                locked_connections[connection_id_to_lock] = self.connections.find_by_id_for_update(
                    connection_id_to_lock
                )
            source = self.sources.find_by_id_for_update(source_id)
            current_connection = locked_connections.get(checked_target_connection_id)
            current = (
                source.id if source else None,
                source.connection_id if source else None,
                source.topic_name if source else None,
                source.is_enabled if source else None,
                current_connection.id if current_connection else None,
                tuple(current_connection.bootstrap_servers) if current_connection else None,
                current_connection.security_protocol if current_connection else None,
                target_topic,
            )
            if source is None or current_connection is None or current != snapshot:
                fail(
                    "source_configuration_changed",
                    "Source configuration changed during Kafka check",
                    409,
                )
            if source.is_archived:
                fail("source_archived", "Archived source cannot be changed", 409)
            if source.removal_state is not None:
                fail("source_removal_in_progress", "Source removal is in progress", 409)
            if source.is_enabled:
                fail("source_enabled", "Enabled source connection or topic cannot change", 409)
            self._bind_cluster(current_connection, cluster_id)
            if (
                source.kafka_topic_identity is not None
                and source.kafka_topic_identity != topic.identity
            ):
                self.uow.rollback()
                fail(
                    "topic_identity_changed",
                    "Kafka topic generation changed; register a new source",
                    409,
                )
            old_history = self.sources.has_durable_history(source.connection_id, source.topic_name)
            target_history = self.sources.has_durable_history(target_connection_id, target_topic)
            if source.kafka_topic_identity is None and not old_history and not target_history:
                values["kafka_topic_identity"] = topic.identity
        try:
            self.sources.update(source, values, current_time())
            self.uow.commit()
            return source
        except IntegrityError as error:
            self.uow.rollback()
            constraint = getattr(getattr(error.orig, "diag", None), "constraint_name", "")
            fail(
                "source_topic_conflict"
                if "sources_current_" in constraint
                else "integrity_conflict",
                "Source conflicts with existing data",
                409,
            )
        except Exception:
            self.uow.rollback()
            raise

    def delete(self, source_id: UUID) -> Source:
        source = self.sources.find_by_id_for_update(source_id)
        if source is None or source.source_type != "kafka":
            fail("source_not_found", "Source not found")
        self._reject_managed(source_id)
        if source.is_archived:
            self.uow.commit()
            return source
        if source.removal_state == "draining":
            if not source.is_enabled:
                history_unknown = (
                    source.kafka_topic_identity is None
                    and source.connection_id is not None
                    and self.sources.has_durable_history(source.connection_id, source.topic_name)
                )
                normalizer = (
                    self.normalizers.find_by_id(source.normalizer_id)
                    if source.normalizer_id
                    else None
                )
                if history_unknown:
                    # The worker must attempt a broker check before this
                    # reason can authorize an explicit risk decision.
                    pass
                elif normalizer is None or not executable_rule(normalizer.rule):
                    source.removal_warning = "normalizer_unavailable"
                elif not source.kafka_topic_identity:
                    source.removal_warning = "topic_identity_unavailable"
                else:
                    source.is_enabled = True
                    source.removal_warning = None
            self.uow.commit()
            if source.is_enabled and self.lifecycle is not None:
                self.lifecycle.wake()
            return source
        try:
            connection = self.connections.find_by_id(source.connection_id)
            if source.origin_connection_name is None and connection is not None:
                source.origin_connection_name = connection.name
            assignment = self.sources.agent_assignment(source_id)
            if assignment is None:
                source.removal_state = "draining"
                source.removal_warning = None
                normalizer = (
                    self.normalizers.find_by_id(source.normalizer_id)
                    if source.normalizer_id
                    else None
                )
                if source.kafka_topic_identity is None and self.sources.has_durable_history(
                    source.connection_id, source.topic_name
                ):
                    source.is_enabled = False
                    # Keep this pending until the server drain worker runs.
                elif normalizer is None or not executable_rule(normalizer.rule):
                    source.is_enabled = False
                    source.removal_warning = "normalizer_unavailable"
                elif not source.kafka_topic_identity:
                    source.is_enabled = False
                    source.removal_warning = "topic_identity_unavailable"
                else:
                    source.is_enabled = True
                self.uow.commit()
                if source.is_enabled and self.lifecycle is not None:
                    self.lifecycle.wake()
                return source
            operation = self.sources.latest_removal_operation(assignment.id)
            if (
                source.removal_state == "revoking"
                and operation is not None
                and operation.state in {"pending", "running", "retry", "succeeded"}
            ):
                self.uow.commit()
                return source
            if self.agent_lifecycle is None:
                fail("agent_removal_unavailable", "Agent topic removal is unavailable", 503)
            source.removal_state = "revoking"
            source.removal_warning = None
            normalizer = (
                self.normalizers.find_by_id(source.normalizer_id) if source.normalizer_id else None
            )
            source.is_enabled = (
                normalizer is not None
                and executable_rule(normalizer.rule)
                and bool(source.kafka_topic_identity)
            )
            # The agent service commits the source transition and operation together.
            operation = self.agent_lifecycle.remove_topic(
                assignment.agent_id, assignment.id, str(uuid4())
            )
            source.removal_operation_id = operation.id
            self.uow.commit()
            if self.lifecycle is not None:
                self.lifecycle.wake()
            return source
        except Exception:
            self.uow.rollback()
            raise

    def accept_unproven_removal(
        self, source_id: UUID, actor_user_id: UUID, observed_checked_at: datetime
    ) -> Source:
        source = self.sources.find_by_id_for_update(source_id)
        if source is None or source.source_type != "kafka":
            fail("source_not_found", "Source not found")
        self._reject_managed(source_id)
        if source.is_archived and source.removal_risk_accepted:
            self.uow.commit()
            return source
        operation = (
            self.sources.removal_operation(source.removal_operation_id)
            if source.removal_operation_id
            else None
        )
        normalizer = (
            self.normalizers.find_by_id(source.normalizer_id) if source.normalizer_id else None
        )
        if (
            source.is_archived
            or source.removal_state != "draining"
            or source.removal_warning != "identity_history_unknown"
            or source.removal_unknown_checked_at is None
            or source.removal_unknown_checked_at != observed_checked_at
            or source.is_enabled
            or source.kafka_topic_identity is not None
            or source.connection_id is None
            or not self.sources.has_durable_history(source.connection_id, source.topic_name)
            or self.sources.agent_assignment(source_id) is not None
            or (
                source.removal_operation_id is not None
                and (operation is None or operation.state != "succeeded")
            )
            or normalizer is None
            or not executable_rule(normalizer.rule)
        ):
            fail("legacy_removal_risk_unavailable", "Legacy removal state changed", 409)
        now = current_time()
        source.is_enabled = False
        source.is_archived = True
        source.normalizer_id = None
        source.removal_state = "archived"
        source.removal_warning = "unproven_backlog_risk_accepted"
        source.removal_boundary = None
        source.removal_risk_accepted = True
        source.removal_risk_accepted_by_user_id = actor_user_id
        source.removal_risk_accepted_at = now
        source.removal_risk_reason = "identity_history_unknown"
        source.updated_at = now
        try:
            self.uow.commit()
            return source
        except Exception:
            self.uow.rollback()
            raise

    def set_normalizer(self, source_id: UUID, data: SourceNormalizerUpdate) -> Source:
        source = self.sources.find_by_id_for_update(source_id)
        if source is None or source.source_type != "kafka":
            fail("source_not_found", "Source not found")
        self._reject_managed(source_id)
        if source.removal_state is not None and not (
            source.removal_state == "draining"
            and not source.is_enabled
            and source.removal_warning == "normalizer_unavailable"
        ):
            fail("source_removal_in_progress", "Source removal is in progress", 409)
        if source.is_archived:
            fail("source_archived", "Archived source cannot be changed", 409)
        if source.is_enabled:
            fail("source_enabled", "Enabled source normalizer cannot change", 409)
        if data.normalizer_id is not None:
            if self.normalizers.find_by_id_for_update(data.normalizer_id) is None:
                fail("normalizer_not_found", "Normalizer not found")
            if self.sources.normalizer_in_use(data.normalizer_id, source_id):
                fail("normalizer_in_use", "Normalizer already belongs to a source", 409)
        try:
            self.sources.update(source, {"normalizer_id": data.normalizer_id}, current_time())
            self.uow.commit()
            return source
        except Exception:
            self.uow.rollback()
            raise

    def enable(self, source_id: UUID) -> Source:
        source = self.get(source_id)
        self._reject_managed(source_id)
        if source.removal_state is not None and not (
            source.removal_state == "draining"
            and not source.is_enabled
            and source.removal_warning == "topic_identity_unavailable"
        ):
            fail("source_removal_in_progress", "Source removal is in progress", 409)
        if source.is_archived:
            fail("source_archived", "Archived source cannot be enabled", 409)
        if source.normalizer_id is None:
            fail("source_normalizer_required", "Source requires a normalizer", 409)
        connection = self._connection(source.connection_id)
        normalizer = self.normalizers.find_by_id(source.normalizer_id)
        if normalizer is None:
            fail("normalizer_not_found", "Normalizer not found")
        if not executable_rule(normalizer.rule):
            fail("normalizer_legacy_incompatible", "Normalizer rule must be upgraded to v1", 409)
        snapshot = (
            source.connection_id,
            source.topic_name,
            source.normalizer_id,
            source.is_enabled,
            connection.id,
            tuple(connection.bootstrap_servers),
            connection.security_protocol,
        )
        topic, cluster_id = self._check_topic(connection, source.topic_name)
        if (
            source.kafka_topic_identity is not None
            and source.kafka_topic_identity != topic.identity
        ):
            fail("topic_recreated", "Kafka topic identity changed; await source archival", 409)
        checked = snapshot
        connection = self.connections.find_by_id_for_update(checked[0])
        source = self.sources.find_by_id_for_update(source_id)
        if source is None or connection is None:
            fail(
                "source_configuration_changed",
                "Source configuration changed during Kafka check",
                409,
            )
        if source.removal_state is not None and not (
            source.removal_state == "draining"
            and not source.is_enabled
            and source.removal_warning == "topic_identity_unavailable"
        ):
            fail("source_removal_in_progress", "Source removal is in progress", 409)
        current = (
            source.connection_id,
            source.topic_name,
            source.normalizer_id,
            source.is_enabled,
            connection.id,
            tuple(connection.bootstrap_servers),
            connection.security_protocol,
        )
        current_normalizer = self.normalizers.find_by_id_for_update(source.normalizer_id)
        if current != checked or current_normalizer is None:
            fail(
                "source_configuration_changed",
                "Source configuration changed during Kafka check",
                409,
            )
        if source.is_archived or (
            source.kafka_topic_identity is not None
            and source.kafka_topic_identity != topic.identity
        ):
            fail(
                "source_configuration_changed", "Source generation changed during Kafka check", 409
            )
        self._bind_cluster(connection, cluster_id)
        if source.kafka_topic_identity is None and self.sources.has_durable_history(
            source.connection_id, source.topic_name
        ):
            fail(
                "topic_identity_history_unknown",
                "Legacy topic identity needs explicit resolution",
                409,
            )
        if not executable_rule(current_normalizer.rule):
            fail("normalizer_legacy_incompatible", "Normalizer rule must be upgraded to v1", 409)
        try:
            self.sources.update(
                source,
                {
                    "is_enabled": True,
                    "kafka_topic_identity": topic.identity,
                    "removal_warning": None
                    if source.removal_state == "draining"
                    else source.removal_warning,
                },
                current_time(),
            )
            self.uow.commit()
            if self.lifecycle is not None:
                self.lifecycle.wake()
            return source
        except Exception:
            self.uow.rollback()
            raise

    def disable(self, source_id: UUID) -> Source:
        source = self.sources.find_by_id_for_update(source_id)
        if source is None or source.source_type != "kafka":
            fail("source_not_found", "Source not found")
        self._reject_managed(source_id)
        if source.removal_state is not None:
            fail("source_removal_in_progress", "Source removal is in progress", 409)
        try:
            self.sources.update(source, {"is_enabled": False}, current_time())
            self.uow.commit()
            if self.lifecycle is not None:
                self.lifecycle.stop_source(source_id)
            return source
        except Exception:
            self.uow.rollback()
            raise
