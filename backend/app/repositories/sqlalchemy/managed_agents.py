"""SQLAlchemy access for managed agent control state."""

from __future__ import annotations

from uuid import UUID

from sqlalchemy import delete, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from ...managed_identity import INTERNAL_CONNECTION_NAME
from ...models import (
    KafkaConnection,
    ManagedAgent,
    ManagedCommand,
    ManagedIngestUncertain,
    ManagedInput,
    ManagedSample,
    ManagedTopic,
    Normalizer,
    Source,
)
from ..protocols.managed_agents import ManagedConnectionConflict


class SqlAlchemyManagedAgentRepository:
    def __init__(self, session: Session):
        self.session = session

    def creation_lock(self, key: UUID) -> None:
        # A retry must wait for an uncommitted first creation before looking it up.
        self.session.execute(
            select(func.pg_advisory_xact_lock(
                func.hashtextextended(f"managed-agent-create:{key}", 0)
            ))
        )

    def agent_by_creation_key(self, key: UUID) -> ManagedAgent | None:
        return self.session.scalar(
            select(ManagedAgent)
            .where(ManagedAgent.create_idempotency_key == key)
            .with_for_update()
            .execution_options(populate_existing=True)
        )

    def agent(self, agent_id: UUID, *, lock: bool = False) -> ManagedAgent | None:
        if lock:
            return self.session.scalar(
                select(ManagedAgent)
                .where(ManagedAgent.id == agent_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        return self.session.get(ManagedAgent, agent_id, with_for_update=lock)

    def input(self, input_id: UUID, *, lock: bool = False) -> ManagedInput | None:
        if lock:
            return self.session.scalar(
                select(ManagedInput)
                .where(ManagedInput.id == input_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        return self.session.get(ManagedInput, input_id, with_for_update=lock)

    def has_uncertain_delivery(self, input_id: UUID) -> bool:
        return (
            self.session.scalar(
                select(ManagedIngestUncertain.delivery_id)
                .where(ManagedIngestUncertain.input_id == input_id)
                .limit(1)
            )
            is not None
        )

    def source(self, source_id: UUID, *, lock: bool = False) -> Source | None:
        if lock:
            return self.session.scalar(
                select(Source)
                .where(Source.id == source_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        return self.session.get(Source, source_id, with_for_update=lock)

    def normalizer(self, normalizer_id: UUID, *, lock: bool = False) -> Normalizer | None:
        if lock:
            return self.session.scalar(
                select(Normalizer)
                .where(Normalizer.id == normalizer_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        return self.session.get(Normalizer, normalizer_id, with_for_update=lock)

    def connection(self, connection_id: UUID, *, lock: bool = False) -> KafkaConnection | None:
        if lock:
            return self.session.scalar(
                select(KafkaConnection)
                .where(KafkaConnection.id == connection_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        return self.session.get(KafkaConnection, connection_id, with_for_update=lock)

    def command(self, command_id: UUID) -> ManagedCommand | None:
        return self.session.get(ManagedCommand, command_id)

    def input_command(self, input_id: UUID) -> ManagedCommand | None:
        return self.session.scalar(
            select(ManagedCommand)
            .where(ManagedCommand.input_id == input_id)
            .order_by(ManagedCommand.revision.desc())
            .limit(1)
        )

    def input_commands(self, agent_id: UUID) -> dict[UUID, ManagedCommand]:
        # PostgreSQL DISTINCT ON selects one latest command for each input.
        commands = self.session.scalars(
            select(ManagedCommand)
            .where(
                ManagedCommand.agent_id == agent_id,
                ManagedCommand.input_id.is_not(None),
            )
            .distinct(ManagedCommand.input_id)
            .order_by(ManagedCommand.input_id, ManagedCommand.revision.desc())
        )
        return {command.input_id: command for command in commands}

    def endpoint_command(self, agent_id: UUID) -> ManagedCommand | None:
        return self.session.scalar(
            select(ManagedCommand)
            .where(
                ManagedCommand.agent_id == agent_id,
                ManagedCommand.kind == "update_endpoint",
            )
            .order_by(ManagedCommand.revision.desc())
            .limit(1)
        )

    def sample_command(self, input_id: UUID, draft_id: UUID, run_id: UUID) -> ManagedCommand | None:
        return self.session.scalar(
            select(ManagedCommand)
            .where(
                ManagedCommand.input_id == input_id,
                ManagedCommand.kind == "sample_source",
                ManagedCommand.payload["draft_id"].astext == str(draft_id),
                ManagedCommand.payload["sample_run_id"].astext == str(run_id),
            )
            .order_by(ManagedCommand.revision.desc())
            .limit(1)
        )

    def agent_by_registration(self, code_hash: str) -> ManagedAgent | None:
        return self.session.scalar(
            select(ManagedAgent)
            .where(ManagedAgent.registration_code_hash == code_hash)
            .with_for_update()
        )

    def agents(self) -> list[ManagedAgent]:
        return list(
            self.session.scalars(
                select(ManagedAgent)
                .where(ManagedAgent.deleted_at.is_(None))
                .order_by(ManagedAgent.created_at)
            )
        )

    def source_links(self, source_ids: list[UUID]) -> list[tuple[ManagedInput, ManagedAgent]]:
        return list(
            self.session.execute(
                select(ManagedInput, ManagedAgent)
                .join(ManagedAgent, ManagedAgent.id == ManagedInput.agent_id)
                .where(ManagedInput.source_id.in_(source_ids))
            )
        )

    def inputs(
        self,
        agent_id: UUID,
        *,
        states: tuple[str, ...] | None = None,
        source_required: bool = False,
        lock: bool = False,
        order_by_id: bool = False,
    ) -> list[ManagedInput]:
        statement = select(ManagedInput).where(ManagedInput.agent_id == agent_id)
        if states is not None:
            statement = statement.where(ManagedInput.state.in_(states))
        if source_required:
            statement = statement.where(ManagedInput.source_id.is_not(None))
        statement = statement.order_by(ManagedInput.id if order_by_id else ManagedInput.created_at)
        if lock:
            statement = statement.with_for_update()
        return list(self.session.scalars(statement))

    def input_in_states(self, agent_id: UUID, states: tuple[str, ...]) -> bool:
        return (
            self.session.scalar(
                select(ManagedInput.id)
                .where(ManagedInput.agent_id == agent_id, ManagedInput.state.in_(states))
                .limit(1)
            )
            is not None
        )

    def first_input(self, agent_id: UUID, state: str, *, lock: bool = False) -> ManagedInput | None:
        statement = (
            select(ManagedInput)
            .where(ManagedInput.agent_id == agent_id, ManagedInput.state == state)
            .limit(1)
        )
        if lock:
            statement = statement.with_for_update()
        return self.session.scalar(statement)

    def commands(
        self,
        agent_id: UUID,
        *,
        states: tuple[str, ...],
        kind: str | None = None,
        before_revision: int | None = None,
    ) -> list[ManagedCommand]:
        statement = select(ManagedCommand).where(
            ManagedCommand.agent_id == agent_id, ManagedCommand.state.in_(states)
        )
        if kind is not None:
            statement = statement.where(ManagedCommand.kind == kind)
        if before_revision is not None:
            statement = statement.where(ManagedCommand.revision < before_revision)
        return list(self.session.scalars(statement.order_by(ManagedCommand.revision)))

    def samples(self, input_id: UUID, draft_id: UUID, run_id: UUID) -> list[ManagedSample]:
        return list(
            self.session.scalars(
                select(ManagedSample)
                .where(
                    ManagedSample.input_id == input_id,
                    ManagedSample.draft_id == draft_id,
                    ManagedSample.sample_run_id == run_id,
                )
                .order_by(ManagedSample.ordinal.asc().nulls_last(),
                          ManagedSample.created_at, ManagedSample.id)
            )
        )

    def sample_exists(self, input_id: UUID, draft_id: UUID, run_id: UUID) -> bool:
        return (
            self.session.scalar(
                select(ManagedSample.id)
                .where(
                    ManagedSample.input_id == input_id,
                    ManagedSample.draft_id == draft_id,
                    ManagedSample.sample_run_id == run_id,
                )
                .limit(1)
            )
            is not None
        )

    def sample_topic_ready(self, agent_id: UUID) -> bool:
        return (
            self.session.scalar(
                select(ManagedTopic.id)
                .where(
                    ManagedTopic.agent_id == agent_id,
                    ManagedTopic.source_id.is_(None),
                    ManagedTopic.state == "ready",
                )
                .limit(1)
            )
            is not None
        )

    def internal_connection_name_taken(self) -> bool:
        return (
            self.session.scalar(
                select(KafkaConnection.id)
                .where(KafkaConnection.name == INTERNAL_CONNECTION_NAME)
                .limit(1)
            )
            is not None
        )

    def add_internal_connection(self, connection: KafkaConnection) -> None:
        self.session.add(connection)
        try:
            self.session.flush()
        except IntegrityError as error:
            self.session.rollback()
            raise ManagedConnectionConflict from error

    def normalizer_in_use(self, normalizer_id: UUID, except_source: UUID | None) -> bool:
        statement = select(Source.id).where(
            Source.normalizer_id == normalizer_id, Source.is_archived.is_(False)
        )
        if except_source is not None:
            statement = statement.where(Source.id != except_source)
        return self.session.scalar(statement.limit(1)) is not None

    def topic_by_source(self, source_id: UUID, *, lock: bool = False) -> ManagedTopic | None:
        statement = select(ManagedTopic).where(ManagedTopic.source_id == source_id)
        if lock:
            statement = statement.with_for_update()
        return self.session.scalar(statement)

    def topics_for_agent(self, agent_id: UUID) -> list[ManagedTopic]:
        return list(
            self.session.scalars(
                select(ManagedTopic)
                .where(ManagedTopic.agent_id == agent_id)
                .order_by(ManagedTopic.id)
            )
        )

    def ready_provisioning_input(self, agent_id: UUID) -> ManagedInput | None:
        return self.session.scalar(
            select(ManagedInput)
            .join(ManagedTopic, ManagedTopic.source_id == ManagedInput.source_id)
            .where(
                ManagedInput.agent_id == agent_id,
                ManagedInput.state == "provisioning",
                ManagedTopic.state == "ready",
            )
            .with_for_update()
            .limit(1)
        )

    def delete_samples(self, input_id: UUID) -> None:
        self.session.execute(delete(ManagedSample).where(ManagedSample.input_id == input_id))

    def add(self, value: object) -> None:
        self.session.add(value)

    def flush(self) -> None:
        self.session.flush()

    def commit(self) -> None:
        self.session.commit()
