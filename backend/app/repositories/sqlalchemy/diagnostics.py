from datetime import datetime
from uuid import UUID

from sqlalchemy import Text, cast, func, or_, select
from sqlalchemy.dialects.postgresql import JSONPATH
from sqlalchemy.orm import Session

from ...models import (
    FluentBitAgent,
    FluentBitAgentTopic,
    KafkaConnection,
    KafkaOperationalEvent,
    Normalizer,
    ProcessingError,
    Source,
)


class SqlAlchemyDiagnosticsRepository:
    def __init__(self, session: Session) -> None:
        self.session = session

    def sources(self, limit: int, offset: int, q: str = ""):
        conditions = [Source.source_type == "kafka"]
        if q:
            escaped = q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            conditions.append(Source.name.ilike(f"%{escaped}%", escape="\\"))
        total = self.session.scalar(select(func.count()).select_from(Source).where(*conditions)) or 0
        rows = self.session.scalars(
            select(Source).where(*conditions).order_by(Source.name, Source.id).limit(limit).offset(offset)
        ).all()
        return list(rows), total

    def source(self, source_id: UUID):
        return self.session.scalar(select(Source).where(Source.id == source_id, Source.source_type == "kafka"))

    def topology(self, source: Source):
        normalizer = self.session.get(Normalizer, source.normalizer_id) if source.normalizer_id else None
        row = self.session.execute(
            select(FluentBitAgentTopic, FluentBitAgent)
            .join(FluentBitAgent, FluentBitAgent.id == FluentBitAgentTopic.agent_id)
            .where(FluentBitAgentTopic.source_id == source.id)
        ).first()
        return normalizer, row

    def connection_names(self, connection_ids: list[UUID]) -> dict[UUID, str]:
        if not connection_ids:
            return {}
        rows = self.session.execute(
            select(KafkaConnection.id, KafkaConnection.name)
            .where(KafkaConnection.id.in_(connection_ids))
        ).all()
        return {connection_id: name for connection_id, name in rows}

    def errors(
        self,
        source_id: UUID | None,
        stage: str | None,
        reason: str | None,
        q: str,
        start: datetime | None,
        end: datetime | None,
        limit: int,
        offset: int,
    ):
        query = select(ProcessingError)
        count = select(func.count()).select_from(ProcessingError)
        conditions = []
        if source_id is not None:
            conditions.append(ProcessingError.source_identity == source_id)
        if stage is not None:
            conditions.append(ProcessingError.stage == stage)
        if reason is not None:
            conditions.append(or_(
                func.jsonb_path_exists(
                    ProcessingError.diagnostics,
                    cast('$[*] ? (@.code == $target)', JSONPATH),
                    func.jsonb_build_object('target', reason),
                ),
                func.coalesce(
                    ProcessingError.diagnostics[0]["code"].astext, ProcessingError.stage,
                ) == reason,
            ))
        if q:
            escaped = q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            pattern = f"%{escaped}%"
            conditions.append(or_(
                ProcessingError.stage.ilike(pattern, escape="\\"),
                ProcessingError.normalizer_name.ilike(pattern, escape="\\"),
                cast(ProcessingError.diagnostics, Text).ilike(pattern, escape="\\"),
            ))
        if start is not None:
            conditions.append(ProcessingError.backend_processed_at >= start)
        if end is not None:
            conditions.append(ProcessingError.backend_processed_at < end)
        if conditions:
            query, count = query.where(*conditions), count.where(*conditions)
        total = self.session.scalar(count) or 0
        rows = self.session.scalars(
            query.order_by(ProcessingError.backend_processed_at.desc(), ProcessingError.id.desc())
            .limit(limit)
            .offset(offset)
        ).all()
        return list(rows), total

    def error(self, error_id: UUID):
        return self.session.get(ProcessingError, error_id)

    def events(
        self,
        source_id: UUID | None,
        kind: str | None,
        start: datetime | None,
        end: datetime | None,
        limit: int,
        offset: int,
    ):
        query = select(KafkaOperationalEvent)
        count = select(func.count()).select_from(KafkaOperationalEvent)
        conditions = []
        if source_id is not None:
            conditions.append(KafkaOperationalEvent.source_identity == source_id)
        if kind is not None:
            conditions.append(KafkaOperationalEvent.kind == kind)
        if start is not None:
            conditions.append(KafkaOperationalEvent.detected_at >= start)
        if end is not None:
            conditions.append(KafkaOperationalEvent.detected_at < end)
        if conditions:
            query, count = query.where(*conditions), count.where(*conditions)
        total = self.session.scalar(count) or 0
        rows = self.session.scalars(
            query.order_by(
                KafkaOperationalEvent.detected_at.desc(), KafkaOperationalEvent.id.desc()
            )
            .limit(limit)
            .offset(offset)
        ).all()
        return list(rows), total

    def overview(self, recent_limit: int, worker_source_ids: list[UUID]) -> dict:
        counts = self.session.execute(
            select(
                func.count(Source.id),
                func.count(Source.id).filter(Source.is_enabled.is_(True)),
                func.count(Source.id).filter(Source.is_archived.is_(True)),
            ).where(Source.source_type == "kafka")
        ).one()
        enabled_worker_ids = (
            set(self.session.scalars(
                select(Source.id).where(
                    Source.source_type == "kafka", Source.is_enabled.is_(True), Source.id.in_(worker_source_ids)
                )
            ).all())
            if worker_source_ids
            else set()
        )
        errors = self.session.scalars(
            select(ProcessingError)
            .order_by(ProcessingError.backend_processed_at.desc(), ProcessingError.id.desc())
            .limit(recent_limit)
        ).all()
        events = self.session.scalars(
            select(KafkaOperationalEvent)
            .order_by(KafkaOperationalEvent.detected_at.desc(), KafkaOperationalEvent.id.desc())
            .limit(recent_limit)
        ).all()
        return {
            "registered_sources": counts[0],
            "enabled_sources": counts[1],
            "archived_sources": counts[2],
            "enabled_worker_source_ids": enabled_worker_ids,
            "errors": list(errors),
            "events": list(events),
        }
