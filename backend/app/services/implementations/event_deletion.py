from uuid import UUID

from ...core.errors import DomainError
from ...repositories.protocols import UnitOfWork
from ...repositories.protocols.event_archive import EventArchiveRepository
from ...repositories.protocols.events import EventQueryRepository, EventSourceRepository
from ...repositories.protocols.parsed_logs import ParsedLogRepository
from ..protocols.event_deletion import EventIdDecoder


class LocalEventDeletionService:
    def __init__(
        self,
        sources: EventSourceRepository,
        events: EventQueryRepository,
        ids: EventIdDecoder,
        logs: ParsedLogRepository,
        unit_of_work: UnitOfWork,
        archive: EventArchiveRepository | None = None,
    ):
        self.sources = sources
        self.events = events
        self.ids = ids
        self.logs = logs
        self.unit_of_work = unit_of_work
        self.archive = archive

    def delete(self, source_id: UUID, event_id: str) -> None:
        source = self.sources.source_type(source_id)
        if source is None or source[0] != "kafka":
            raise DomainError("event_not_found", "Event not found", 404)
        identity = self.ids.decode(event_id)
        locked = False
        try:
            if self.archive is not None:
                locked = self.archive.try_lock(source_id)
                if not locked:
                    raise DomainError("archive_busy", "Archive is busy", 503)
                if self.archive.locator(source_id, identity) is not None:
                    raise DomainError("archive_delete_requires_worker",
                                      "Archived event deletion requires archive cleanup", 409)
            log = self.events.get(source_id, identity)
            if self.archive is not None:
                if not self.archive.tombstone_single(source_id, identity):
                    raise DomainError("event_not_found", "Event not found", 404)
            elif log is None:
                raise DomainError("event_not_found", "Event not found", 404)
            else:
                self.logs.delete(log)
            self.unit_of_work.commit()
        except DomainError:
            self.unit_of_work.rollback()
            raise
        except Exception as error:
            self.unit_of_work.rollback()
            raise DomainError("internal_error", "Internal server error", 500) from error
        finally:
            if locked:
                self.archive.unlock(source_id)
