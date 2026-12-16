from typing import Protocol
from uuid import UUID

from ...schemas.findings import (
    FindingCard,
    FindingDetector,
    FindingListQuery,
    FindingPage,
    FindingStatistics,
)
from .events import EventQueryService


class FindingService(Protocol):
    def page(self, query: FindingListQuery, include_contributions: bool = True, *, include_live: bool = False, events: EventQueryService | None = None) -> FindingPage: ...
    def detectors(self) -> list[FindingDetector]: ...
    def statistics(self, finding_id: UUID, events: EventQueryService) -> FindingStatistics: ...
    def card(self, finding_id: UUID) -> FindingCard: ...
