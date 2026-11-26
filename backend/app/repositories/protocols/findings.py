from dataclasses import dataclass
from typing import Any, Protocol
from uuid import UUID

from ...schemas.findings import (
    FindingDetector,
    FindingListQuery,
)


@dataclass(frozen=True)
class FindingPageProjection:
    items: list[dict[str, Any]]
    total: int
    limit: int
    offset: int


class FindingRepository(Protocol):
    def page(self, query: FindingListQuery, include_contributions: bool = True) -> FindingPageProjection | None: ...
    def detectors(self) -> list[FindingDetector]: ...
    def snapshot(self, finding_id: UUID) -> tuple[UUID, bool, dict] | None: ...
