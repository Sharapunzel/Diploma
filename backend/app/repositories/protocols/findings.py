from dataclasses import dataclass
from typing import Any, Protocol
from uuid import UUID

from ...schemas.findings import (
    FindingDetector,
    FindingListQuery,
    FindingOverview,
)


@dataclass(frozen=True)
class FindingPageProjection:
    items: list[dict[str, Any]]
    total: int
    limit: int
    offset: int


class FindingRepository(Protocol):
    def overview(self, query: FindingListQuery, *, include_live: bool, matches: dict[UUID, set[UUID]] | None) -> FindingOverview: ...
    def filtered_windows(self, query: FindingListQuery) -> list[tuple[UUID, UUID, int]]: ...
    def matching(self, rule, documents: dict[UUID, dict]) -> set[UUID]: ...
    def participants(self, finding_id: UUID, ids: list[UUID]) -> dict[UUID, str]: ...
    def page(self, query: FindingListQuery, include_contributions: bool = True) -> FindingPageProjection | None: ...
    def detectors(self) -> list[FindingDetector]: ...
    def snapshot(self, finding_id: UUID) -> tuple[UUID, bool, dict] | None: ...
