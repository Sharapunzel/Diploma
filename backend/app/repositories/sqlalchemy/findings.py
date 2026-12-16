from datetime import timedelta
from uuid import UUID

from sqlalchemy import (
    DateTime,
    Float,
    Integer,
    String,
    and_,
    case,
    cast,
    column,
    func,
    literal,
    select,
    true,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Session

from ...models.aggregate_history import (
    AggregateClosure,
    AggregateLateEvent,
    AggregateMembership,
    AggregateSnapshot,
    EntityAggregateMembership,
)
from ...models.detectors import Detector, DetectorWarmup, Finding
from ...schemas.findings import (
    FindingDetector,
    FindingFilters,
    FindingListQuery,
    FindingOverview,
)
from ..protocols.findings import FindingPageProjection


def _date(key: str):
    value = Finding.data[key].as_string()
    return case(
        (
            and_(
                value.op("~")(r"(Z|[+-][0-9]{2}:[0-9]{2})$"),
                func.pg_input_is_valid(value, "timestamp with time zone"),
            ),
            cast(value, DateTime(timezone=True)),
        ),
    )


def _value(key: str):
    return cast(Finding.data[key].as_string(), Float)


window_start = _date("start")
detector_name = func.nullif(Finding.data["detector_name"].as_string(), "")
kind = func.coalesce(Finding.data["kind"].as_string(), "general")
time_basis = case(
    (kind == "entity", "event_time"),
    (Finding.data["time_basis"].as_string() == "event_time", "event_time"),
    (
        Finding.data["time_basis"].as_string() == "backend_processed_at_historical",
        "backend_processed_at_historical",
    ),
    else_="availability_at",
)
grade = _value("grade")
confidence = _value("confidence")
ordering = (window_start.desc(), Finding.id.desc())


def _predicates(filters: FindingFilters):
    yield window_start >= filters.timestamp_from
    yield window_start < filters.timestamp_to
    if filters.kind:
        yield kind == filters.kind
    if filters.detector_id is not None:
        yield Finding.detector_id == filters.detector_id
    if filters.detector_ids:
        yield Finding.detector_id.in_(filters.detector_ids)
    for value, lower, upper in (
        (grade, filters.grade_min, filters.grade_max),
        (confidence, filters.confidence_min, filters.confidence_max),
    ):
        if lower is not None:
            yield value >= lower
        if upper is not None:
            yield value <= upper


def _page_offset(query: FindingListQuery, predicates):
    if query.anchor_id is None:
        return literal(query.offset)
    ranked = (
        select(Finding.id, func.row_number().over(order_by=ordering).label("position"))
        .where(*predicates)
        .subquery()
    )
    return (
        select(((ranked.c.position - 1) // query.limit) * query.limit)
        .where(ranked.c.id == query.anchor_id)
        .scalar_subquery()
    )


class SqlAlchemyFindingRepository:
    def __init__(self, session: Session):
        self.session = session

    def page(self, query: FindingListQuery, include_contributions: bool = True) -> FindingPageProjection | None:
        predicates = tuple(_predicates(query))
        total = select(func.count()).select_from(Finding).where(*predicates).scalar_subquery()
        metadata = select(
            total.label("total"), _page_offset(query, predicates).label("page_offset")
        ).cte("findings_page")
        # Resolve the anchor and read its page in the same statement snapshot.
        contribution_columns = [Finding.data[key].label(key)
                                for key in ("feature_keys", "feature_names", "attribution", "coordinate_attribution")]
        items = (
            select(
                Finding.id,
                Finding.detector_id,
                kind.label("kind"),
                *(Finding.data[k].as_string().label(k) for k in (
                    "entity_field", "entity_value_type", "entity_value_json", "entity_key")),
                detector_name.label("detector_name"),
                Finding.data["source_name"].as_string().label("source_name"),
                window_start.label("window_start"),
                _date("end").label("window_end"),
                time_basis.label("time_basis"),
                grade.label("grade"),
                confidence.label("confidence"),
                Finding.late,
                func.coalesce(Finding.data["accelerated_used"].as_boolean(), False).label(
                    "accelerated_used"
                ),
                *(contribution_columns if include_contributions else []),
            )
            .where(*predicates)
            .order_by(*ordering)
            .limit(query.limit)
            .offset(func.coalesce(select(metadata.c.page_offset).scalar_subquery(), 0))
            .subquery("findings_items")
        )
        statement = (
            select(metadata.c.total, metadata.c.page_offset, *items.c)
            .select_from(metadata.outerjoin(items, true()))
            .order_by(items.c.window_start.desc(), items.c.id.desc())
        )
        rows = self.session.execute(statement).mappings().all()
        offset = rows[0]["page_offset"]
        if offset is None:
            return None
        return FindingPageProjection(
            items=[dict(row) for row in rows if row["id"] is not None],
            total=rows[0]["total"],
            limit=query.limit,
            offset=offset,
        )

    def participants(self, finding_id, ids):
        closure, key = self.session.execute(select(Finding.working_point_id,
            Finding.data["entity_key"].as_string()).where(Finding.id == finding_id)).one()
        table = EntityAggregateMembership if key else AggregateMembership
        query = select(table.event_id).where(table.closure_id == closure, table.event_id.in_(ids))
        if key:
            query = query.where(table.entity_key == key)
        states = {identity: "participant" for identity in self.session.scalars(query)}
        late = select(AggregateLateEvent.event_id).where(AggregateLateEvent.closure_id == closure,
            AggregateLateEvent.event_id.in_(ids))
        states.update({identity: "late" for identity in self.session.scalars(late)})
        return states

    def matching(self, rule, documents):
        from .aggregate_compiler import compile_condition

        rows = func.jsonb_each(literal({str(k): v for k, v in documents.items()}, JSONB)).table_valued(
            "key", column("value", JSONB))
        condition, _ = compile_condition(rule.rule.where, rows.c.value, rule.fields)
        return {UUID(key) for key in self.session.scalars(select(rows.c.key).where(condition))}

    def filtered_windows(self, query):
        expected = Finding.data["event_count"].as_integer()
        # If the immutable pre-filter snapshot has the same cardinality,
        # every input passed. Still verify the actual member IDs in overview.
        received = AggregateSnapshot.metadata_json["membership_count"].astext
        return self.session.execute(select(Finding.working_point_id, Finding.id, expected)
            .outerjoin(AggregateSnapshot, AggregateSnapshot.closure_id == Finding.working_point_id)
            .where(received.is_distinct_from(cast(expected, String)), *_predicates(query), kind == "general",
                   Finding.data["aggregate_rule"]["where"].as_string().is_not(None),
                   expected.is_not(None))
            .distinct(Finding.working_point_id).limit(101)).all()

    def overview(self, query, *, include_live: bool, matches=None):
        predicates = tuple(_predicates(query))
        # PostgreSQL EXTRACT returns NUMERIC. div keeps the product exact even
        # for periods too large for a bigint microsecond numerator.
        duration = (query.timestamp_to - query.timestamp_from) // timedelta(microseconds=1)
        offset = func.extract("epoch", window_start - query.timestamp_from) * 1_000_000
        index = cast(func.div(offset * 48, duration), Integer)
        counts = [0] * 48
        for position, count in self.session.execute(select(index, func.count()).where(
                *predicates).group_by(index)):
            counts[min(position, 47)] = count

        # A closure may be shared by multiple detectors and entity findings.
        selected = select(Finding.working_point_id.label("closure"),
            Finding.data["entity_key"].as_string().label("key"),
            Finding.data["event_count"].as_integer().label("expected")).where(
                *predicates).distinct().cte()
        tracks = self._tracks(query) if include_live else []
        if matches is None:
            windows = self.session.scalar(select(func.count(selected.c.closure.distinct())))
            return FindingOverview(windows=windows, events=None, counts=counts, tracks=tracks)
        ordinary, entity = AggregateMembership, EntityAggregateMembership
        members = select(ordinary.closure_id, ordinary.event_id, selected.c.key).join(
            selected, (selected.c.closure == ordinary.closure_id) & selected.c.key.is_(None)
        )
        if matches:
            # One bound JSON document, even for thousands of events. Restrict only
            # ordinary inputs with a global filter, retaining per-closure provenance.
            pairs = {str(c): {str(i): True for i in ids} for c, ids in matches.items()}
            accepted = literal(pairs, JSONB)
            closure = cast(ordinary.closure_id, String)
            members = members.where(~func.jsonb_exists(accepted, closure) |
                func.jsonb_exists(func.jsonb_extract_path(accepted, closure), cast(ordinary.event_id, String)))
        members = members.union_all(select(entity.closure_id, entity.event_id, entity.entity_key).join(
            selected, (selected.c.closure == entity.closure_id) &
            (selected.c.key == entity.entity_key))).cte()
        sizes = select(members.c.closure_id, members.c.key, func.count().label("size")).group_by(
            members.c.closure_id, members.c.key).subquery()
        # Reuse the materialized members for both verification and deduplication.
        unique = select(func.count(members.c.event_id.distinct())).scalar_subquery()
        windows, events, confirmed = self.session.execute(select(func.count(selected.c.closure.distinct()), unique.label("events"),
            func.bool_and(selected.c.expected.is_not_distinct_from(func.coalesce(sizes.c.size, 0))))
            .select_from(selected.outerjoin(sizes, (selected.c.closure == sizes.c.closure_id)
                & selected.c.key.is_not_distinct_from(sizes.c.key)))).one()
        return FindingOverview(windows=windows, events=events if not windows or confirmed else None,
                               counts=counts, tracks=tracks)

    def _tracks(self, query):
        closure = AggregateClosure
        span = func.tstzrange(closure.start_utc, closure.end_utc)
        def ranges(state):
            return func.range_agg(span).filter((closure.payload_state == state) &
                (closure.calculation_status == "computed"))
        history = select(closure.aggregate_id, ranges("present").label("available"),
            ranges("cleared").label("cleared")).where(
            closure.end_utc > query.timestamp_from, closure.start_utc < query.timestamp_to
        ).group_by(closure.aggregate_id).subquery()
        statement = select(Detector.id, Detector.name, Detector.kind,
            DetectorWarmup.plan["first_start"].astext, DetectorWarmup.cutoff,
            history.c.available, history.c.cleared).outerjoin(
                DetectorWarmup, Detector.active_attempt_id == DetectorWarmup.id
            ).outerjoin(history, history.c.aggregate_id == Detector.aggregate_id)
        if query.kind:
            statement = statement.where(Detector.kind == query.kind)
        ids = query.detector_ids or ([query.detector_id] if query.detector_id else [])
        if ids:
            statement = statement.where(Detector.id.in_(ids))
        return [{"detector_id": identity, "detector_name": name, "kind": type_name,
            "warmup_start": start, "warmup_end": end if start else None,
            "available": [(r.lower, r.upper) for r in available or []],
            "cleared": [(r.lower, r.upper) for r in cleared or []]}
            for identity, name, type_name, start, end, available, cleared
            in self.session.execute(statement.order_by(Detector.name, Detector.id))]

    def detectors(self) -> list[FindingDetector]:
        latest = (
            select(Finding.detector_id, detector_name.label("detector_name"))
            .distinct(Finding.detector_id)
            .order_by(
                Finding.detector_id,
                detector_name.is_(None),
                window_start.desc().nulls_last(),
                Finding.id.desc(),
            )
            .subquery()
        )
        rows = self.session.execute(
            select(latest).order_by(latest.c.detector_name, latest.c.detector_id)
        ).mappings()
        return [FindingDetector.model_validate(dict(row)) for row in rows]

    def snapshot(self, finding_id: UUID) -> tuple[UUID, bool, dict] | None:
        row = self.session.execute(
            select(Finding.detector_id, Finding.late, Finding.data).where(Finding.id == finding_id)
        ).one_or_none()
        return tuple(row) if row is not None else None
