"""Private, generation-scoped aggregate inputs and projection queries."""

from datetime import UTC, timedelta
from uuid import UUID

from psycopg.types.json import Jsonb
from sqlalchemy import (
    BigInteger,
    Text,
    and_,
    case,
    delete,
    func,
    literal,
    not_,
    or_,
    select,
    text,
    tuple_,
)
from sqlalchemy.dialects.postgresql import JSONB

from ...models import (
    AggregateMembership,
    AggregateRun,
    AggregateRunEvent,
    AggregateRunGroup,
    AggregateWindowAttempt,
    EntityAggregateMembership,
    EventArchiveEvent,
    ParsedLog,
)
from .aggregate_compiler import aggregate_statement, compile_condition, read_statistics
from .aggregate_event_time import archive_backed_rows, eligible_events

EVENT = AggregateRunEvent.__table__
GROUP = AggregateRunGroup.__table__
COPY_SIGNATURE = b"PGCOPY\n\xff\r\n\0" + bytes(8)
COPY_END = b"\xff\xff"


def _projection(data, paths):
    # Test presence against the original JSONB. ABSENT ON NULL can also
    # discard an explicit JSON null, changing entity exclusion diagnostics.
    root = {}
    for path in sorted(paths):
        branch = root
        for key in path.split("."):
            branch = branch.setdefault(key, {})
        branch[None] = True

    empty = func.jsonb_build_object(type_=JSONB)

    def project(parent, tree):
        document = None
        present = []
        for key, children in tree.items():
            value = parent[key]
            if None in children:
                exists = value.is_not(None)
            else:
                value, exists = project(value, children)
            # Omit synthetic parents when every requested descendant is absent.
            present.append(exists)
            pair = func.jsonb_build_object(literal(key, type_=Text).cast(Text), value, type_=JSONB)
            item = case((exists, pair), else_=empty)
            document = item if document is None else document.concat(item)
        return document, or_(*present)

    return project(data, root)[0] if root else empty


def _input(run, stop, after=0):
    return select(EVENT).where(EVENT.c.run_id == run.id, EVENT.c.generation == run.generation,
        EVENT.c.ordinal > after, EVENT.c.ordinal <= stop).subquery()


def _members(base, compiled, field):
    matches, invalid = compile_condition(compiled.rule.where, base.c.ecs_data, compiled.fields)
    raw = func.jsonb_extract_path(base.c.ecs_data, *field.split("."), type_=JSONB)
    return select(base.c.event_id, base.c.event_time, base.c.ecs_data,
        raw.label("entity_value"), func.jsonb_typeof(raw).label("value_type")).where(matches, not_(invalid)).subquery()


class SqlAlchemyRunQueries:
    def mark_run_query(self, owner):
        # LOCAL is automatically cleared on commit/rollback before pool reuse.
        self.session.execute(select(func.set_config("application_name", f"aggregate-{owner}", True)))

    def observe_run(self, identity):
        return self.session.scalar(select(AggregateRun).where(AggregateRun.id == identity)
            .with_for_update(skip_locked=True))

    def interrupt_run(self, owner):
        self.session.execute(text("""
            SELECT pg_cancel_backend(pid) FROM pg_stat_activity
            WHERE datname=current_database() AND usename=current_user
              AND application_name=:label AND state='active' AND pid<>pg_backend_pid()
        """), {"label": f"aggregate-{owner}"})

    def run(self, identity, *, lock=False):
        return self.session.get(AggregateRun, identity, populate_existing=True, with_for_update=lock)

    def add_run(self, run):
        self.session.add(run)
        self.session.flush()

    def preview_receipt(self, actor, request):
        return self.session.scalar(select(AggregateRun).where(AggregateRun.actor == actor,
            AggregateRun.request == request, AggregateRun.state == "complete",
            AggregateRun.result["receipt"].as_boolean(), AggregateRun.expires > func.clock_timestamp()
        ).order_by(AggregateRun.created.desc()).limit(1).with_for_update())

    def preview_due(self, limit, excluded, stale_seconds):
        now = func.clock_timestamp()
        query = select(AggregateRun.id).where(AggregateRun.actor.is_not(None),
            AggregateRun.state == "queued", AggregateRun.expires > now,
            or_(AggregateRun.owner.is_(None), AggregateRun.touched < now - timedelta(seconds=stale_seconds)))
        if excluded:
            query = query.where(AggregateRun.id.not_in(excluded))
        return list(self.session.scalars(query.order_by(AggregateRun.touched).limit(limit)))

    def drop_abandoned_input(self, run, limit):
        keys = tuple_(*EVENT.primary_key.columns)
        page = select(*EVENT.primary_key.columns).where(EVENT.c.run_id == run.id,
            EVENT.c.generation != run.generation).limit(limit)
        return self.session.execute(delete(EVENT).where(keys.in_(page))).rowcount

    def sweep_runs(self, limit, stale_seconds=300):
        """One locked, restartable page. An attempt disappears only at committed revocation."""
        orphan = ~select(AggregateWindowAttempt.attempt_id).where(
            AggregateWindowAttempt.attempt_id == AggregateRun.id).exists()
        run = self.session.scalar(select(AggregateRun).where(or_(
            AggregateRun.owner.is_(None),
            AggregateRun.touched <= func.clock_timestamp() - timedelta(seconds=stale_seconds)
        ), or_(
            AggregateRun.state == "discard", AggregateRun.expires <= func.clock_timestamp(),
            and_(AggregateRun.actor.is_(None), orphan)
        )).order_by(AggregateRun.touched).limit(1).with_for_update(skip_locked=True))
        if run is None:
            return False
        run.state, run.owner = "discard", None
        for table in (GROUP, EVENT):
            keys = tuple_(*table.primary_key.columns)
            page = select(*table.primary_key.columns).where(table.c.run_id == run.id).limit(limit)
            if self.session.execute(delete(table).where(keys.in_(page))).rowcount:
                return True
        self.session.delete(run)
        return True

    def needs_workspace(self, source, start, end, size):
        if self.archive and self.session.scalar(select(EventArchiveEvent.event_id).where(
                EventArchiveEvent.source_identity == source, EventArchiveEvent.event_time >= start,
                EventArchiveEvent.event_time < end).limit(1)) is not None:
            return True
        return self.session.scalar(select(ParsedLog.id).where(ParsedLog.source_id == source,
            ParsedLog.event_time_reason.is_(None),
            ParsedLog.event_time_utc >= start.astimezone(UTC).replace(tzinfo=None),
            ParsedLog.event_time_utc < end.astimezone(UTC).replace(tzinfo=None)).offset(size).limit(1)) is not None

    def input_pages(self, identity, generation, source, start, end, reference, budget, paths):
        def selections():
            yield eligible_events(source, start, end, reference)
            if self.archive:
                for records in self.archive.aggregate_pages(source, start, end,
                        snapshot_boundary=reference, budget=budget):
                    if records:
                        yield eligible_events(source, start, end, reference,
                            archive_backed_rows(source, records, archive_only=True))

        # Psycopg COPY returns one binary tuple per read, header on first row,
        # trailer in its own packet. Relay bytes without decoding JSON numbers.
        connection = self.session.connection()
        offset = 0
        for events in selections():
            query = select(literal(identity), literal(generation),
                (func.row_number().over() + offset).cast(BigInteger), events.c.event_id,
                events.c.event_time, events.c.fingerprint, _projection(events.c.ecs_data, paths))
            sql = query.compile(dialect=connection.dialect, compile_kwargs={"render_postcompile": True})
            params = {k: Jsonb(v) if isinstance(v, list) else v for k, v in sql.params.items()}
            self.read_budget(budget.milliseconds())
            with connection.connection.driver_connection.cursor() as cursor, cursor.copy(
                    f"COPY ({sql}) TO STDOUT (FORMAT BINARY)", params) as stream:
                page, count = bytearray(), 0
                first = True
                for packet in stream:
                    if first:
                        if packet[:19] != COPY_SIGNATURE:
                            raise ValueError("invalid_aggregate_input_header")
                        packet, first = packet[19:], False
                    if packet == COPY_END:
                        continue
                    if not packet:
                        continue
                    page.extend(packet)
                    count += 1
                    if len(page) >= 2**21 or count >= 8192:
                        budget.check()
                        yield page, count
                        offset += count
                        page, count = bytearray(), 0
                if count:
                    yield page, count
                    offset += count

    def append_input(self, page, count):
        with self.session.connection().connection.driver_connection.cursor() as cursor:
            with cursor.copy("COPY logs.aggregate_run_events (run_id,generation,ordinal,event_id,"
                             "event_time,fingerprint,ecs_data) FROM STDIN (FORMAT BINARY)") as stream:
                stream.write(COPY_SIGNATURE)
                stream.write(page)
                stream.write(COPY_END)
            if cursor.rowcount != count:
                raise ValueError("aggregate_input_count_mismatch")

    def run_statistics(self, run, stop, compiled, after=0):
        base = _input(run, stop, after)
        statement = aggregate_statement(base, compiled, spilling=True)
        return read_statistics(self.session.execute(statement).mappings().one(), compiled, spilling=True)

    def run_entities(self, run, stop, compiled, field, budget):
        members = _members(_input(run, stop), compiled, field)
        valid = members.c.value_type.in_(["string", "boolean", "number"])
        exclusions = dict(self.session.execute(select(func.coalesce(members.c.value_type, "missing"),
            func.count()).where(~func.coalesce(valid, False)).group_by(members.c.value_type)).all())
        usable = select(members).where(valid).subquery()
        statement = aggregate_statement(usable, compiled, group_column="entity_value", spilling=True)

        def rows():
            with self.session.execute(statement.execution_options(yield_per=32)) as cursor:
                for item in cursor.mappings():
                    budget.check()
                    yield item["entity_value_type"], item["entity_value_json"], read_statistics(item, compiled, spilling=True)
        return exclusions, rows()

    def add_groups(self, identity, version, groups):
        self.session.execute(GROUP.insert(), [
            {"run_id": identity, "version": version, "entity_key": item["entity_key"], "data": item}
            for item in groups])

    def groups(self, identity, version, *, limit=None, offset=0, key=None):
        query = select(GROUP.c.data).where(GROUP.c.run_id == identity, GROUP.c.version == version)
        if key:
            query = query.where(GROUP.c.entity_key == key)
        query = query.order_by(GROUP.c.entity_key).offset(offset).limit(limit)
        return self.session.scalars(query.execution_options(yield_per=32))

    def publish_members(self, point_id, run, compiled, field):
        # Bound the number of deferred FK checks per statement while retaining
        # a single atomic publication transaction.
        for first in range(0, run.position, 50000):
            last = min(run.position, first + 50000)
            base = _input(run, last, first)
            copied = self.session.execute(AggregateMembership.__table__.insert()
                .execution_options(preserve_rowcount=True).from_select(
                    ["closure_id", "event_id", "event_time", "fingerprint"], select(literal(point_id),
                        base.c.event_id, func.timezone("UTC", base.c.event_time), base.c.fingerprint)))
            if copied.rowcount != last - first:
                raise ValueError("aggregate_membership_mismatch")
        if field:
            base = _input(run, run.position)
            members = _members(base, compiled, field)
            groups = select(GROUP.c.entity_key, GROUP.c.data["value_json"].astext.cast(JSONB).label("value")).where(
                GROUP.c.run_id == run.id, GROUP.c.version == UUID(run.result["version"])).subquery()
            copied = self.session.execute(EntityAggregateMembership.__table__.insert().execution_options(preserve_rowcount=True).from_select(
                ["closure_id", "event_id", "entity_key"], select(literal(point_id),
                    members.c.event_id, groups.c.entity_key).join_from(members, groups,
                        members.c.entity_value == groups.c.value)))
            if copied.rowcount != run.result["members"]:
                raise ValueError("entity_membership_mismatch")
