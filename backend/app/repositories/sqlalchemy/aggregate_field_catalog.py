"""Bounded JSONB object-path discovery across working and archive history."""

import hashlib
import json
from collections import OrderedDict
from dataclasses import dataclass
from itertools import chain, groupby
from threading import Lock
from types import SimpleNamespace
from uuid import UUID
from weakref import ref

from sqlalchemy import Text, func, select, text

from ...aggregation.field_catalog import check_limit
from ...core.errors import DomainError
from ...models import EventArchiveEvent, Normalizer, ParsedLog

# Cache only path summaries. Keys are derived in the same RR snapshot as the
# payload. A heap rewrite can cause a cache miss, never a partial answer.
_BLOCKS_PER_PAGE = 64
_CACHE = OrderedDict()
_SUMMARIES = OrderedDict()
_ARCHIVES = OrderedDict()
_PAGE_CAPACITY = 3072
_PAGES_PER_SUMMARY = 64
_LOCK = Lock()


@dataclass(frozen=True)
class _ArchivePrefix:
    rows: int = 0
    last: UUID | None = None
    paths: frozenset = frozenset()
    complete: bool = False


def _checkpoint(key, prefix):
    # Concurrent requests for the same immutable prefix must never rewind it.
    with _LOCK:
        current = _ARCHIVES.get(key)
        if current and (current.complete or current.rows > prefix.rows or
                        (current.rows == prefix.rows and not prefix.complete)):
            return False
        _ARCHIVES[key] = prefix
        _ARCHIVES.move_to_end(key)
        while len(_ARCHIVES) > 256 or sum(len(entry.paths) for entry in _ARCHIVES.values()) > 16384:
            _ARCHIVES.popitem(last=False)
        return key in _ARCHIVES


def _remember(key, load, progress=None):
    # A pass over a large hot history must not evict archive or range
    # summaries before they can be used again.
    cache, entries, paths = {
        "hot": (_CACHE, _PAGE_CAPACITY, 32768),
    }.get(key[3], (_SUMMARIES, 768, 16384))
    with _LOCK:
        if key in cache:
            cache.move_to_end(key)
            return cache[key]
    result = load()
    with _LOCK:
        cache[key] = result
        while len(cache) > entries or sum(map(len, cache.values())) > paths:
            cache.popitem(last=False)
    if progress:
        progress()
    return result


class SqlAlchemyFieldCatalogQueries:
    def __init__(self, session):
        self.session = session

    def catalog_limits(self, milliseconds, work_mem_mb):
        # Values are parameters, and limits apply to lock waits as well as work.
        self.session.execute(select(
            func.set_config("statement_timeout", str(milliseconds), True),
            func.set_config("lock_timeout", str(milliseconds), True),
            func.set_config("work_mem", f"{work_mem_mb}MB", True),
            func.set_config("jit", "off", True)))

    def catalog_preflight(self, source_id, before_read):
        rows = self.session.scalar(select(func.count()).select_from(ParsedLog).where(
            ParsedLog.source_identity == source_id))
        if self.archive is not None:
            before_read()
            rows += self.session.scalar(select(func.count()).select_from(
                EventArchiveEvent).where(EventArchiveEvent.source_identity == source_id,
                    ~select(ParsedLog.id).where(ParsedLog.id == EventArchiveEvent.event_id).exists()))
        return rows

    def catalog_normalizer_size(self, normalizer_id):
        return self.session.execute(select(Normalizer.id, Normalizer.version,
            func.octet_length(Normalizer.rule.cast(Text))).where(Normalizer.id == normalizer_id)).one_or_none()

    def catalog_normalizer_rule(self, normalizer_id):
        return self.session.scalar(select(Normalizer.rule).where(Normalizer.id == normalizer_id))

    def catalog_paths(self, source_id, limits, before_read, progress=None):
        # A block range is a bounded physical page, not a cursor across
        # transactions. Only its digest survives the snapshot.
        engine = ref(self.session.get_bind())
        before_read()
        blocks = self.session.execute(text("""
            WITH pages AS (
                SELECT split_part(trim(both '()' from ctid::text), ',', 1)::bigint / :blocks AS page,
                       sha256(string_agg(uuid_send(id) || xidsend(xmin), ''::bytea ORDER BY id)) AS token
                FROM logs.parsed_logs WHERE source_identity = :source
                GROUP BY 1
            )
            SELECT page, token,
                   sha256(string_agg(token, ''::bytea) OVER (
                       ORDER BY page ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                   )) AS signature
            FROM pages ORDER BY page
        """), {"source": source_id, "blocks": _BLOCKS_PER_PAGE}, execution_options={"yield_per": 128})
        try:
            first = next(blocks, None)
            if first:
                signature = bytes(first.signature)

                def collect(pages):
                    paths = set()
                    for page, token, _ in pages:
                        key = (engine, source_id, limits, "hot", bytes(token))
                        paths.update(_remember(key, lambda page=page: self._discover_paths(
                            source_id, limits, before_read, page=page), progress))
                        check_limit(len(paths), limits.nodes, "nodes")
                    return frozenset(paths)

                def hot():
                    paths = set()
                    for _, group in groupby(chain((first,), blocks), lambda row: row.page // _PAGES_PER_SUMMARY):
                        before_read()
                        pages = tuple(group)
                        digest = hashlib.sha256(b"".join(bytes(row.token) for row in pages)).digest()
                        key = (engine, source_id, limits, "range", digest)
                        paths.update(_remember(key, lambda pages=pages: collect(pages)))
                        check_limit(len(paths), limits.nodes, "nodes")
                    return frozenset(paths)

                # Keep the combined summary even when individual pages exceed
                # the LRU capacity. A search hit never cycles through the LRU.
                yield from _remember((engine, source_id, limits, "all_hot", signature), hot)
        finally:
            blocks.close()
        if self.archive is None:
            return

        before_read()
        count = self.session.scalar(select(func.count()).select_from(EventArchiveEvent)
            .where(EventArchiveEvent.source_identity == source_id))
        if not count:
            return
        # The archive projection excludes exactly the IDs shadowed by hot
        # copies. Hash only that overlap in the same RR snapshot. The index
        # and generation cover changes to the archive itself.
        before_read()
        overlap = hashlib.sha256()
        query = select(EventArchiveEvent.event_id).join(ParsedLog,
            ParsedLog.id == EventArchiveEvent.event_id).where(
                EventArchiveEvent.source_identity == source_id).order_by(EventArchiveEvent.event_id)
        with self.session.execute(query.execution_options(yield_per=1024)) as cursor:
            for page in cursor.scalars().partitions(1024):
                before_read()
                overlap.update(b"".join(identity.bytes for identity in page))
        key = (engine, source_id, limits, "archive", count,
               self.archive.aggregate_generation(source_id), overlap.digest())
        with _LOCK:
            prefix = _ARCHIVES.get(key, _ArchivePrefix())
            if key in _ARCHIVES:
                _ARCHIVES.move_to_end(key)
        if prefix.complete:
            yield from prefix.paths
            return

        paths = set(prefix.paths)
        seen, last = prefix.rows, prefix.last
        for records in self.archive.aggregate_pages(source_id, None, None,
                snapshot_boundary=self.now(), include_invalid=True, after_event=last,
                budget=SimpleNamespace(check=before_read)):
            paths.update(self._discover_paths(source_id, limits, before_read, records=records))
            check_limit(len(paths), limits.paths + 1, "paths")
            seen += len(records)
            last = UUID(records[-1]["id"])
            if seen > count:
                raise DomainError("archive_corrupt", "Archive catalog count mismatch", 503)
            if _checkpoint(key, _ArchivePrefix(seen, last, frozenset(paths))) and progress:
                progress()
        if seen != count:
            raise DomainError("archive_corrupt", "Incomplete archive catalog", 503)
        _checkpoint(key, _ArchivePrefix(seen, last, frozenset(paths), complete=True))
        yield from paths

    def _discover_paths(self, source_id, limits, before_read, *, page=None, records=None):
        params = {"depth": limits.depth, "limit": limits.nodes + 1}
        if records is None:
            data = """
                SELECT ecs_data FROM logs.parsed_logs
                WHERE source_identity = :source AND ctid >= CAST(:lo AS tid) AND ctid < CAST(:hi AS tid)
            """
            params.update(source=source_id, lo=f"({page * _BLOCKS_PER_PAGE},0)", hi=f"({(page + 1) * _BLOCKS_PER_PAGE},0)")
        else:
            data = """
                SELECT a.ecs_data FROM jsonb_to_recordset(CAST(:payload AS jsonb))
                    AS a(id uuid, ecs_data jsonb)
                WHERE NOT EXISTS (SELECT 1 FROM logs.parsed_logs h WHERE h.id = a.id)
            """
            params["payload"] = json.dumps([{"id": r["id"], "ecs_data": r["ecs_data"]} for r in records])
        # Traverse one document at a time. Only distinct paths cross the driver.
        query = text(f"""
            WITH source_data AS ({data})
            SELECT path, max(bytes), max(nodes) FROM source_data
            CROSS JOIN LATERAL (
                WITH RECURSIVE walk(path, value) AS (
                    SELECT ARRAY[]::text[], ecs_data
                    UNION ALL
                    SELECT w.path || e.key, e.value FROM walk w
                    CROSS JOIN LATERAL jsonb_each(
                        CASE WHEN jsonb_typeof(w.value) = 'object' AND cardinality(w.path) <= :depth
                             THEN w.value ELSE '{{}}'::jsonb END) e
                )
                SELECT path, CASE WHEN cardinality(path) = 0 THEN octet_length(ecs_data::text) END AS bytes,
                       count(*) OVER () AS nodes FROM (SELECT path FROM walk LIMIT :limit) bounded
            ) discovered GROUP BY path LIMIT :paths
        """)
        before_read()
        paths = set()
        for path, size, nodes in self.session.execute(query, {**params, "paths": limits.paths + 2}):
            check_limit(size or 0, limits.json_bytes, "json_bytes")
            check_limit(nodes, limits.nodes, "nodes")
            check_limit(len(path), limits.depth, "depth")
            paths.add(tuple(path))
        check_limit(len(paths), limits.paths + 1, "paths")
        return frozenset(paths)
