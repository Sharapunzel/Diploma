"""Event-time ties across hot and archived UUIDs in the same snapshot."""

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, update
from test_event_archive_db import context, copy_all, migrated, services

from app.aggregation.event_time import EventTimeBudgetError, OperationBudget
from app.core.errors import DomainError
from app.models import EventArchiveEvent, ParsedLog, ProcessedKafkaRecord
from app.repositories.sqlalchemy.aggregates import SqlAlchemyAggregateRepository
from app.schemas.events import EventSearchRequest

__all__ = ["context", "migrated"]


def insert_events(context, first, last, stamp):
    database, source, connection, _ = context
    now = datetime.now(UTC)
    with database.session_factory.begin() as session:
        for i in range(first, last + 1):
            common = {"connection_id": connection, "source_id": source, "kafka_topic": str(source),
                          "kafka_partition": i % 3, "kafka_offset": i // 3,
                          "backend_received_at": now, "backend_processed_at": now}
            session.add(ProcessedKafkaRecord(id=UUID(int=i), connection_identity=connection,
                kafka_topic_identity="mixed", result_status="complete", **common))
        session.flush()
        for i in range(first, last + 1):
            session.add(ParsedLog(id=UUID(int=i), processed_record_id=UUID(int=i),
                normalizer_version=1, normalizer_name="synthetic", source_name="mixed",
                connection_name="synthetic", kafka_topic=str(source), connection_id=connection,
                source_id=source, kafka_partition=i % 3, kafka_offset=i // 3,
                deduplication_key=str(i), fluent_bit_collected_at=now, backend_received_at=now,
                backend_processed_at=now, raw="test", created_at=now, normalization_diagnostics=[],
                ecs_data={"@timestamp": stamp.isoformat(), "network": {"bytes": i}}))


def check_pages(events, source, reads, sort, filters, expected):
    cursor, ids, pages = None, [], []
    for offset in range(0, len(expected), 100):
        reads.clear()
        result = events.search(source, EventSearchRequest(
            filters=filters, cursor=cursor, limit=100, sort=sort))
        page = [events.ids.decode(item.id).int for item in result.items]
        assert page == expected[offset:offset + 100]
        ids.extend(page)
        cursor = result.next_cursor
        assert result.has_more == bool(cursor) == (offset + 100 < len(expected))
        assert len(reads) == len(set(reads))
        pages.append(len(reads))
    assert cursor is None and ids == expected
    return pages


def check_certified_pages(session, source, monkeypatch):
    from app.aggregate_composition import build_aggregate_service
    from app.ecs import PackagedEcsCatalog
    from app.services.implementations.delivery_history import refresh_history

    session.rollback()
    api = build_aggregate_service(session, PackagedEcsCatalog.load())
    repo = api.repository
    budget = OperationBudget(10)
    assert refresh_history(repo, api.uow, source, budget)
    with api.uow.read_snapshot():
        reference = repo.now()
        assert repo._uniform_provenance(source, reference, budget).generation == "mixed"
        for after in (None, UUID(int=500)):
            actual = repo.scan_page(source, after, reference, budget)
            with monkeypatch.context() as patch:
                patch.setattr(repo, "_certified", lambda *_: None)
                assert actual == repo.scan_page(source, after, reference, budget)


def test_equal_timestamp_overlap(context, monkeypatch, capsys):
    _, source, _, _ = context
    stamp = datetime(2020, 1, 1, tzinfo=UTC)
    insert_events(context, 1, 512, stamp)
    session, archive, events, deletion = services(context, allow_release=True)
    with session:
        assert copy_all(archive, source) == 512
        reads = []
        original = archive.files.read_frame

        def observe(*args, **kwargs):
            reads.append((args[1], args[2].ordinal))
            return original(*args, **kwargs)

        monkeypatch.setattr(archive.files, "read_frame", observe)
        boundary = datetime.now(UTC)
        list(archive.aggregate_pages(source, stamp, stamp + timedelta(seconds=300),
                                     snapshot_boundary=boundary))
        covered = len(reads)
        assert archive.release_hot(source, 256) == 256
        insert_events(context, 513, 800, stamp)
        assert sorted(x.int for x in session.scalars(select(ParsedLog.id).where(
            ParsedLog.source_identity == source))) == list(range(257, 801))
        repo = SqlAlchemyAggregateRepository(session, archive)
        reference = repo.now()
        first = repo.scan_page(source, None, reference, OperationBudget(1))
        second = repo.scan_page(source, first[-1]["event_id"], reference, OperationBudget(1))
        assert len(first) == 500
        assert [r["event_id"].int for r in first + second] == list(range(1, 801))
        assert all(r["reason"] is None for r in first + second)
        check_certified_pages(session, source, monkeypatch)
        with pytest.raises(EventTimeBudgetError, match="total_memory"):
            repo.event_cohorts(source, stamp, stamp + timedelta(seconds=1), reference,
                               OperationBudget(5), 1)
        counts = {}
        for sort in ("desc", "asc"):
            for filtered in (False, True):
                filters = [{"field": "network.bytes", "operator": "gt", "value": 0}] if filtered else []
                expected = sorted(range(1, 801), reverse=sort == "desc")
                counts[sort, filtered] = check_pages(events, source, reads, sort, filters, expected)
        with capsys.disabled():
            print("overlap reads", covered, counts, flush=True)
        assert covered == 0
        for (sort, _), pages in counts.items():
            assert [bool(n) for n in pages] == sorted([True] * 3 + [False] * 5, reverse=sort == "asc")
        # Drop matches at both ends, including the first 100 hot UUIDs in desc.
        subset = [{"field": "network.bytes", "operator": "gte", "value": 201},
                  {"field": "network.bytes", "operator": "lte", "value": 700}]
        for sort in ("desc", "asc"):
            expected = sorted(range(201, 701), reverse=sort == "desc")
            pages = check_pages(events, source, reads, sort, subset, expected)
            assert [bool(n) for n in pages] == sorted([True] + [False] * 4, reverse=sort == "asc")
        # Exactly 100 hot matches and one archive-only match behind them.
        filters = [{"field": "network.bytes", "operator": "gte", "value": 256},
                   {"field": "network.bytes", "operator": "lte", "value": 356}]
        first = events.search(source, EventSearchRequest(filters=filters, limit=100, sort="desc"))
        assert [events.ids.decode(item.id).int for item in first.items] == list(range(356, 256, -1))
        assert first.has_more and first.next_cursor
        second = events.search(source, EventSearchRequest(
            filters=filters, limit=100, sort="desc", cursor=first.next_cursor))
        assert [events.ids.decode(item.id).int for item in second.items] == [256]
        assert not second.has_more and second.next_cursor is None
        session.execute(update(EventArchiveEvent).where(
            EventArchiveEvent.event_id == UUID(int=1)).values(backend_processed_at=None))
        with pytest.raises(DomainError) as failure:
            repo.scan_page(source, None, reference, OperationBudget(1))
        assert failure.value.code == "archive_index_incomplete"
        session.rollback()
        assert copy_all(archive, source) == 800
        assert [archive.release_hot(source, 256) for _ in range(3)] == [256, 256, 32]
        check_certified_pages(session, source, monkeypatch)
        continued = events.search(source, EventSearchRequest(
            filters=filters, limit=100, sort="desc", cursor=first.next_cursor))
        assert [events.ids.decode(item.id).int for item in continued.items] == [256]
        cursors = []
        for sort in ("desc", "asc"):
            for selection, values in (([], range(1, 801)), (subset, range(201, 701))):
                expected = sorted(values, reverse=sort == "desc")
                assert all(check_pages(events, source, reads, sort, selection, expected))
                request = EventSearchRequest(filters=selection, limit=100, sort=sort)
                cursors.append(request.model_copy(update={"cursor": events.search(source, request).next_cursor}))
        preview = deletion.preview(source, stamp, stamp + timedelta(seconds=1))
        assert deletion.confirm(uuid4(), "overlap-delete", preview).status == "completed"
        with pytest.raises(DomainError) as stale:
            events.search(source, EventSearchRequest(
                filters=filters, limit=100, sort="desc", cursor=first.next_cursor))
        assert stale.value.code == "archive_cursor_stale"
        for request in cursors:
            with pytest.raises(DomainError) as stale:
                events.search(source, request)
            assert stale.value.code == "archive_cursor_stale"
            result = events.search(source, request.model_copy(update={"cursor": None}))
            assert not result.items and not result.has_more and result.next_cursor is None
