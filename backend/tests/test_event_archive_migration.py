"""Downgrade must not strand an archive-only event without its catalog."""

import os
import subprocess
import sys
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session

from app.adapters.event_archive_files import ArchiveFileStore
from app.models import (
    EventArchiveEvent,
    EventArchiveFrame,
    EventArchivePart,
    KafkaConnection,
    ParsedLog,
    Source,
)
from app.repositories.sqlalchemy.events import SqlAlchemyEventQueryRepository


@pytest.fixture
def migration_database():
    base = make_url(os.environ["TEST_DATABASE_URL"])
    name = f"diploma_test_archive_{uuid4().hex[:12]}"
    admin = create_engine(base.set(database="postgres"), isolation_level="AUTOCOMMIT")
    with admin.connect() as connection:
        connection.execute(text(f'CREATE DATABASE "{name}"'))
    engine = create_engine(base.set(database=name))
    try:
        yield engine.url.render_as_string(hide_password=False), engine
    finally:
        engine.dispose()
        with admin.connect() as connection:
            connection.execute(text(f'DROP DATABASE "{name}" WITH (FORCE)'))
        admin.dispose()


def _alembic(database_url: str, action: str, target: str):
    env = {**os.environ, "DATABASE_URL": database_url}
    env.pop("DATABASE_URL_FILE", None)
    return subprocess.run([sys.executable, "-B", "-m", "alembic", action, target],
                          check=False, capture_output=True, text=True, env=env)


def test_empty_cycle_then_archive_only_downgrade_refuses_without_data_loss(
        migration_database, tmp_path):
    database_url, engine = migration_database
    assert _alembic(database_url, "upgrade", "head").returncode == 0
    assert _alembic(database_url, "downgrade", "-1").returncode == 0
    assert _alembic(database_url, "upgrade", "head").returncode == 0

    root = tmp_path / "archive"
    root.mkdir()
    files = ArchiveFileStore(root)
    source_id, event_id, part_id = uuid4(), uuid4(), uuid4()
    stamp = datetime(2026, 2, 11, tzinfo=UTC)
    prepared = files.prepare(part_id, source_id, stamp.date(), [{
        "id": str(event_id), "source_identity": str(source_id),
        "event_time": stamp.isoformat(), "created_at": stamp.isoformat(),
        "raw": "archive-only migration sentinel",
    }])
    with Session(engine) as session, session.begin():
        session.add(EventArchivePart(
            id=part_id, source_identity=source_id, event_day=stamp.date(),
            relative_path=prepared.relative_path, format_version=1,
            event_count=1, min_event_time=stamp, max_event_time=stamp,
            uncompressed_bytes=prepared.uncompressed_bytes, file_bytes=prepared.file_bytes,
            index_bytes=44 + 20, file_sha256=prepared.file_sha256, sealed_at=stamp,
        ))
        session.flush()
        frame = prepared.frames[0]
        session.add(EventArchiveFrame(
            part_id=part_id, ordinal=frame.ordinal, file_offset=frame.file_offset,
            compressed_bytes=frame.compressed_bytes,
            uncompressed_bytes=frame.uncompressed_bytes, event_count=frame.event_count,
            raw_sha256=frame.raw_sha256, min_event_time=stamp, max_event_time=stamp,
        ))
        session.flush()
        session.add(EventArchiveEvent(
            event_id=event_id, source_identity=source_id, part_id=part_id,
            frame_ordinal=frame.ordinal, event_time=stamp, created_at=stamp,
            serialized_bytes=prepared.locators[0][-1],
        ))

    with engine.connect() as connection:
        revision_before = connection.scalar(text("SELECT version_num FROM alembic_version"))
    rejected = _alembic(database_url, "downgrade", "0030_detector_activity_index")
    assert rejected.returncode != 0
    assert "event_archive_downgrade_requires_empty_catalog" in rejected.stderr
    with engine.connect() as connection:
        assert connection.scalar(text("SELECT version_num FROM alembic_version")) == revision_before
        assert connection.scalar(text("SELECT count(*) FROM logs.event_archive_events")) == 1
    path = files.resolve_relative(prepared.relative_path)
    assert path.exists()
    assert files.read_frame(prepared.relative_path, part_id, frame,
                            prepared.file_bytes, 64)[0]["raw"] == "archive-only migration sentinel"


def test_downgrade_refuses_orphan_hot_source_identity(migration_database):
    database_url, engine = migration_database
    assert _alembic(database_url, "upgrade", "head").returncode == 0
    source_id, connection_id, event_id = uuid4(), uuid4(), uuid4()
    stamp = datetime.now(UTC)
    with Session(engine) as session, session.begin():
        session.add(KafkaConnection(id=connection_id, name=str(connection_id),
                                    bootstrap_servers=["kafka:9092"],
                                    cluster_identity=str(connection_id)))
        session.flush()
        session.add(Source(id=source_id, connection_id=connection_id, name="Removed source",
                           topic_name=str(source_id), is_enabled=True))
        session.flush()
        session.add(ParsedLog(
            id=event_id, source_id=source_id, connection_id=connection_id,
            normalizer_version=1, normalizer_name="archive-test", source_name="Removed source",
            connection_name="archive-test", kafka_topic=str(source_id), kafka_partition=0,
            kafka_offset=1, deduplication_key=str(event_id), fluent_bit_collected_at=stamp,
            backend_received_at=stamp, backend_processed_at=stamp, raw="orphan hot sentinel",
            ecs_data={"@timestamp": stamp.isoformat()},
        ))
    with Session(engine) as session, session.begin():
        session.delete(session.get(Source, source_id))
    with engine.connect() as connection:
        assert connection.execute(text("""
            SELECT source_id, source_identity FROM logs.parsed_logs WHERE id=:event_id
        """), {"event_id": event_id}).one() == (None, source_id)

    with engine.connect() as connection:
        revision_before = connection.scalar(text("SELECT version_num FROM alembic_version"))
    rejected = _alembic(database_url, "downgrade", "0030_detector_activity_index")
    assert rejected.returncode != 0
    assert "event_archive_downgrade_requires_empty_catalog" in rejected.stderr
    with engine.connect() as connection:
        assert connection.scalar(text("SELECT version_num FROM alembic_version")) == revision_before
        assert connection.scalar(text("SELECT count(*) FROM logs.event_archive_parts")) == 0
    with Session(engine) as session:
        repository = SqlAlchemyEventQueryRepository(session)
        assert repository.source_type(source_id) == ("kafka", False)
        assert repository.get(source_id, event_id).raw == "orphan hot sentinel"
