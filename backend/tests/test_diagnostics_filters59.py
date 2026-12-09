"""Source-bound processing error search keeps count and page in one scope."""

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy.dialects import postgresql

from app.api.v1.endpoints.diagnostics import processing_errors
from app.core.errors import DomainError
from app.models import ProcessedKafkaRecord, ProcessingError
from app.repositories.sqlalchemy.diagnostics import SqlAlchemyDiagnosticsRepository
from app.services.implementations.diagnostics import DiagnosticsServiceImpl


class _Rows:
    def all(self):
        return []


class _Session:
    def __init__(self):
        self.statements = []

    def scalar(self, statement):
        self.statements.append(statement)
        return 0

    def scalars(self, statement):
        self.statements.append(statement)
        return _Rows()


def test_error_search_filters_total_and_items_by_exact_source_and_reason():
    source_id = uuid4()
    session = _Session()
    repository = SqlAlchemyDiagnosticsRepository(session)

    assert repository.errors(source_id, "normalization", "conversion_failed", "bad%_", None,
                             None, 20, 0) == ([], 0)
    assert len(session.statements) == 2
    for statement in session.statements:
        compiled = statement.compile(dialect=postgresql.dialect())
        sql = str(compiled)
        assert "source_identity" in sql and "jsonb_path_exists(" in sql
        assert "stage =" in sql and "ILIKE" in sql
        assert source_id in compiled.params.values()
        assert "conversion_failed" in compiled.params.values()
        assert "%bad\\%\\_%" in compiled.params.values()


def test_error_reason_matches_any_diagnostic_once_in_count_and_pages(isolated_migration_database):
    _url, database = isolated_migration_database
    source_id, other_source = uuid4(), uuid4()
    now = datetime.now(UTC)
    with database.session_factory() as session:
        for offset, (source, codes) in enumerate([
            (source_id, ["optional_mapping_missing", "conversion_failed", "conversion_failed"]),
            (source_id, ["required_mapping_missing", "optional_mapping_missing"]),
            (source_id, ["optional_mapping_missing"]),
            (other_source, ["optional_mapping_missing", "conversion_failed"]),
        ]):
            record = ProcessedKafkaRecord(
                connection_identity=uuid4(), kafka_topic="diagnostic-test",
                kafka_partition=0, kafka_offset=offset, result_status="failed",
                backend_received_at=now, backend_processed_at=now,
            )
            session.add(record)
            session.flush()
            session.add(ProcessingError(
                processed_record_id=record.id, source_identity=source,
                connection_name="test-connection", source_name="test-source",
                normalizer_name="test-rule", normalizer_version=1,
                kafka_topic="diagnostic-test", kafka_partition=0, kafka_offset=offset,
                raw_payload=b"synthetic", stage="normalization",
                diagnostics=[{"code": code} for code in codes],
                backend_received_at=now, backend_processed_at=now + timedelta(seconds=offset),
            ))
        session.commit()
        repository = SqlAlchemyDiagnosticsRepository(session)
        first, total = repository.errors(source_id, "normalization", "conversion_failed", "", None,
                                         None, 1, 0)
        assert total == 1 and len(first) == 1
        assert first[0].diagnostics[1]["code"] == "conversion_failed"
        page = processing_errors(source_id=source_id, stage="normalization",
                                 reason="conversion_failed", q="", start=None, end=None,
                                 limit=1, offset=0, _=None,
                                 service=DiagnosticsServiceImpl(repository, None))
        assert page.total == 1 and len(page.items) == 1
        second, total = repository.errors(source_id, "normalization", "conversion_failed", "", None,
                                          None, 1, 1)
        assert total == 1 and second == []
        period, total = repository.errors(source_id, "normalization", "conversion_failed", "",
                                          now + timedelta(seconds=1), None, 20, 0)
        assert total == 0 and period == []
        searched, total = repository.errors(source_id, "normalization", "conversion_failed",
                                            "optional_mapping_missing", None, None, 20, 0)
        assert total == 1 and len(searched) == 1
        required, total = repository.errors(source_id, None, "required_mapping_missing", "", None,
                                            None, 20, 0)
        assert total == 1 and len(required) == 1
        empty, total = repository.errors(source_id, None, "no_variant_matched", "", None,
                                         None, 20, 0)
        assert total == 0 and empty == []
        outside, total = repository.errors(other_source, None, "conversion_failed", "", None,
                                           None, 20, 0)
        assert total == 1 and len(outside) == 1


def test_search_without_source_is_rejected():
    with pytest.raises(DomainError) as error:
        processing_errors(source_id=None, stage=None, reason=None, q="problem", start=None,
                          end=None, limit=20, offset=0, _=None, service=None)
    assert error.value.code == "source_required"
