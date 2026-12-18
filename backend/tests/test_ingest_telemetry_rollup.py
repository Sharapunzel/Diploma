"""Hourly telemetry must keep its last measurement when minute rows expire."""

from datetime import UTC, datetime, timedelta

import pytest
from test_managed_agent_fix52 import _bound_source

from app.models import SourceTelemetryMinute
from app.repositories.sqlalchemy.telemetry import SqlAlchemyTelemetryRepository
from app.services.implementations.ingest_telemetry import IngestTelemetryReadService


def _measurement(stamp, pending, storage):
    return {
        "measured_at": stamp.isoformat(),
        "pending": {"state": "known", "value": pending, "observed_at": stamp.isoformat()},
        "storage": {"state": "known", "value": storage, "observed_at": stamp.isoformat()},
    }


@pytest.mark.parametrize("state", ["known", "unknown"])
def test_hour_retains_last_measurement_after_pruning_and_late_results(
    isolated_migration_database, state,
):
    _, database = isolated_migration_database
    hour = datetime(2026, 12, 1, 10, tzinfo=UTC)
    first = hour + timedelta(minutes=10)
    with database.session_factory() as session:
        _, _, _, _, source, _ = _bound_source(session)
        source_id = source.id
        repository = SqlAlchemyTelemetryRepository(session)
        reader = IngestTelemetryReadService(repository)

        def rollup(bucket):
            session.flush()
            repository.rollup_hour(source_id, bucket)
            session.commit()
            session.expire_all()
            series = reader.series(source_id, "hour", bucket, bucket + timedelta(hours=1), None, 1)
            point, = series["points"]
            return point

        sample = _measurement(first, 2, {
            "unique_available_events": 1, "hot_copies": 0, "archived_copies": 1,
            "released_hot_copies": 1, "unarchived_events": 0,
        })
        if state == "unknown":
            sample["pending"] = {
                "state": "unknown", "value": None, "reason": "system_position_unavailable",
            }
            sample["storage"] = {
                "state": "unknown", "value": None, "reason": "result_baseline_incomplete",
            }
        repository.save_minute(source_id, first, {**sample, "delta": {"complete": 1}})
        initial = rollup(hour)
        assert initial["processed"]["complete"] == 1
        assert initial["pending_end"] == sample["pending"]
        assert initial["storage_end"] == sample["storage"]

        repository.prune(source_id, hour + timedelta(days=7, minutes=15))
        session.commit()
        assert session.get(SourceTelemetryMinute, (source_id, first)) is None
        repository.add_minute_results(source_id, hour + timedelta(minutes=30), {"complete": 1}, {})
        late = rollup(hour)
        assert late["processed"] == {"complete": 2, "partial": 0, "failed": 0}
        assert late["late_processed"] == {"complete": 1}
        assert late["observed_minutes"] == 1 and late["missing_minutes"] == 59
        assert late["pending_max"] == initial["pending_max"]
        assert late["measured_at"] == first.isoformat()
        assert (late["pending_end"], late["storage_end"]) == (sample["pending"], sample["storage"])
        assert rollup(hour) == late

        newer = hour + timedelta(minutes=40)
        fresh = _measurement(newer, 0, {
            "unique_available_events": 2, "hot_copies": 1, "archived_copies": 1,
            "released_hot_copies": 1, "unarchived_events": 1,
        })
        repository.save_minute(source_id, newer, fresh)
        current = rollup(hour)
        assert current["measured_at"] == newer.isoformat()
        assert current["pending_end"] == fresh["pending"]
        assert current["storage_end"] == fresh["storage"]
        assert current["processed"] == late["processed"]
        assert rollup(hour) == current

        # A separate hour with only result timestamps has no measured end.
        following = hour + timedelta(hours=1)
        repository.add_minute_results(source_id, following, {"partial": 1}, {})
        unmeasured = rollup(following)
        assert unmeasured["measured_at"] is None
        assert unmeasured["pending_end"] == unmeasured["storage_end"] == {
            "state": "unknown", "value": None, "reason": "measurement_missing",
        }
        assert rollup(following) == unmeasured
