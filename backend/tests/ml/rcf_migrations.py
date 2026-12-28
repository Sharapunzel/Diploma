"""Migration reversal is only exercised on the runner's disposable database."""

import os
import subprocess
import sys

from sqlalchemy import create_engine, text


def _ranges_and_schedules(connection):
    ranges = connection.execute(text("""
        SELECT id, detector_id, window_index, revision, kind, reason, data
        FROM logs.detector_outcomes WHERE working_point_id IS NULL ORDER BY id
    """)).all()
    schedules = connection.execute(text("""
        SELECT id, started, paused, next_index FROM logs.aggregate_schedules ORDER BY id
    """)).all()
    return ranges, schedules


def test_detector_upgrade_check_downgrade_upgrade():
    url = os.environ["TEST_DATABASE_URL"]
    assert "/diploma_test_review_" in url
    env = {**os.environ, "DATABASE_URL": url}
    env.pop("DATABASE_URL_FILE", None)
    subprocess.run([sys.executable,"-B","-m","alembic","upgrade","head"],env=env,check=True)
    engine = create_engine(url)
    try:
        with engine.connect() as connection:
            head = connection.scalar(text("SELECT version_num FROM alembic_version"))
            replay = connection.scalar(text("SELECT EXISTS(SELECT FROM logs.detector_replay)"))
            assert head
            ranges, schedules = _ranges_and_schedules(connection)
            before = connection.execute(text("SELECT id,checkpoint,active_attempt_id,consumed_index,execution_state,execution_generation,last_consumed_projection,last_evaluated_projection FROM logs.detectors ORDER BY id")).all()
            counts = connection.execute(text("SELECT (SELECT count(*) FROM logs.detector_warmups),(SELECT count(*) FROM logs.detector_outcomes),(SELECT count(*) FROM logs.findings)")).one()
            aggregates = connection.scalar(text("SELECT count(*) FROM logs.aggregates"))
            entity_detector_blocker = connection.scalar(text("""SELECT
                EXISTS (SELECT 1 FROM logs.detectors WHERE kind = 'entity' OR history_k IS NOT NULL
                    OR include_time_of_day OR time_encoding_version IS NOT NULL
                    OR consumed_entity_key IS NOT NULL)
                OR EXISTS (SELECT 1 FROM logs.detector_entity_states)
                OR EXISTS (SELECT 1 FROM logs.detector_outcomes WHERE entity_point_id IS NOT NULL)
                OR EXISTS (SELECT 1 FROM logs.findings WHERE entity_point_id IS NOT NULL)"""))
            settings_blocker = connection.scalar(text("""SELECT CASE
                WHEN EXISTS (SELECT 1 FROM logs.detectors WHERE NOT include_empty_windows OR allow_warmup_gaps)
                    THEN 'downgrade would discard empty window or sparse warmup settings'
                WHEN EXISTS (SELECT 1 FROM logs.detectors WHERE allow_empty_incomplete)
                    THEN 'downgrade would discard incomplete empty window settings'
                WHEN EXISTS (SELECT 1 FROM logs.aggregate_retention_state WHERE NOT enabled)
                    THEN 'downgrade would discard disabled automatic cleanup settings'
                END"""))
            task_43_history = connection.scalar(text("""SELECT
                EXISTS (SELECT 1 FROM logs.findings f WHERE NOT EXISTS
                    (SELECT 1 FROM logs.detectors d WHERE d.id=f.detector_id))
                OR EXISTS (SELECT 1 FROM logs.detector_outcomes WHERE working_point_id IS NULL)
                OR EXISTS (SELECT 1 FROM logs.detectors WHERE evaluation_mode <> 'legacy')
                OR EXISTS (SELECT 1 FROM logs.deleted_detector_create_keys)"""))
            retention = connection.execute(text("SELECT aggregate_id,policy_version,status,history_revision,auto_cleared_total,pending_closure_id,pending_phase,pending_cursor,last_cleared_at FROM logs.aggregate_retention_state ORDER BY aggregate_id")).all()
            assert len(retention) == aggregates
        # Alembic visits 0054 and 0053 before the entity detector guard in 0050.
        if replay:
            reason = "Materialize and verify detector rollback"
        elif any(row.reason == "empty_history_tail" for row in ranges):
            reason = "confirmed empty detector history ranges exist"
        elif any(not row.started for row in schedules):
            reason = "unstarted aggregate schedules"
        elif entity_detector_blocker:
            reason = "entity_detector_downgrade_requires_empty_history"
        elif settings_blocker:
            reason = settings_blocker
        elif task_43_history:
            reason = "downgrade would discard detector history, skipped ranges or preserved findings"
        else:
            reason = "explicit data-preserving migration" if aggregates else None
        if reason:
            refused=subprocess.run([sys.executable,"-B","-m","alembic","downgrade","0018_detector_core"],env=env,capture_output=True,text=True,check=False)
            assert refused.returncode != 0 and reason in refused.stderr
            if reason in ("confirmed empty detector history ranges exist", "unstarted aggregate schedules"):
                assert "RaiseException" in refused.stderr
        else:
            for command in (["downgrade","0017_capture_writer_guard"],["upgrade","head"]):
                subprocess.run([sys.executable,"-B","-m","alembic",*command],env=env,check=True)
        with engine.connect() as connection:
            assert _ranges_and_schedules(connection) == (ranges, schedules)
            assert connection.execute(text("SELECT id,checkpoint,active_attempt_id,consumed_index,execution_state,execution_generation,last_consumed_projection,last_evaluated_projection FROM logs.detectors ORDER BY id")).all()==before
            assert connection.execute(text("SELECT (SELECT count(*) FROM logs.detector_warmups),(SELECT count(*) FROM logs.detector_outcomes),(SELECT count(*) FROM logs.findings)")).one()==counts
            assert connection.execute(text("SELECT aggregate_id,policy_version,status,history_revision,auto_cleared_total,pending_closure_id,pending_phase,pending_cursor,last_cleared_at FROM logs.aggregate_retention_state ORDER BY aggregate_id")).all()==retention
            assert connection.scalar(text("SELECT count(*) FROM pg_statistic_ext WHERE stxnamespace='logs'::regnamespace AND stxname='st_outcome_retention_compacted'")) == 1
            assert connection.scalar(text("SELECT version_num FROM alembic_version")) == head
    finally:
        engine.dispose()
    subprocess.run([sys.executable,"-B","-m","alembic","check"],env=env,check=True)
