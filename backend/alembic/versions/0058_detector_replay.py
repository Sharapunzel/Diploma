"""Adopt the exact last committed forest, including mid-window entity cursors."""

import hashlib
import json

import sqlalchemy as sa

from alembic import op

revision = "0058_detector_replay"
down_revision = "0057_history_versions"
branch_labels = None
depends_on = None


def upgrade():
    conn = op.get_bind()
    conn.execute(sa.text("LOCK TABLE logs.detectors IN SHARE ROW EXCLUSIVE MODE"))
    # A small derivative of the compatible full copy. Only a statement
    # assigning that copy (or the derivative itself) needs to decompress it.
    op.add_column("detectors", sa.Column("checkpoint_header", sa.dialects.postgresql.JSONB), schema="logs")
    op.execute("""CREATE FUNCTION logs.project_checkpoint_header() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            NEW.checkpoint_header := CASE WHEN jsonb_typeof(NEW.checkpoint)='object' THEN
                jsonb_build_object('checksum', NEW.checkpoint->>'sha256',
                    'runtime', NEW.checkpoint#>'{body,runtime}', 'affine', NEW.checkpoint#>'{body,affine}')
                ELSE NULL END;
            RETURN NEW;
        END $$""")
    op.execute("""CREATE TRIGGER project_checkpoint_header
        BEFORE INSERT OR UPDATE OF checkpoint, checkpoint_header ON logs.detectors
        FOR EACH ROW EXECUTE FUNCTION logs.project_checkpoint_header()""")
    # Legacy rows acquire the projection on their first real revision.
    # Updating them here would invent a revision just to backfill a cache.
    op.execute("""CREATE TRIGGER adopt_checkpoint_header
        BEFORE UPDATE OF revision ON logs.detectors FOR EACH ROW
        WHEN (OLD.checkpoint_header IS NULL AND OLD.checkpoint IS NOT NULL)
        EXECUTE FUNCTION logs.project_checkpoint_header()""")
    ids = conn.scalars(sa.text("""SELECT id FROM logs.detectors
        WHERE checkpoint IS NOT NULL AND checkpoint <> 'null'::jsonb ORDER BY id""")).all()
    for identity in ids:
        row = conn.execute(sa.text("""SELECT revision, consumed_index, consumed_entity_key,
            evaluated_index, evaluation_start_index, config_hash, feature_keys, rule_hash,
            checkpoint->>'sha256' AS checksum, checkpoint->'body'->'runtime' AS runtime
            FROM logs.detectors WHERE id=:id"""),
            {"id": identity}).one()
        if not row.checksum or not row.runtime or row.evaluation_start_index is None:
            # Preserve opaque legacy data verbatim. It cannot authorize
            # execution and must never be treated as a valid replay base.
            continue
        cursor = {"index": row.consumed_index, "entity": row.consumed_entity_key,
                  "evaluated": row.evaluated_index, "start": row.evaluation_start_index,
                  "config": row.config_hash, "keys": row.feature_keys, "rule": row.rule_hash,
                  "checkpoint": row.checksum, "link": None}
        data = json.dumps([1, str(identity), 0, 0, row.revision, 0, cursor],
                          separators=(",", ":"), sort_keys=True).encode()
        values = {"id": identity, "cursor": json.dumps(cursor), "checksum": hashlib.sha256(data).hexdigest()}
        conn.execute(sa.text("""INSERT INTO logs.detector_full_states
            (detector_id, sequence, revision, evaluations, position, checkpoint, checksum)
            SELECT id, 0, revision, 0, CAST(:cursor AS jsonb), checkpoint, :checksum
            FROM logs.detectors WHERE id=:id"""), values)
        conn.execute(sa.text("""INSERT INTO logs.detector_replay
            (detector_id, sequence, snapshot_sequence, revision, evaluations, position, checksum)
            SELECT id, 0, 0, revision, 0, CAST(:cursor AS jsonb), :checksum
            FROM logs.detectors WHERE id=:id"""), values)


def downgrade():
    conn = op.get_bind()
    conn.execute(sa.text("""LOCK TABLE logs.detectors, logs.detector_replay,
        logs.detector_full_states, logs.detector_transitions IN SHARE ROW EXCLUSIVE MODE"""))
    if conn.scalar(sa.text("""
        SELECT EXISTS(
            SELECT FROM logs.detectors d
            LEFT JOIN logs.detector_replay h ON d.id=h.detector_id
            LEFT JOIN logs.detector_full_states f ON f.detector_id=d.id AND f.sequence=h.sequence
            WHERE (h.detector_id IS NOT NULL OR d.checkpoint->'body'->'runtime' IS NOT NULL
                   OR EXISTS (SELECT FROM logs.detector_transitions t WHERE t.detector_id=d.id)
                   OR EXISTS (SELECT FROM logs.detector_full_states s WHERE s.detector_id=d.id))
              AND (h.detector_id IS NULL OR f.detector_id IS NULL
                   OR h.snapshot_sequence<>h.sequence OR h.revision<>d.revision
                   OR h.position->>'rollback' IS DISTINCT FROM 'true'
                   OR h.position->>'index' IS DISTINCT FROM d.consumed_index::text
                   OR h.position->>'entity' IS DISTINCT FROM d.consumed_entity_key
                   OR h.position->>'evaluated' IS DISTINCT FROM d.evaluated_index::text
                   OR h.position->>'checkpoint' IS DISTINCT FROM d.checkpoint->>'sha256'
                   OR f.position<>h.position OR f.revision<>h.revision OR f.checksum<>h.checksum
                   OR f.checkpoint IS DISTINCT FROM d.checkpoint))
    """)):
        raise RuntimeError("Materialize and verify detector rollback before dropping replay data")
    conn.execute(sa.text("DELETE FROM logs.detector_transitions"))
    conn.execute(sa.text("DELETE FROM logs.detector_full_states"))
    conn.execute(sa.text("DELETE FROM logs.detector_replay"))
    op.execute("DROP TRIGGER adopt_checkpoint_header ON logs.detectors")
    op.execute("DROP TRIGGER project_checkpoint_header ON logs.detectors")
    op.execute("DROP FUNCTION logs.project_checkpoint_header()")
    op.drop_column("detectors", "checkpoint_header", schema="logs")
