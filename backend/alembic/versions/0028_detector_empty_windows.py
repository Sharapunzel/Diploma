"""Allow detectors to opt in to empty windows with incomplete collection."""

import sqlalchemy as sa

from alembic import op

revision = "0028_detector_empty_windows"
down_revision = "0027_auto_cleanup_setting"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("detectors", sa.Column(
        "allow_empty_incomplete", sa.Boolean(), nullable=False, server_default=sa.false()), schema="logs")
    op.execute("""CREATE FUNCTION logs.protect_detector_empty_window_setting() RETURNS trigger
        LANGUAGE plpgsql AS $$ BEGIN
          RAISE EXCEPTION 'immutable detector configuration' USING ERRCODE='23514';
        END $$""")
    op.execute("""CREATE TRIGGER protect_detector_empty_window_setting
        BEFORE UPDATE OF allow_empty_incomplete ON logs.detectors
        FOR EACH ROW WHEN (OLD.allow_empty_incomplete IS DISTINCT FROM NEW.allow_empty_incomplete)
        EXECUTE FUNCTION logs.protect_detector_empty_window_setting()""")


def downgrade():
    op.execute("LOCK TABLE logs.detectors IN ACCESS EXCLUSIVE MODE")
    op.execute("""DO $$ BEGIN
        IF EXISTS (SELECT 1 FROM logs.detectors WHERE allow_empty_incomplete) THEN
          RAISE EXCEPTION 'downgrade would discard incomplete empty window settings';
        END IF;
      END $$""")
    op.execute("DROP TRIGGER protect_detector_empty_window_setting ON logs.detectors")
    op.execute("DROP FUNCTION logs.protect_detector_empty_window_setting()")
    op.drop_column("detectors", "allow_empty_incomplete", schema="logs")
