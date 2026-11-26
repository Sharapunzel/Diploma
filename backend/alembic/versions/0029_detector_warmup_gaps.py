"""Persist empty-window admission and optional sparse warmup."""

import sqlalchemy as sa

from alembic import op

revision = "0029_detector_warmup_gaps"
down_revision = "0028_detector_empty_windows"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("detectors", sa.Column("include_empty_windows", sa.Boolean(),
        nullable=False, server_default=sa.true()), schema="logs")
    op.alter_column("detectors", "include_empty_windows", server_default=sa.false(), schema="logs")
    op.add_column("detectors", sa.Column("allow_warmup_gaps", sa.Boolean(),
        nullable=False, server_default=sa.false()), schema="logs")
    for field in ("include_empty_windows", "allow_warmup_gaps"):
        op.execute(f"""CREATE TRIGGER protect_detector_{field}
            BEFORE UPDATE OF {field} ON logs.detectors
            FOR EACH ROW WHEN (OLD.{field} IS DISTINCT FROM NEW.{field})
            EXECUTE FUNCTION logs.protect_detector_empty_window_setting()""")


def downgrade():
    op.execute("LOCK TABLE logs.detectors IN ACCESS EXCLUSIVE MODE")
    op.execute("""DO $$ BEGIN
        IF EXISTS (SELECT 1 FROM logs.detectors WHERE NOT include_empty_windows OR allow_warmup_gaps) THEN
          RAISE EXCEPTION 'downgrade would discard empty window or sparse warmup settings';
        END IF;
      END $$""")
    for field in ("allow_warmup_gaps", "include_empty_windows"):
        op.execute(f"DROP TRIGGER protect_detector_{field} ON logs.detectors")
        op.drop_column("detectors", field, schema="logs")
