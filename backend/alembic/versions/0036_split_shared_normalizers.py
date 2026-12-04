"""Split active shared normalizers before enforcing one current source per rule."""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg

from alembic import op

revision = "0036_split_shared_normalizers"
down_revision = "0035_managed_secret_rotation"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "normalizer_split_history",
        sa.Column("source_id", pg.UUID(as_uuid=True), primary_key=True),
        sa.Column("original_normalizer_id", pg.UUID(as_uuid=True), nullable=False),
        sa.Column("cloned_normalizer_id", pg.UUID(as_uuid=True), nullable=False, unique=True),
        sa.Column("rule_at_split", pg.JSONB(), nullable=False),
        sa.Column("version_at_split", sa.Integer(), nullable=False),
        schema="app",
    )
    connection = op.get_bind()
    # Concurrent consumers/readers wait for the migration transaction. A
    # post-migration record sees exactly the copied rule and version.
    connection.execute(sa.text("LOCK TABLE app.sources, app.normalizers IN SHARE ROW EXCLUSIVE MODE"))
    groups = connection.execute(sa.text("""
        SELECT normalizer_id, array_agg(id ORDER BY created_at, id) AS source_ids
        FROM app.sources
        WHERE normalizer_id IS NOT NULL AND is_archived = false
        GROUP BY normalizer_id HAVING count(*) > 1
    """)).all()
    for normalizer_id, source_ids in groups:
        original = connection.execute(sa.text("""
            SELECT name, description, rule, version, created_by_user_id,
                   updated_by_user_id, created_at, updated_at
            FROM app.normalizers WHERE id=:id
        """), {"id": normalizer_id}).one()
        for source_id in source_ids[1:]:
            clone_id = connection.execute(sa.text("SELECT gen_random_uuid() ")).scalar_one()
            base_name = f"{original.name[:120]} [source {source_id}]"
            clone_name = base_name
            suffix = 1
            while connection.execute(sa.text(
                    "SELECT EXISTS (SELECT 1 FROM app.normalizers WHERE name=:name)"),
                    {"name": clone_name}).scalar_one():
                clone_name = f"{base_name} ~{suffix}"
                suffix += 1
            connection.execute(sa.text("""
                INSERT INTO app.normalizers
                (id, name, description, rule, version, created_by_user_id,
                 updated_by_user_id, created_at, updated_at)
                VALUES (:id, :name, :description, :rule, :version, :created_by,
                        :updated_by, :created_at, :updated_at)
            """).bindparams(sa.bindparam("rule", type_=pg.JSONB())), {
                "id": clone_id, "name": clone_name,
                "description": original.description, "rule": original.rule,
                "version": original.version,
                "created_by": original.created_by_user_id,
                "updated_by": original.updated_by_user_id,
                "created_at": original.created_at, "updated_at": original.updated_at,
            })
            connection.execute(sa.text("""
                INSERT INTO app.normalizer_split_history
                (source_id, original_normalizer_id, cloned_normalizer_id,
                 rule_at_split, version_at_split)
                VALUES (:source, :original, :clone, :rule, :version)
            """).bindparams(sa.bindparam("rule", type_=pg.JSONB())), {
                "source": source_id, "original": normalizer_id, "clone": clone_id,
                "rule": original.rule, "version": original.version,
            })
            connection.execute(sa.text("""
                UPDATE app.sources SET normalizer_id=:clone WHERE id=:source
            """), {"clone": clone_id, "source": source_id})
    op.create_index("uq_sources_current_normalizer", "sources", ["normalizer_id"],
                    schema="app", unique=True,
                    postgresql_where=sa.text("is_archived = false AND normalizer_id IS NOT NULL"))


def downgrade():
    connection = op.get_bind()
    connection.execute(sa.text("LOCK TABLE app.sources, app.normalizers IN SHARE ROW EXCLUSIVE MODE"))
    rows = connection.execute(sa.text("""
        SELECT h.source_id, h.original_normalizer_id, h.cloned_normalizer_id,
               h.rule_at_split, h.version_at_split,
               s.normalizer_id AS current_normalizer_id,
               c.rule AS cloned_rule, c.version AS cloned_version,
               o.rule AS original_rule, o.version AS original_version
        FROM app.normalizer_split_history h
        LEFT JOIN app.sources s ON s.id=h.source_id
        LEFT JOIN app.normalizers c ON c.id=h.cloned_normalizer_id
        LEFT JOIN app.normalizers o ON o.id=h.original_normalizer_id
    """)).all()
    for row in rows:
        if row.current_normalizer_id is None:
            continue
        if (row.current_normalizer_id != row.cloned_normalizer_id or
                row.cloned_rule != row.rule_at_split or
                row.cloned_version != row.version_at_split or
                row.original_rule != row.rule_at_split or
                row.original_version != row.version_at_split):
            raise RuntimeError("normalizer split changed after migration; manual rollback required")
    op.drop_index("uq_sources_current_normalizer", table_name="sources", schema="app")
    for row in rows:
        if row.current_normalizer_id is not None:
            connection.execute(sa.text("""
                UPDATE app.sources SET normalizer_id=:original WHERE id=:source
            """), {"original": row.original_normalizer_id, "source": row.source_id})
    # Clones stay for historical ECS and Kafka processing provenance.
    op.drop_table("normalizer_split_history", schema="app")
