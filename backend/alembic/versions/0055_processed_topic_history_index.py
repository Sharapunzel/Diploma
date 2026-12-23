"""Bound the cost of checking a source's durable Kafka topic identity."""

import sqlalchemy as sa

from alembic import op

revision = "0055_processed_topic_history"
down_revision = "0054_detector_history_tail"
branch_labels = None
depends_on = None

_INDEX = "ix_processed_kafka_records_source_topic_identity"


def _index_state():
    return op.get_bind().execute(sa.text("""
        SELECT i.indisvalid, i.indisunique, am.amname, table_rel.relname,
               i.indnkeyatts, i.indnatts, i.indpred IS NULL, i.indexprs IS NULL,
               ARRAY[pg_get_indexdef(i.indexrelid, 1, false),
                     pg_get_indexdef(i.indexrelid, 2, false)] AS key_definitions,
               ARRAY(
                   SELECT attribute.attname
                   FROM unnest(i.indkey) WITH ORDINALITY AS key(attnum, position)
                   JOIN pg_attribute AS attribute
                     ON attribute.attrelid = table_rel.oid
                    AND attribute.attnum = key.attnum
                   ORDER BY key.position
               ) AS columns,
               ARRAY(
                   SELECT opc.opcname
                   FROM generate_series(0, 1) AS k(n)
                   JOIN pg_opclass opc ON opc.oid = i.indclass[k.n]
                   JOIN pg_attribute a ON a.attrelid = i.indrelid
                       AND a.attnum = i.indkey[k.n]
                   WHERE opc.opcnamespace = 'pg_catalog'::regnamespace
                     AND opc.opcmethod = index_rel.relam AND opc.opcdefault
                     AND i.indoption[k.n] = 0
                     AND i.indcollation[k.n] = a.attcollation
                   ORDER BY k.n
               ) AS default_keys
        FROM pg_class AS index_rel
        JOIN pg_namespace AS namespace ON namespace.oid = index_rel.relnamespace
        JOIN pg_index AS i ON i.indexrelid = index_rel.oid
        JOIN pg_class AS table_rel ON table_rel.oid = i.indrelid
        JOIN pg_am AS am ON am.oid = index_rel.relam
        WHERE namespace.nspname = 'logs' AND index_rel.relname = :name
    """), {"name": _INDEX}).one_or_none()


def _expected(state):
    return (
        state[1] is False and state[2] == "btree"
        and state[3] == "processed_kafka_records"
        and state[4] == state[5] == 2
        and state[6] is True and state[7] is True
        and list(state[8]) == ["source_id", "kafka_topic_identity"]
        and list(state[9]) == ["source_id", "kafka_topic_identity"]
        and list(state[10]) == ["uuid_ops", "text_ops"]
    )


def upgrade():
    # CREATE INDEX CONCURRENTLY cannot run in Alembic's transaction. If an
    # interrupted build left an invalid index, remove it before retrying.
    with op.get_context().autocommit_block():
        state = _index_state()
        if state is not None:
            if not _expected(state):
                raise RuntimeError(f"Unexpected existing index: {_INDEX}")
            if state[0]:
                return
            op.drop_index(_INDEX, table_name="processed_kafka_records", schema="logs",
                          postgresql_concurrently=True)
        op.create_index(
            _INDEX, "processed_kafka_records", ["source_id", "kafka_topic_identity"],
            unique=False, schema="logs", postgresql_concurrently=True,
        )


def downgrade():
    # Keep DROP and Alembic's version update in one transaction. A later
    # downgrade may refuse to lose data; that failure must restore both the
    # index and revision 0055 instead of leaving a mismatched schema.
    state = _index_state()
    if state is None:
        return
    if not _expected(state):
        raise RuntimeError(f"Unexpected existing index: {_INDEX}")
    op.drop_index(_INDEX, table_name="processed_kafka_records", schema="logs")
