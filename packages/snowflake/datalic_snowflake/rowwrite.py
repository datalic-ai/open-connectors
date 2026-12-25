"""Snowflake editable-grid row writes — the `SupportsRowWrite` impl.

Mirrors the PostgreSQL reference impl in Snowflake dialect: double-quoted
identifiers and ``%s`` (pyformat) placeholders. Values bound as params (never
interpolated); UPDATE/DELETE refuse an empty pk. The synchronous connector is
driven through ``_run_sync`` like the rest of this driver; Snowflake autocommits
a single DML statement, and ``cursor.rowcount`` is the affected count.
"""

from __future__ import annotations

from datalic_db_core import (
    ROW_WRITE_INSERT,
    ROW_WRITE_KINDS,
    ROW_WRITE_UPDATE,
    RowEdit,
    RowWritePreview,
)
from datalic_db_core.security import quote_identifier, validate_identifier


class SnowflakeRowWriteMixin:
    """Implements ``SupportsRowWrite`` for Snowflake (relies on ``self._conn`` /
    ``self._schema`` like the sibling mixins)."""

    _schema: str

    def _build(self, edit: RowEdit) -> RowWritePreview:
        if edit.kind not in ROW_WRITE_KINDS:
            raise ValueError(f"unknown row-write kind: {edit.kind}")
        schema = edit.schema or self._schema
        validate_identifier(edit.table, "table name")
        validate_identifier(schema, "schema name")
        qualified = f"{quote_identifier(schema)}.{quote_identifier(edit.table)}"

        if edit.kind == ROW_WRITE_INSERT:
            if not edit.values:
                raise ValueError("insert requires at least one column value")
            cols = list(edit.values.keys())
            for c in cols:
                validate_identifier(c, "column name")
            sql = (
                f"INSERT INTO {qualified} ({', '.join(quote_identifier(c) for c in cols)}) "
                f"VALUES ({', '.join(['%s'] * len(cols))})"
            )
            return RowWritePreview(sql=sql, params=[edit.values[c] for c in cols],
                                   kind=edit.kind, table=edit.table)

        if not edit.pk:
            raise ValueError(f"{edit.kind} requires a primary key to identify the row")
        for c in edit.pk:
            validate_identifier(c, "column name")
        pk_cols = list(edit.pk.keys())

        if edit.kind == ROW_WRITE_UPDATE:
            if not edit.values:
                raise ValueError("update requires at least one column value")
            set_cols = list(edit.values.keys())
            for c in set_cols:
                validate_identifier(c, "column name")
            set_clause = ", ".join(f"{quote_identifier(c)} = %s" for c in set_cols)
            where = " AND ".join(f"{quote_identifier(c)} = %s" for c in pk_cols)
            params = [edit.values[c] for c in set_cols] + [edit.pk[c] for c in pk_cols]
            return RowWritePreview(sql=f"UPDATE {qualified} SET {set_clause} WHERE {where}",
                                   params=params, kind=edit.kind, table=edit.table)

        where = " AND ".join(f"{quote_identifier(c)} = %s" for c in pk_cols)
        return RowWritePreview(sql=f"DELETE FROM {qualified} WHERE {where}",
                               params=[edit.pk[c] for c in pk_cols], kind=edit.kind, table=edit.table)

    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        return self._build(edit)

    async def apply_row_edit(self, edit: RowEdit) -> int:
        preview = self._build(edit)
        # Lazy import avoids a connector↔rowwrite import cycle (the connector
        # imports this mixin at module load).
        from datalic_snowflake.connector import _run_sync

        def _apply():
            cur = self._conn.cursor()
            try:
                cur.execute(preview.sql, preview.params)
                return cur.rowcount
            finally:
                cur.close()

        return await _run_sync(_apply)
