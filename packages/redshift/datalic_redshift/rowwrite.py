"""Redshift editable-grid row writes — the `SupportsRowWrite` impl.

Composes a parameterized UPDATE / INSERT / DELETE for one row (by primary key)
and applies it in a transaction. All dialect SQL + identifier quoting lives here; values are always bound as ``$n`` params — never interpolated — so
the preview the user confirms is exactly what runs, injection-free.

Redshift is PostgreSQL wire-compatible and driven by asyncpg, so the dialect is
identical to PostgreSQL: double-quoted identifiers and numbered ``$n``
placeholders. One Redshift caveat: primary keys are *informational only* (not
enforced per-row), but the grid still sends a ``pk`` dict identifying the row, so
the WHERE clause is composed from ``edit.pk`` exactly as on PostgreSQL — that is
the correct row-targeting behavior.

Safety: an UPDATE or DELETE with an empty ``pk`` is refused (``ValueError``) so
the grid can never issue an unfiltered write. Read-only enforcement is the
caller's job (the engine endpoint gates on the connection's access_mode).
"""

from __future__ import annotations

import re

from datalic_db_core import (
    ROW_WRITE_INSERT,
    ROW_WRITE_KINDS,
    ROW_WRITE_UPDATE,
    RowEdit,
    RowWritePreview,
)
from datalic_db_core.security import quote_identifier, validate_identifier

# asyncpg returns a command tag like "UPDATE 1" / "INSERT 0 3" / "DELETE 2";
# the affected-row count is the trailing integer.
_TAG_COUNT = re.compile(r"(\d+)\s*$")


def _affected(tag: str) -> int:
    m = _TAG_COUNT.search(tag or "")
    return int(m.group(1)) if m else 0


class RedshiftRowWriteMixin:
    """Implements ``SupportsRowWrite`` for Redshift.

    Relies on ``self._pool`` (asyncpg) and ``self._schema`` like the sibling
    mixins.
    """

    _schema: str

    def _build(self, edit: RowEdit) -> RowWritePreview:
        if edit.kind not in ROW_WRITE_KINDS:
            raise ValueError(f"unknown row-write kind: {edit.kind}")

        schema = edit.schema or self._schema
        validate_identifier(edit.table, "table name")
        validate_identifier(schema, "schema name")
        qualified = f"{quote_identifier(schema)}.{quote_identifier(edit.table)}"

        params: list = []

        if edit.kind == ROW_WRITE_INSERT:
            if not edit.values:
                raise ValueError("insert requires at least one column value")
            cols = list(edit.values.keys())
            for c in cols:
                validate_identifier(c, "column name")
            placeholders = ", ".join(f"${i + 1}" for i in range(len(cols)))
            col_list = ", ".join(quote_identifier(c) for c in cols)
            params = [edit.values[c] for c in cols]
            sql = f"INSERT INTO {qualified} ({col_list}) VALUES ({placeholders})"
            return RowWritePreview(sql=sql, params=params, kind=edit.kind, table=edit.table)

        # update / delete both need a non-empty PK so we never write unfiltered.
        if not edit.pk:
            raise ValueError(f"{edit.kind} requires a primary key to identify the row")
        for c in edit.pk:
            validate_identifier(c, "column name")

        if edit.kind == ROW_WRITE_UPDATE:
            if not edit.values:
                raise ValueError("update requires at least one column value")
            set_cols = list(edit.values.keys())
            for c in set_cols:
                validate_identifier(c, "column name")
            set_clause = ", ".join(f"{quote_identifier(c)} = ${i + 1}" for i, c in enumerate(set_cols))
            params = [edit.values[c] for c in set_cols]
            pk_cols = list(edit.pk.keys())
            where = " AND ".join(
                f"{quote_identifier(c)} = ${len(set_cols) + i + 1}" for i, c in enumerate(pk_cols)
            )
            params += [edit.pk[c] for c in pk_cols]
            sql = f"UPDATE {qualified} SET {set_clause} WHERE {where}"
            return RowWritePreview(sql=sql, params=params, kind=edit.kind, table=edit.table)

        # delete
        pk_cols = list(edit.pk.keys())
        where = " AND ".join(f"{quote_identifier(c)} = ${i + 1}" for i, c in enumerate(pk_cols))
        params = [edit.pk[c] for c in pk_cols]
        sql = f"DELETE FROM {qualified} WHERE {where}"
        return RowWritePreview(sql=sql, params=params, kind=edit.kind, table=edit.table)

    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        return self._build(edit)

    async def apply_row_edit(self, edit: RowEdit) -> int:
        preview = self._build(edit)
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                tag = await conn.execute(preview.sql, *preview.params)
        return _affected(tag)
