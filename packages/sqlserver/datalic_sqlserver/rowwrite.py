"""SQL Server editable-grid row writes — the `SupportsRowWrite` impl.

Mirrors the PostgreSQL reference impl but in SQL Server (T-SQL) dialect:
square-bracket identifier quoting (``[col]``) and ``?`` positional placeholders
(aioodbc/pyodbc). Values are always bound as params — never interpolated — so the
preview the user confirms is exactly what runs, injection-free. An UPDATE/DELETE
with an empty ``pk`` is refused so the grid can never issue an unfiltered write.

The relevant namespace for a row write is the SCHEMA. ``SQLServerConnector``
stores the configured schema as ``self._schema`` (default ``"dbo"``); the database
is the connection catalog and is NOT prefixed onto the qualified name — the
two-part ``[schema].[table]`` form round-trips through every T-SQL statement.
An edit that omits ``schema`` falls back to ``self._schema``.

aioodbc does not autocommit by default, so ``apply_row_edit`` commits the
connection explicitly (mirroring the write-back path) before returning
``cursor.rowcount`` as the affected count.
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


def _q(ident: str) -> str:
    return quote_identifier(ident, "[")


class SqlserverRowWriteMixin:
    """Implements ``SupportsRowWrite`` for SQL Server.

    Relies on the host connector's ``self._pool`` (aioodbc) and ``self._schema``
    (the configured schema, default ``"dbo"``). For a row write the namespace is
    the schema, not the database catalog — reading a non-existent attribute here
    would raise ``AttributeError`` and surface as a 500 on commit when the grid
    sends no namespace.
    """

    _schema: str

    def _build(self, edit: RowEdit) -> RowWritePreview:
        if edit.kind not in ROW_WRITE_KINDS:
            raise ValueError(f"unknown row-write kind: {edit.kind}")

        schema = edit.schema or self._schema
        validate_identifier(edit.table, "table name")
        validate_identifier(schema, "schema name")
        qualified = f"{_q(schema)}.{_q(edit.table)}"

        if edit.kind == ROW_WRITE_INSERT:
            if not edit.values:
                raise ValueError("insert requires at least one column value")
            cols = list(edit.values.keys())
            for c in cols:
                validate_identifier(c, "column name")
            sql = (
                f"INSERT INTO {qualified} ({', '.join(_q(c) for c in cols)}) "
                f"VALUES ({', '.join(['?'] * len(cols))})"
            )
            return RowWritePreview(sql=sql, params=[edit.values[c] for c in cols],
                                   kind=edit.kind, table=edit.table)

        # update / delete both need a non-empty PK so we never write unfiltered.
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
            set_clause = ", ".join(f"{_q(c)} = ?" for c in set_cols)
            where = " AND ".join(f"{_q(c)} = ?" for c in pk_cols)
            params = [edit.values[c] for c in set_cols] + [edit.pk[c] for c in pk_cols]
            return RowWritePreview(sql=f"UPDATE {qualified} SET {set_clause} WHERE {where}",
                                   params=params, kind=edit.kind, table=edit.table)

        where = " AND ".join(f"{_q(c)} = ?" for c in pk_cols)
        return RowWritePreview(sql=f"DELETE FROM {qualified} WHERE {where}",
                               params=[edit.pk[c] for c in pk_cols], kind=edit.kind, table=edit.table)

    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        return self._build(edit)

    async def apply_row_edit(self, edit: RowEdit) -> int:
        preview = self._build(edit)
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(preview.sql, preview.params)
                rowcount = cur.rowcount
            await conn.commit()
        return rowcount
