"""MySQL editable-grid row writes — the `SupportsRowWrite` impl.

Mirrors the PostgreSQL reference impl but in MySQL dialect: backtick identifier
quoting and ``%s`` (aiomysql/pyformat) placeholders. Values are always bound as
params — never interpolated — so the preview the user confirms is exactly what
runs, injection-free. An UPDATE/DELETE with an empty ``pk`` is refused so the
grid can never issue an unfiltered write. The pool runs with ``autocommit=True``,
so a single applied statement commits; ``cursor.rowcount`` is the affected count.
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
    return quote_identifier(ident, "`")


class MysqlRowWriteMixin:
    """Implements ``SupportsRowWrite`` for MySQL.

    Relies on the host connector's ``self._pool`` and ``self._database`` — in
    MySQL the logical "schema" *is* the database, and ``MySQLConnector`` stores
    it as ``self._database`` (there is no ``self._schema``). An edit that omits
    ``schema`` falls back to that connected database; reading a non-existent
    ``self._schema`` here used to raise ``AttributeError`` and surface as a 500
    on commit when the grid sent no namespace.
    """

    _database: str

    def _build(self, edit: RowEdit) -> RowWritePreview:
        if edit.kind not in ROW_WRITE_KINDS:
            raise ValueError(f"unknown row-write kind: {edit.kind}")
        schema = edit.schema or self._database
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
            set_clause = ", ".join(f"{_q(c)} = %s" for c in set_cols)
            where = " AND ".join(f"{_q(c)} = %s" for c in pk_cols)
            params = [edit.values[c] for c in set_cols] + [edit.pk[c] for c in pk_cols]
            return RowWritePreview(sql=f"UPDATE {qualified} SET {set_clause} WHERE {where}",
                                   params=params, kind=edit.kind, table=edit.table)

        where = " AND ".join(f"{_q(c)} = %s" for c in pk_cols)
        return RowWritePreview(sql=f"DELETE FROM {qualified} WHERE {where}",
                               params=[edit.pk[c] for c in pk_cols], kind=edit.kind, table=edit.table)

    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        return self._build(edit)

    async def apply_row_edit(self, edit: RowEdit) -> int:
        preview = self._build(edit)
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(preview.sql, preview.params)
                return cur.rowcount
