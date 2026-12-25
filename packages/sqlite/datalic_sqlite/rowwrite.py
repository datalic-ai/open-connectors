"""SQLite editable-grid row writes — the ``SupportsRowWrite`` impl.

Mirrors the PostgreSQL / MySQL reference impls in SQLite dialect: ANSI
double-quote identifier quoting and ``?`` positional placeholders (aiosqlite).
Values are always bound as params — never interpolated — so the preview the
user confirms is exactly what runs, injection-free. An UPDATE/DELETE with an
empty ``pk`` is refused so the grid can never issue an unfiltered write.

SQLite is a single-file database with no schema namespace: tables live
directly under the (attached) database. So unlike Postgres/MySQL the statement
targets just the validated, quoted table name — ``edit.schema`` carries no SQL
meaning here, so it's ignored (the grid sends none anyway). This also means the
sibling repos' "non-existent ``self._schema`` raises AttributeError" pitfall
can't bite: we never read a schema attribute off the connector.

Apply runs on the connector's ``self._conn`` (aiosqlite) and commits; the
``cursor.rowcount`` from the executed statement is the affected count.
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


class SqliteRowWriteMixin:
    """Implements ``SupportsRowWrite`` for SQLite.

    Relies on the host connector's ``self._conn`` (aiosqlite). No schema
    attribute is read — SQLite has no schema namespace, so the table name
    alone (validated + quoted) identifies the target.
    """

    def _build(self, edit: RowEdit) -> RowWritePreview:
        if edit.kind not in ROW_WRITE_KINDS:
            raise ValueError(f"unknown row-write kind: {edit.kind}")

        validate_identifier(edit.table, "table name")
        qualified = quote_identifier(edit.table)

        if edit.kind == ROW_WRITE_INSERT:
            if not edit.values:
                raise ValueError("insert requires at least one column value")
            cols = list(edit.values.keys())
            for c in cols:
                validate_identifier(c, "column name")
            col_list = ", ".join(quote_identifier(c) for c in cols)
            placeholders = ", ".join(["?"] * len(cols))
            sql = f"INSERT INTO {qualified} ({col_list}) VALUES ({placeholders})"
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
            set_clause = ", ".join(f"{quote_identifier(c)} = ?" for c in set_cols)
            where = " AND ".join(f"{quote_identifier(c)} = ?" for c in pk_cols)
            params = [edit.values[c] for c in set_cols] + [edit.pk[c] for c in pk_cols]
            sql = f"UPDATE {qualified} SET {set_clause} WHERE {where}"
            return RowWritePreview(sql=sql, params=params, kind=edit.kind, table=edit.table)

        # delete
        where = " AND ".join(f"{quote_identifier(c)} = ?" for c in pk_cols)
        sql = f"DELETE FROM {qualified} WHERE {where}"
        return RowWritePreview(sql=sql, params=[edit.pk[c] for c in pk_cols],
                               kind=edit.kind, table=edit.table)

    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        return self._build(edit)

    async def apply_row_edit(self, edit: RowEdit) -> int:
        preview = self._build(edit)
        cur = await self._conn.execute(preview.sql, preview.params)
        await self._conn.commit()
        return cur.rowcount
