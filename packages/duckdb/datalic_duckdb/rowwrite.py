"""DuckDB editable-grid row writes — the `SupportsRowWrite` impl.

Mirrors the PostgreSQL reference impl in DuckDB's dialect: ANSI double-quote
identifier quoting and ``?`` positional placeholders (the DuckDB DB-API). All
dialect SQL + identifier quoting lives here; values are always
bound as params — never interpolated — so the preview the user confirms is
exactly what runs, injection-free.

Safety: an UPDATE or DELETE with an empty ``pk`` is refused (``ValueError``) so
the grid can never issue an unfiltered write. Read-only enforcement is the
caller's job (the engine endpoint gates on the connection's access_mode).

Namespace pitfall: ``DuckDBConnector`` stores the default namespace as
``self._schema`` (config ``"schema"``, defaulting to ``"main"``) — DuckDB's
qualified name is ``"schema"."table"``. An edit that omits ``schema`` falls
back to that connected schema. Reading a non-existent attribute here would
raise ``AttributeError`` and surface as a 500 on commit when the grid sends no
namespace, so this reads the real ``self._schema`` the connector sets.

Rowcount: DuckDB's ``cursor.rowcount`` is unreliable for DML (returns ``-1``).
A DML statement instead returns a one-row result whose first column is the
affected-row count, so ``apply_row_edit`` reads ``fetchone()[0]``.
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


class DuckdbRowWriteMixin:
    """Implements ``SupportsRowWrite`` for DuckDB.

    Relies on the host connector's synchronous ``self._conn`` (driven off the
    event loop via ``self._run_on_cursor``) and ``self._schema`` for the
    default namespace.
    """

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
            col_list = ", ".join(quote_identifier(c) for c in cols)
            placeholders = ", ".join(["?"] * len(cols))
            params = [edit.values[c] for c in cols]
            sql = f"INSERT INTO {qualified} ({col_list}) VALUES ({placeholders})"
            return RowWritePreview(sql=sql, params=params, kind=edit.kind, table=edit.table)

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
        params = [edit.pk[c] for c in pk_cols]
        sql = f"DELETE FROM {qualified} WHERE {where}"
        return RowWritePreview(sql=sql, params=params, kind=edit.kind, table=edit.table)

    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        return self._build(edit)

    async def apply_row_edit(self, edit: RowEdit) -> int:
        preview = self._build(edit)

        def _run(cur) -> int:
            # DuckDB autocommits a standalone DML statement. cursor.rowcount is
            # unreliable for DML (-1); the statement's result carries the
            # affected-row count as its first column instead.
            result = cur.execute(preview.sql, preview.params)
            row = result.fetchone()
            return int(row[0]) if row else 0

        return await self._run_on_cursor(_run)
