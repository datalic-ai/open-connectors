"""Oracle editable-grid row writes — the `SupportsRowWrite` impl.

Mirrors the PostgreSQL/MySQL reference impls in Oracle dialect: ANSI double-quote
identifier quoting and numbered ``:n`` bind variables (python-oracledb). Values
are always bound as params — never interpolated — so the preview the user
confirms is exactly what runs, injection-free. An UPDATE/DELETE with an empty
``pk`` is refused so the grid can never issue an unfiltered write.

Oracle namespace note: the connector stores the connected schema as
``self._schema`` (the username, upper-cased). An edit that omits ``schema``
falls back to that connected schema. Oracle folds unquoted identifiers to
UPPERCASE, but since every identifier here is double-quoted the names are
case-exact — matching the case-as-stored form the rest of the connector quotes.

Oracle does not autocommit, so ``apply_row_edit`` calls ``conn.commit()`` after
the DML; ``cursor.rowcount`` is the affected count.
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


class OracleRowWriteMixin:
    """Implements ``SupportsRowWrite`` for Oracle.

    Relies on the host connector's ``self._pool`` (oracledb async pool) and
    ``self._schema`` (the connected schema/username, upper-cased).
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
            placeholders = ", ".join(f":{i + 1}" for i in range(len(cols)))
            col_list = ", ".join(quote_identifier(c) for c in cols)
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
            set_clause = ", ".join(
                f"{quote_identifier(c)} = :{i + 1}" for i, c in enumerate(set_cols)
            )
            where = " AND ".join(
                f"{quote_identifier(c)} = :{len(set_cols) + i + 1}"
                for i, c in enumerate(pk_cols)
            )
            params = [edit.values[c] for c in set_cols] + [edit.pk[c] for c in pk_cols]
            sql = f"UPDATE {qualified} SET {set_clause} WHERE {where}"
            return RowWritePreview(sql=sql, params=params, kind=edit.kind, table=edit.table)

        # delete
        where = " AND ".join(
            f"{quote_identifier(c)} = :{i + 1}" for i, c in enumerate(pk_cols)
        )
        params = [edit.pk[c] for c in pk_cols]
        sql = f"DELETE FROM {qualified} WHERE {where}"
        return RowWritePreview(sql=sql, params=params, kind=edit.kind, table=edit.table)

    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        return self._build(edit)

    async def apply_row_edit(self, edit: RowEdit) -> int:
        preview = self._build(edit)
        async with self._pool.acquire() as conn:
            with conn.cursor() as cur:
                await cur.execute(preview.sql, preview.params)
                rowcount = cur.rowcount
            await conn.commit()
        return rowcount
