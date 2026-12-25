"""Trino editable-grid row writes — the `SupportsRowWrite` impl.

Mirrors the PostgreSQL/MySQL reference impls in Trino dialect: ANSI
double-quote identifier quoting and ``?`` positional placeholders (the trino
dbapi paramstyle is ``qmark``). Values are always bound as params — never
interpolated — so the preview the user confirms is exactly what runs,
injection-free. An UPDATE/DELETE with an empty ``pk`` is refused so the grid
can never issue an unfiltered write.

Namespace pitfall: Trino is THREE-part — ``catalog.schema.table``. The
connector stores both ``self._catalog`` (default ``"memory"``) and
``self._schema`` (default ``"default"``); a qualified name is
``"catalog"."schema"."table"`` (three double-quoted parts). An edit that omits
``schema`` falls back to ``self._schema``; the catalog always comes from
``self._catalog`` (the grid never overrides it per-edit). Reading a missing
attribute here would surface as a 500 on commit — read the real attrs.

Catalog-dependent writes: Trino can apply UPDATE/DELETE/INSERT only when the
underlying catalog/connector supports DML (Iceberg / Hive-ACID do; ``memory``
and many read-mostly catalogs do not, especially for UPDATE/DELETE). We compose
the standard statement and let Trino raise at execution if the catalog can't
write — the engine surfaces that error. We never pre-gate and never swallow it.
"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor

from datalic_db_core import (
    ROW_WRITE_INSERT,
    ROW_WRITE_KINDS,
    ROW_WRITE_UPDATE,
    RowEdit,
    RowWritePreview,
)
from datalic_db_core.security import quote_identifier, validate_identifier

_rw_executor = ThreadPoolExecutor(max_workers=4)


class TrinoRowWriteMixin:
    """Implements ``SupportsRowWrite`` for Trino.

    Relies on the host connector's ``self._conn`` (sync trino dbapi connection,
    driven off-thread via an executor like the rest of the connector),
    ``self._catalog`` and ``self._schema``.
    """

    _catalog: str
    _schema: str

    def _build(self, edit: RowEdit) -> RowWritePreview:
        if edit.kind not in ROW_WRITE_KINDS:
            raise ValueError(f"unknown row-write kind: {edit.kind}")

        schema = edit.schema or self._schema
        catalog = self._catalog
        validate_identifier(edit.table, "table name")
        validate_identifier(schema, "schema name")
        validate_identifier(catalog, "catalog name")
        qualified = (
            f"{quote_identifier(catalog)}."
            f"{quote_identifier(schema)}."
            f"{quote_identifier(edit.table)}"
        )

        if edit.kind == ROW_WRITE_INSERT:
            if not edit.values:
                raise ValueError("insert requires at least one column value")
            cols = list(edit.values.keys())
            for c in cols:
                validate_identifier(c, "column name")
            col_list = ", ".join(quote_identifier(c) for c in cols)
            placeholders = ", ".join(["?"] * len(cols))
            sql = f"INSERT INTO {qualified} ({col_list}) VALUES ({placeholders})"
            return RowWritePreview(
                sql=sql, params=[edit.values[c] for c in cols],
                kind=edit.kind, table=edit.table,
            )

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
            return RowWritePreview(
                sql=f"UPDATE {qualified} SET {set_clause} WHERE {where}",
                params=params, kind=edit.kind, table=edit.table,
            )

        # delete
        where = " AND ".join(f"{quote_identifier(c)} = ?" for c in pk_cols)
        return RowWritePreview(
            sql=f"DELETE FROM {qualified} WHERE {where}",
            params=[edit.pk[c] for c in pk_cols], kind=edit.kind, table=edit.table,
        )

    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        return self._build(edit)

    async def apply_row_edit(self, edit: RowEdit) -> int:
        preview = self._build(edit)
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(_rw_executor, self._apply_sync, preview)

    def _apply_sync(self, preview: RowWritePreview) -> int:
        cur = self._conn.cursor()  # type: ignore[attr-defined]
        try:
            cur.execute(preview.sql, preview.params)
            # Trino DML returns the affected-row count as a single result row
            # (e.g. UPDATE/DELETE/INSERT each yield one row holding the count);
            # cursor.rowcount is unreliable (often -1) on the trino dbapi, so we
            # read the count from the result rows. If the catalog rejects the
            # write, cursor.execute raises here and we let it propagate.
            rows = cur.fetchall()
        finally:
            cur.close()
        if rows and rows[0] and rows[0][0] is not None:
            return int(rows[0][0])
        return 0
