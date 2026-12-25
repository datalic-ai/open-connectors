r"""Databricks (Delta) editable-grid row writes — the `SupportsRowWrite` impl.

Mirrors the PostgreSQL/MySQL reference impls but in Databricks SQL (Spark)
dialect: backtick identifier quoting and ``?`` positional placeholders (the
databricks-sql-connector DB-API paramstyle used everywhere else in this repo,
e.g. ``writeback._bulk_insert_sync``). Values are always bound as params —
never interpolated — so the preview the user confirms is exactly what runs,
injection-free. An UPDATE/DELETE with an empty ``pk`` is refused so the grid
can never issue an unfiltered write.

Namespace: Databricks uses Unity Catalog three-part names. The connector stores
``self._catalog`` (default ``"main"``) and ``self._schema`` (default
``"default"``); the grid only sends ``schema`` + ``table``, so the catalog comes
from the connection. The qualified name is ``\`catalog\`.\`schema\`.\`table\```
(three backtick-quoted parts). Reaching for a non-existent attr (e.g. a
``self._database`` that doesn't exist on this connector) would raise
``AttributeError`` and surface as a 500 on commit — so this reads the real
``_catalog``/``_schema`` the connector actually sets.

Delta tables support standard ``UPDATE`` / ``DELETE`` / ``INSERT`` DML, so the
composed statements are the ordinary single-row-by-PK forms. The
databricks-sql-connector does not report a reliable ``cursor.rowcount`` for DML
(it is typically ``-1``); since every grid edit targets exactly one row by its
primary key, ``apply_row_edit`` reports ``1`` for a successful UPDATE/DELETE/
INSERT rather than a misleading ``-1``.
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


class DatabricksRowWriteMixin:
    """Implements ``SupportsRowWrite`` for Databricks (Delta).

    Relies on the host connector's ``self._catalog`` + ``self._schema`` (the
    Unity Catalog three-part namespace) and ``self._conn`` (the synchronous
    databricks-sql connection, driven off-thread via ``self._run``).
    """

    _catalog: str
    _schema: str

    def _build(self, edit: RowEdit) -> RowWritePreview:
        if edit.kind not in ROW_WRITE_KINDS:
            raise ValueError(f"unknown row-write kind: {edit.kind}")

        catalog = self._catalog
        schema = edit.schema or self._schema
        validate_identifier(catalog, "catalog name")
        validate_identifier(schema, "schema name")
        validate_identifier(edit.table, "table name")
        qualified = f"{_q(catalog)}.{_q(schema)}.{_q(edit.table)}"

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

        # delete
        where = " AND ".join(f"{_q(c)} = ?" for c in pk_cols)
        return RowWritePreview(sql=f"DELETE FROM {qualified} WHERE {where}",
                               params=[edit.pk[c] for c in pk_cols],
                               kind=edit.kind, table=edit.table)

    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        return self._build(edit)

    async def apply_row_edit(self, edit: RowEdit) -> int:
        preview = self._build(edit)

        def _apply():
            cur = self._conn.cursor()
            try:
                cur.execute(preview.sql, preview.params)
                # databricks-sql-connector does not report a reliable rowcount
                # for DML (typically -1). Every grid edit targets one row by its
                # primary key, so report 1 on success rather than a bogus count.
                rc = getattr(cur, "rowcount", -1)
                return rc if rc is not None and rc >= 0 else 1
            finally:
                cur.close()

        return await self._run(_apply)
