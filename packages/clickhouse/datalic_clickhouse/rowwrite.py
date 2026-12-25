"""ClickHouse editable-grid row writes — the `SupportsRowWrite` impl.

Mirrors the PostgreSQL/MySQL reference impls but in ClickHouse's mutation
dialect. All dialect SQL + identifier quoting lives here; values are
always bound as params — never interpolated — so the preview the user confirms is
exactly what runs, injection-free. An UPDATE/DELETE with an empty ``pk`` is
refused so the grid can never issue an unfiltered write.

ClickHouse is NOT a standard OLTP store and has no synchronous row UPDATE/DELETE:

- **UPDATE** compiles to an asynchronous ``ALTER TABLE db.table UPDATE col = …
  WHERE pk = …`` *mutation*. It is scheduled in the background and is NOT
  immediately visible — by the time ``apply_row_edit`` returns, the row may not
  yet reflect the change. The grid should treat the write as eventually
  consistent.
- **DELETE** compiles to the asynchronous ``ALTER TABLE db.table DELETE WHERE pk
  = …`` mutation. (Newer ClickHouse also offers lightweight ``DELETE FROM …
  WHERE``, but the portable, widely-supported form is the ``ALTER TABLE …
  DELETE`` mutation; we use that.)
- **INSERT** is a normal ``INSERT INTO db.table (cols) VALUES`` — and
  clickhouse-driver takes the row values as the ``params`` argument (a list of
  row tuples), not as ``%(name)s`` placeholders inside the statement. This
  matches the bulk-insert path in ``writeback.py``.

Because mutations are async, clickhouse-driver does not report a reliable
affected-row count for UPDATE/DELETE. ``apply_row_edit`` coerces whatever the
driver returns to an int (0 when nothing is reported) — the count is best-effort
for mutations and is not authoritative.

The connected database is stored as ``self._database`` (config ``"database"``,
default ``"default"``); ClickHouse's logical "schema" *is* the database. There is
no ``self._schema`` — an edit that omits ``schema`` falls back to
``self._database``. Reading a non-existent ``self._schema`` here would raise
``AttributeError`` and surface as a 500 on commit when the grid sends no
namespace.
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


class ClickhouseRowWriteMixin:
    """Implements ``SupportsRowWrite`` for ClickHouse.

    Relies on the host connector's synchronous ``self._client``
    (clickhouse-driver ``Client``), the off-thread ``self._run(fn, *args)``
    executor helper, and ``self._database`` (the connected database, used as the
    namespace fallback when an edit omits ``schema``).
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
            # clickhouse-driver binds INSERT values as a list of row tuples
            # passed to client.execute(sql, [row]); the statement carries no
            # value placeholders. params holds the single row's values in order.
            sql = (
                f"INSERT INTO {qualified} ({', '.join(_q(c) for c in cols)}) VALUES"
            )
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
            # Async ALTER … UPDATE mutation. clickhouse-driver uses pyformat
            # NAMED placeholders %(name)s with a dict; SET values bind to v0..,
            # WHERE pk values to p0.. params lists them in that order.
            set_clause = ", ".join(
                f"{_q(c)} = %(v{i})s" for i, c in enumerate(set_cols)
            )
            where = " AND ".join(
                f"{_q(c)} = %(p{i})s" for i, c in enumerate(pk_cols)
            )
            params = [edit.values[c] for c in set_cols] + [edit.pk[c] for c in pk_cols]
            sql = f"ALTER TABLE {qualified} UPDATE {set_clause} WHERE {where}"
            return RowWritePreview(sql=sql, params=params, kind=edit.kind, table=edit.table)

        # delete — async ALTER … DELETE mutation.
        where = " AND ".join(f"{_q(c)} = %(p{i})s" for i, c in enumerate(pk_cols))
        sql = f"ALTER TABLE {qualified} DELETE WHERE {where}"
        return RowWritePreview(
            sql=sql, params=[edit.pk[c] for c in pk_cols],
            kind=edit.kind, table=edit.table,
        )

    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        return self._build(edit)

    async def apply_row_edit(self, edit: RowEdit) -> int:
        preview = self._build(edit)

        if edit.kind == ROW_WRITE_INSERT:
            # clickhouse-driver: client.execute("INSERT … VALUES", [row_tuple]).
            result = await self._run(
                self._client.execute, preview.sql, [tuple(preview.params)],
            )
        else:
            # ALTER … UPDATE / DELETE — pyformat named params dict (v0.., p0..).
            set_cols = list(edit.values.keys()) if edit.kind == ROW_WRITE_UPDATE else []
            pk_cols = list(edit.pk.keys())
            bound: dict[str, object] = {
                f"v{i}": edit.values[c] for i, c in enumerate(set_cols)
            }
            bound.update({f"p{i}": edit.pk[c] for i, c in enumerate(pk_cols)})
            result = await self._run(self._client.execute, preview.sql, bound)

        # ClickHouse UPDATE/DELETE are async mutations and don't report a
        # reliable affected-row count; coerce whatever the driver returns to an
        # int (0 when nothing is reported). Best-effort, not authoritative.
        try:
            return int(result)
        except (TypeError, ValueError):
            return 0
