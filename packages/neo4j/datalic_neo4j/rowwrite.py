"""Neo4j editable-grid row writes — the `SupportsRowWrite` impl.

Maps the editable-grid contract onto the property graph: the grid's "table" is
a node LABEL, a "row" is a node, and the "pk" is one or more identifying node
properties. All native Cypher + identifier quoting lives here;
values are always bound as ``$``-named Cypher parameters — never interpolated —
so the preview the user confirms is exactly what runs, injection-free.

Two parameter representations exist on purpose. ``RowWritePreview.params`` is a
positional *list* (the cross-dialect protocol field the engine reads for the
confirm UI); it carries the bound VALUES in a deterministic order — SET values
first, then PK values. Cypher execution, however, binds by NAME, so ``apply``
rebuilds a ``$``-named dict (``set_<col>`` / ``pk_<col>``) from the same edit.
The dict is exposed via the private ``_cypher_params`` attribute on the preview
for the apply path; the dataclass shape is unchanged.

Safety: an UPDATE or DELETE with an empty ``pk`` is refused (``ValueError``) so
the grid can never issue an unfiltered ``MATCH … SET`` / ``DETACH DELETE`` across
the whole label; INSERT/UPDATE with no values is refused. Read-only enforcement
is the caller's job (the engine endpoint gates on the connection's access_mode).

Namespace pitfall (mirrors the MySQL mixin): Neo4j has no SQL schema. The
connector stores the target Neo4j *database* as ``self._database`` (there is no
``self._schema``). In Cypher ``database`` selects which DB the session targets —
it is NOT a node-label namespace. The grid's ``edit.schema``, when present, is
treated as a per-edit database override; otherwise the connected ``self._database``
is used. Reading a non-existent ``self._schema`` here would raise ``AttributeError``
and surface as a 500 on commit when the grid sends no namespace.
"""

from __future__ import annotations

from typing import Any

from datalic_db_core import (
    ROW_WRITE_DELETE,
    ROW_WRITE_INSERT,
    ROW_WRITE_KINDS,
    ROW_WRITE_UPDATE,
    RowEdit,
    RowWritePreview,
)
from datalic_db_core.security import validate_identifier


def _q(name: str) -> str:
    """Backtick-quote a Cypher identifier after validation.

    ``validate_identifier`` rejects the backtick (and other quote/bracket/
    semicolon/control bytes), so wrapping the validated name in backticks is
    injection-safe for label and property names.
    """
    return f"`{name}`"


class Neo4jRowWriteMixin:
    """Implements ``SupportsRowWrite`` for Neo4j using native Cypher.

    Relies on the host connector's ``self._driver`` (neo4j async driver) and
    ``self._database`` (the connected DB name). The grid's "table" is a node
    label and the "pk" is an identifying property set.
    """

    _database: str

    def _build(self, edit: RowEdit) -> RowWritePreview:
        # Unknown kind raises FIRST, before any identifier work.
        if edit.kind not in ROW_WRITE_KINDS:
            raise ValueError(f"unknown row-write kind: {edit.kind}")

        label = edit.table
        validate_identifier(label, "label name")
        node = f"(n:{_q(label)})"

        # Positional values list for the preview/protocol field, plus a
        # $-named dict for Cypher execution. Both are filled in the same order.
        params: list[Any] = []
        cypher_params: dict[str, Any] = {}

        if edit.kind == ROW_WRITE_INSERT:
            if not edit.values:
                raise ValueError("insert requires at least one column value")
            cols = list(edit.values.keys())
            for c in cols:
                validate_identifier(c, "property name")
            set_clause = ", ".join(f"n.{_q(c)} = $set_{c}" for c in cols)
            for c in cols:
                cypher_params[f"set_{c}"] = edit.values[c]
                params.append(edit.values[c])
            sql = f"CREATE {node} SET {set_clause}"
            return _preview(sql, params, cypher_params, edit)

        # update / delete both need a non-empty PK so we never write unfiltered.
        if not edit.pk:
            raise ValueError(f"{edit.kind} requires a primary key to identify the row")
        pk_cols = list(edit.pk.keys())
        for c in pk_cols:
            validate_identifier(c, "property name")

        if edit.kind == ROW_WRITE_UPDATE:
            if not edit.values:
                raise ValueError("update requires at least one column value")
            set_cols = list(edit.values.keys())
            for c in set_cols:
                validate_identifier(c, "property name")
            set_clause = ", ".join(f"n.{_q(c)} = $set_{c}" for c in set_cols)
            where = " AND ".join(f"n.{_q(c)} = $pk_{c}" for c in pk_cols)
            # SET values first, then PK — same deterministic order as the SQL
            # mixins so a contract test can pin the positional list.
            for c in set_cols:
                cypher_params[f"set_{c}"] = edit.values[c]
                params.append(edit.values[c])
            for c in pk_cols:
                cypher_params[f"pk_{c}"] = edit.pk[c]
                params.append(edit.pk[c])
            sql = f"MATCH {node} WHERE {where} SET {set_clause}"
            return _preview(sql, params, cypher_params, edit)

        # delete — DETACH DELETE so a node that participates in relationships
        # can still be removed from the grid (plain DELETE errors on a node
        # with edges); this matches the safe default for a one-row grid delete.
        where = " AND ".join(f"n.{_q(c)} = $pk_{c}" for c in pk_cols)
        for c in pk_cols:
            cypher_params[f"pk_{c}"] = edit.pk[c]
            params.append(edit.pk[c])
        sql = f"MATCH {node} WHERE {where} DETACH DELETE n"
        return _preview(sql, params, cypher_params, edit)

    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        return self._build(edit)

    async def apply_row_edit(self, edit: RowEdit) -> int:
        preview = self._build(edit)
        database = edit.schema or self._database
        # Cypher binds by NAME — pass the $-named dict, never the positional
        # list, so values are bound (not interpolated).
        cypher_params = getattr(preview, "_cypher_params", {})
        async with self._driver.session(database=database) as session:
            result = await session.run(preview.sql, cypher_params)
            summary = await result.consume()
        return _affected(summary, edit.kind)


def _preview(
    sql: str, params: list[Any], cypher_params: dict[str, Any], edit: RowEdit
) -> RowWritePreview:
    preview = RowWritePreview(sql=sql, params=params, kind=edit.kind, table=edit.table)
    # Stash the $-named bind dict for apply without changing the dataclass shape.
    preview._cypher_params = cypher_params  # type: ignore[attr-defined]
    return preview


def _affected(summary: Any, kind: str) -> int:
    """Derive the affected-row count from the Cypher result summary counters.

    Neo4j's counters expose ``nodes_created`` / ``nodes_deleted`` /
    ``properties_set``. An insert created one node; a delete removed one node;
    an update set one or more properties on the matched node — report at least
    1 when properties changed so the grid reflects the touched row.
    """
    counters = getattr(summary, "counters", None)
    if counters is None:
        return 0
    if kind == ROW_WRITE_INSERT:
        return int(getattr(counters, "nodes_created", 0) or 0)
    if kind == ROW_WRITE_DELETE:
        return int(getattr(counters, "nodes_deleted", 0) or 0)
    # update — properties_set is 0 when the new value equals the old; still
    # report 1 for a matched-and-applied update so the grid confirms the write.
    props = int(getattr(counters, "properties_set", 0) or 0)
    return props if props else 1
