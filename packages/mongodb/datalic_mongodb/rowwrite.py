"""MongoDB editable-grid row writes — the ``SupportsRowWrite`` impl.

Composes a single-document update / insert / delete (by ``_id`` / pk filter)
using NATIVE Mongo operations — ``updateOne`` / ``insertOne`` / ``deleteOne`` —
never SQL. MongoDB has no SQL surface, so the dialect code here builds Mongo
filter/update documents directly. ``RowWritePreview.sql`` carries a
human-readable native op string (``db.<collection>.updateOne(...)``) so the user
sees what will run; it is NOT SQL. ``RowWritePreview.params`` are the bound values
(filter values + update values), kept separate so the preview shows exactly what
will execute.

Namespace pitfall: in MongoDB the grid's "table" is a COLLECTION and the
"schema/namespace" is a DATABASE. ``MongoDBConnector`` stores the connected
database name as ``self._db_name`` and exposes the handle via the ``self._db``
property (``self._client[self._db_name]``). There is no ``self._schema`` — reading
one would raise ``AttributeError`` on commit. An edit that omits ``schema`` falls
back to ``self._db``; an edit that names a ``schema`` targets that other database
(``self._client[edit.schema]``).

Safety: an UPDATE or DELETE with an empty ``pk`` is refused (``ValueError``) so
the grid can never issue an unfiltered ``updateMany`` / ``deleteMany`` — every
applied op is a single-document op filtered by pk. Read-only enforcement is the
caller's job (the engine endpoint gates on the connection's access_mode).
"""

from __future__ import annotations

from typing import Any

from bson import ObjectId

from datalic_db_core import (
    ROW_WRITE_INSERT,
    ROW_WRITE_KINDS,
    ROW_WRITE_UPDATE,
    RowEdit,
    RowWritePreview,
)
from datalic_db_core.security import validate_identifier


def _render_doc(doc: dict[str, Any]) -> str:
    """Render a Mongo filter/update document for the preview string.

    A readable approximation (not BSON-strict) so the user sees field names and
    values inline — e.g. ``{"_id": "abc", "status": "shipped"}``. Values are also
    surfaced separately in ``RowWritePreview.params``.
    """
    parts = [f'"{k}": {v!r}' for k, v in doc.items()]
    return "{" + ", ".join(parts) + "}"


class MongoRowWriteMixin:
    """Implements ``SupportsRowWrite`` for MongoDB via native single-doc ops.

    Relies on the host connector's ``self._client`` (motor) and ``self._db_name``
    / ``self._db``. The "table" is a collection, the "schema" is a database.
    """

    _db_name: str

    def _resolve_db(self, edit: RowEdit):
        """Return the motor database handle for this edit's namespace.

        ``edit.schema`` names a database (Mongo's namespace level); when given we
        target that database, else the connected ``self._db_name``. Resolved off
        ``self._client`` directly (not the ``self._db`` property) so the handle is
        always the edit's namespace.
        """
        return self._client[edit.schema or self._db_name]

    def _build(self, edit: RowEdit) -> RowWritePreview:
        # Unknown kind raises FIRST so a typo can never silently no-op.
        if edit.kind not in ROW_WRITE_KINDS:
            raise ValueError(f"unknown row-write kind: {edit.kind}")

        validate_identifier(edit.table, "collection name")

        if edit.kind == ROW_WRITE_INSERT:
            if not edit.values:
                raise ValueError("insert requires at least one field value")
            for f in edit.values:
                validate_identifier(f, "field name")
            doc = dict(edit.values)
            sql = f"db.{edit.table}.insertOne({_render_doc(doc)})"
            return RowWritePreview(
                sql=sql,
                params=list(edit.values.values()),
                kind=edit.kind,
                table=edit.table,
            )

        # update / delete both need a non-empty pk so we never write unfiltered —
        # always a single-document op by filter, never updateMany/deleteMany.
        if not edit.pk:
            raise ValueError(f"{edit.kind} requires a primary key to identify the row")
        for f in edit.pk:
            validate_identifier(f, "field name")
        filt = dict(edit.pk)

        if edit.kind == ROW_WRITE_UPDATE:
            if not edit.values:
                raise ValueError("update requires at least one field value")
            for f in edit.values:
                validate_identifier(f, "field name")
            set_doc = dict(edit.values)
            update = {"$set": set_doc}
            sql = (
                f"db.{edit.table}.updateOne("
                f"{_render_doc(filt)}, "
                f'{{"$set": {_render_doc(set_doc)}}})'
            )
            # Filter values first, then the $set values — the order the apply
            # path binds them into the native op.
            params = list(edit.pk.values()) + list(edit.values.values())
            return RowWritePreview(sql=sql, params=params, kind=edit.kind, table=edit.table)

        # delete
        sql = f"db.{edit.table}.deleteOne({_render_doc(filt)})"
        return RowWritePreview(
            sql=sql,
            params=list(edit.pk.values()),
            kind=edit.kind,
            table=edit.table,
        )

    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        return self._build(edit)

    async def apply_row_edit(self, edit: RowEdit) -> int:
        # Re-validate via _build (guards + namespace resolution share one path);
        # the preview is pure so this is the only place that touches the driver.
        self._build(edit)
        db = self._resolve_db(edit)
        coll = db[edit.table]

        if edit.kind == ROW_WRITE_INSERT:
            result = await coll.insert_one(dict(edit.values))
            # An insert affects exactly one document on success.
            return 1 if result.inserted_id is not None else 0

        filt = _coerce_id_filter(edit.pk)

        if edit.kind == ROW_WRITE_UPDATE:
            result = await coll.update_one(filt, {"$set": dict(edit.values)})
            return int(result.modified_count)

        # delete
        result = await coll.delete_one(filt)
        return int(result.deleted_count)


def _coerce_id_filter(pk: dict[str, Any]) -> dict[str, Any]:
    """Coerce a grid-sent ``_id`` string into an ``ObjectId`` so the filter
    matches the stored document.

    The grid serializes a Mongo ``_id`` as a string (see ``_serialize_doc``),
    but the stored ``_id`` is usually an ``ObjectId``; a string filter would
    match nothing. Only coerce a 24-hex string ``_id`` — a non-ObjectId ``_id``
    (e.g. an explicit integer/string key) passes through untouched. Other pk
    fields pass through as-is.
    """
    filt = dict(pk)
    raw = filt.get("_id")
    if isinstance(raw, str) and ObjectId.is_valid(raw):
        filt["_id"] = ObjectId(raw)
    return filt
