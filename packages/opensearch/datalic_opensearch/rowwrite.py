"""OpenSearch editable-grid row writes — the ``SupportsRowWrite`` impl.

OpenSearch is not SQL: a "table" is an *index* and the primary key is the
document ``_id``. So instead of composing SQL we issue native document ops
through the opensearch-py async client:

  * UPDATE → ``client.update(index, id, body={"doc": {...}})`` (partial doc merge)
  * INSERT → ``client.index(index, body={...})`` (optional explicit ``_id``)
  * DELETE → ``client.delete(index, id)``

The ``RowWritePreview.sql`` field carries a *human-readable* native op string
(e.g. ``POST /<index>/_update/<id> {"doc": {...}}``) so the grid can show the
user exactly what will run; ``RowWritePreview.params`` carries the bound JSON
body values. Document values always travel in the request body — never
interpolated into the op string — so the preview is injection-free.

Safety: an UPDATE or DELETE with an empty ``pk`` (no ``_id``) is refused
(``ValueError``) so the grid can never mutate/delete an unidentified document.
An INSERT or UPDATE with no values is refused. The index name is validated with
``validate_identifier`` before use.

Namespace pitfall (mirrors the MySQL note): OpenSearch indices are flat — there
is no SQL schema and ``OpenSearchConnector`` has no ``self._schema`` attribute.
An edit's ``schema`` is therefore ignored; reading a non-existent ``self._schema``
here would raise ``AttributeError`` and surface as a 500 on commit, so we never
touch it.

API note: opensearch-py 3.x exposes keyword-only client methods that take the
request body under a ``body=`` argument (``update`` takes ``body={"doc": ...}``),
unlike elasticsearch-py 8 which uses top-level ``doc=`` / ``document=`` kwargs.
"""

from __future__ import annotations

import json

from datalic_db_core import (
    ROW_WRITE_INSERT,
    ROW_WRITE_KINDS,
    ROW_WRITE_UPDATE,
    RowEdit,
    RowWritePreview,
)
from datalic_db_core.security import validate_identifier

# The grid sends the document id under this key in ``edit.pk``.
_ID_FIELD = "_id"


def _doc_id(edit: RowEdit):
    """Return the document ``_id`` from the edit's pk, or ``None`` if absent."""
    if not edit.pk:
        return None
    return edit.pk.get(_ID_FIELD)


class OpensearchRowWriteMixin:
    """Implements ``SupportsRowWrite`` for OpenSearch via native document ops.

    Relies on the host connector's ``self._client`` (``AsyncOpenSearch``). There
    is intentionally no ``self._schema`` — OpenSearch indices are flat.
    """

    def _build(self, edit: RowEdit) -> RowWritePreview:
        # Unknown kind raises first — before any other validation.
        if edit.kind not in ROW_WRITE_KINDS:
            raise ValueError(f"unknown row-write kind: {edit.kind}")

        # The "table" is an index; OpenSearch has no schema namespace, so
        # edit.schema is ignored on purpose.
        validate_identifier(edit.table, "index name")
        index = edit.table

        if edit.kind == ROW_WRITE_INSERT:
            if not edit.values:
                raise ValueError("insert requires at least one document field")
            doc = dict(edit.values)
            doc_id = _doc_id(edit)
            if doc_id is not None:
                op = f"POST /{index}/_doc/{doc_id} {json.dumps(doc, default=str)}"
            else:
                op = f"POST /{index}/_doc {json.dumps(doc, default=str)}"
            return RowWritePreview(sql=op, params=list(doc.values()),
                                   kind=edit.kind, table=edit.table)

        # update / delete both need a document _id so we never write unfiltered.
        doc_id = _doc_id(edit)
        if doc_id is None or doc_id == "":
            raise ValueError(
                f"{edit.kind} requires a document _id (pk) to identify the row"
            )

        if edit.kind == ROW_WRITE_UPDATE:
            if not edit.values:
                raise ValueError("update requires at least one document field")
            doc = dict(edit.values)
            op = f"POST /{index}/_update/{doc_id} {json.dumps({'doc': doc}, default=str)}"
            return RowWritePreview(sql=op, params=list(doc.values()),
                                   kind=edit.kind, table=edit.table)

        # delete
        op = f"DELETE /{index}/_doc/{doc_id}"
        return RowWritePreview(sql=op, params=[doc_id],
                               kind=edit.kind, table=edit.table)

    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        return self._build(edit)

    async def apply_row_edit(self, edit: RowEdit) -> int:
        # Re-validate via _build (raises on bad input) before touching the client.
        self._build(edit)
        index = edit.table

        if edit.kind == ROW_WRITE_INSERT:
            doc = dict(edit.values)
            doc_id = _doc_id(edit)
            if doc_id is not None:
                await self._client.index(index=index, body=doc, id=doc_id)
            else:
                await self._client.index(index=index, body=doc)
            # A successful index creates exactly one document.
            return 1

        doc_id = _doc_id(edit)

        if edit.kind == ROW_WRITE_UPDATE:
            await self._client.update(index=index, id=doc_id, body={"doc": dict(edit.values)})
            # A successful single-document update affects exactly one document.
            return 1

        # delete
        await self._client.delete(index=index, id=doc_id)
        # A successful single-document delete affects exactly one document.
        return 1


__all__ = ["OpensearchRowWriteMixin"]
