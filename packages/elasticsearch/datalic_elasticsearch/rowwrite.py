"""Elasticsearch editable-grid row writes — the `SupportsRowWrite` impl.

Elasticsearch has no SQL and no logical schema. The "table" is the INDEX, and
the "primary key" is the document ``_id`` — the grid reads each row with an
``_id`` field (see the connector's read path, which lifts ``hit["_id"]`` into
the row) and sends it back as ``pk={"_id": <value>}`` for an update/delete.
There is therefore exactly one PK column and it is the doc id.

Every change is a NATIVE document op against the async client — never a SQL
string, never string-interpolated values:

  - update → ``client.update(index, id, doc={...})`` (partial doc update; the
    changed fields are ``edit.values``).
  - insert → ``client.index(index, document={...})`` (ES auto-generates the
    ``_id`` unless ``edit.values`` carries one).
  - delete → ``client.delete(index, id)``.

:class:`RowWritePreview` carries a human-readable REST-ish op string in ``sql``
(the form ES users recognize, e.g. ``POST /<index>/_update/<id> {"doc": {...}}``)
and the bound values (doc fields / id) in ``params`` — the value never appears
inside the op string.

Safety mirrors the SQL drivers: an update/delete with an empty ``pk`` (no
``_id``) is refused so the grid can never touch the wrong document, an insert
with no values is refused, and an update with no changed fields is refused.
There is no ``self._schema`` to read here — the index stands alone, so any
``edit.schema`` the grid sends is ignored (reading a non-existent schema attr
is the namespace pitfall the SQL siblings document).
"""

from __future__ import annotations

from typing import Any

from datalic_db_core import (
    ROW_WRITE_INSERT,
    ROW_WRITE_KINDS,
    ROW_WRITE_UPDATE,
    RowEdit,
    RowWritePreview,
)
from datalic_db_core.security import validate_identifier

# The document id is the single PK column for an Elasticsearch row. The grid's
# read path exposes it as "_id"; an update/delete pk is conventionally
# {"_id": <value>}. We accept whatever single key the grid sends and treat its
# value as the doc id.
_DOC_ID = "_id"


def _doc_id(edit: RowEdit) -> Any:
    """Return the document id value from the edit's pk (the single pk entry)."""
    # pk is conventionally {"_id": <value>}; tolerate a differently-named single
    # key by taking its value, since the doc id is the only addressable key.
    if _DOC_ID in edit.pk:
        return edit.pk[_DOC_ID]
    return next(iter(edit.pk.values()))


class ElasticsearchRowWriteMixin:
    """Implements ``SupportsRowWrite`` for Elasticsearch via native doc ops.

    Relies on the host connector's ``self._client`` (``AsyncElasticsearch``).
    Unlike the SQL siblings there is no ``self._schema``/``self._database`` — an
    index is its own namespace, so ``edit.table`` is the index and ``edit.schema``
    (if the grid sends one) is ignored.
    """

    _client: Any

    def _build(self, edit: RowEdit) -> RowWritePreview:
        if edit.kind not in ROW_WRITE_KINDS:
            raise ValueError(f"unknown row-write kind: {edit.kind}")

        # The index is the only namespace; edit.schema is ignored on purpose.
        index = edit.table
        validate_identifier(index, "index name")

        if edit.kind == ROW_WRITE_INSERT:
            if not edit.values:
                raise ValueError("insert requires at least one field value")
            doc = dict(edit.values)
            doc_id = doc.get(_DOC_ID)
            if doc_id is not None:
                op = f"POST /{index}/_doc/{doc_id} {{...}}"
            else:
                op = f"POST /{index}/_doc {{...}}"
            return RowWritePreview(
                sql=op, params=[doc], kind=edit.kind, table=index
            )

        # update / delete both need a non-empty pk so we never touch the wrong
        # document (the ES analogue of refusing an unfiltered UPDATE/DELETE).
        if not edit.pk:
            raise ValueError(
                f"{edit.kind} requires a primary key (_id) to identify the document"
            )
        doc_id = _doc_id(edit)

        if edit.kind == ROW_WRITE_UPDATE:
            if not edit.values:
                raise ValueError("update requires at least one field value")
            doc = dict(edit.values)
            op = f"POST /{index}/_update/{doc_id} {{\"doc\": {{...}}}}"
            return RowWritePreview(
                sql=op, params=[doc], kind=edit.kind, table=index
            )

        # delete
        op = f"DELETE /{index}/_doc/{doc_id}"
        return RowWritePreview(
            sql=op, params=[doc_id], kind=edit.kind, table=index
        )

    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        return self._build(edit)

    async def apply_row_edit(self, edit: RowEdit) -> int:
        self._build(edit)  # validate + refuse unsafe edits before any client call

        index = edit.table

        if edit.kind == ROW_WRITE_INSERT:
            doc = dict(edit.values)
            doc_id = doc.get(_DOC_ID)
            kwargs: dict[str, Any] = {"index": index, "document": doc, "refresh": True}
            if doc_id is not None:
                kwargs["id"] = doc_id
            await self._client.index(**kwargs)
            # A single index op creates exactly one document.
            return 1

        doc_id = _doc_id(edit)

        if edit.kind == ROW_WRITE_UPDATE:
            await self._client.update(
                index=index, id=doc_id, doc=dict(edit.values), refresh=True
            )
            # A single partial-doc update affects exactly one document.
            return 1

        # delete
        await self._client.delete(index=index, id=doc_id, refresh=True)
        # A single delete-by-id removes exactly one document.
        return 1


__all__ = ["ElasticsearchRowWriteMixin"]
