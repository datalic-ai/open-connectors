"""Governed search by meaning on Milvus.

Milvus is a vector database, so the capability needs no detection: a collection
carries one or more vector fields and ``search`` is a nearest-neighbour query.
The work here is governance, and Milvus offers three places to put it — all
three inside the request, none of them a pass over the results.

**The output projection is the column mask, and the server applies it.**
``output_fields`` is an inclusion list, so a field the policy hides is never
serialised and never crosses the network.

**The row filter is a boolean expression compiled from the policy.** It is
AND-merged and both sides are parenthesised, so an ``or`` on either side cannot
widen past the other. It goes into the search itself because Milvus ranks and
then truncates to ``limit``: a filter applied afterwards would quietly return
fewer rows than asked for while the rows the caller was entitled to sat just
outside the k.

**Partitions are a grain the policy can address.** When the policy carries
partition-level entries, the search is confined to the granted partitions
through ``partition_names`` — the engine never scans the rest.

**A vector field is never returned.** Raw embeddings are not maskable content,
so a governed read never names one in ``output_fields``.

THE SCORE MEANS DIFFERENT THINGS ON DIFFERENT INDEXES
=====================================================
An L2 or binary-metric index returns a distance — smaller is nearer. IP and
COSINE indexes return a similarity — bigger is nearer. The label is therefore
read off the vector index's own metric rather than assumed, because a consumer
sorting the wrong way puts the least relevant rows on top with no way to notice.
"""

from __future__ import annotations

import logging
from typing import Any, Sequence

from datalic_db_core import (
    AccessPolicy,
    ObjectRef,
    QueryResponse,
    SCORE_COLUMN,
    SEARCH_VECTOR,
    VECTOR_NATIVE,
    VectorSearchUnsupported,
    check_query_vector,
    clamp_top_k,
    resolve_subject,
    resolve_vector_scope,
    search_metadata,
)

from datalic_milvus.access_policy import _SUPPORTED_AGGREGATION, _SUPPORTED_MASKS
from datalic_milvus.expr import merge_expr_and

logger = logging.getLogger(__name__)

#: The metadata KEY under which the governed result says what kind of number the
#: score column holds. Named the same on every driver, so a consumer reads one
#: name rather than guessing per engine.
SCORE_KIND = "score_kind"

#: Row keys the driver synthesizes rather than reads from a field: the hit's
#: score and, for a multi-vector request, which query vector produced it. The pk
#: is deliberately NOT here — it is stored data, and it survives only when the
#: policy leaves it visible.
_ROW_MECHANICS = frozenset({SCORE_COLUMN, "query_index"})


def attach_search_metadata(response: Any, metadata: dict) -> Any:
    """Attach the search metadata to a response without rebuilding it.

    ``native_metadata`` is the documented home for connector-specific detail, so
    the search block goes there rather than into a new field every consumer
    would have to learn about.
    """
    existing = getattr(response, "native_metadata", None)
    if isinstance(existing, dict):
        existing.update(metadata)
        return response
    try:
        response.native_metadata = dict(metadata)
    except Exception:  # noqa: BLE001 - a frozen response keeps its shape
        logger.warning(
            "[milvus.search] could not attach search metadata to the response, "
            "so the caller cannot tell whether the score column holds a "
            "similarity or a distance",
            exc_info=True,
        )
    return response


class MilvusVectorSearchMixin:
    """Implements governed search by meaning for Milvus."""

    # Native without qualification: a Milvus collection is an index of
    # embeddings, so there is no per-connection fact to detect.
    VECTOR_SEARCH_MODE = VECTOR_NATIVE

    async def search_vector(
        self,
        obj: ObjectRef,
        vector: Sequence[float],
        policy: AccessPolicy,
        available_columns: Sequence[str],
        vector_column: str,
        *,
        columns: Sequence[str] | None = None,
        subject: str | None = None,
        top_k: int = 20,
    ) -> QueryResponse:
        """Return the entities of ``obj`` nearest to ``vector``, governed by ``policy``.

        ``vector_column`` names which vector field to search — a Milvus
        collection may carry several, with different metrics. The policy's row
        filters become the search's own expression, the visible fields become
        ``output_fields``, and any partition-grain grant becomes
        ``partition_names``, so all three are the server's work.

        The vector field is refused outright when the policy denies or masks it:
        ranking entities by their distance in a field the caller may not read
        still tells them what is in it, and a masked embedding produces
        distances that are noise presented as relevance.
        """
        query_vector = check_query_vector(vector)
        scope = resolve_vector_scope(
            policy,
            obj,
            available_columns,
            vector_column,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="milvus",
        )

        bound_subject = resolve_subject(scope.row_filters, subject)
        # An expression this grammar cannot express raises out of
        # _compiled_filters. Dropping it would run the search unfiltered, which
        # is the one outcome worse than refusing.
        expr = merge_expr_and(
            *self._compiled_filters(scope.row_filters, bound_subject)
        ) or ""

        # Partition-grain grants, resolved by the same helper the scope builder
        # uses, so a search cannot reach a partition a read could not.
        partitions = self._partition_allow_list(obj, policy)

        await self.connect()
        scalar_names, vector_names, pk = await self._field_names(obj.name)
        if scope.vector_column not in vector_names:
            raise VectorSearchUnsupported(
                f"collection {obj.name!r} has no vector field "
                f"{scope.vector_column!r} (available: {sorted(vector_names)}). "
                f"Searching a different field than the caller named would "
                f"return confident, wrong rankings."
            )

        visible = set(scope.visible_columns)
        output_fields = [f for f in scalar_names if f in visible]
        if columns:
            wanted = {c.lower() for c in columns}
            output_fields = [f for f in output_fields if f.lower() in wanted]

        op: dict[str, Any] = {
            "collection": obj.name,
            "op": "search",
            "data": [query_vector],
            "limit": clamp_top_k(top_k),
            "filter": expr,
            # Scalar fields only, and only the visible ones. A raw embedding is
            # not maskable content, so a governed read never asks for one.
            "output_fields": output_fields,
            "anns_field": scope.vector_column,
        }
        if partitions is not None:
            op["partitions"] = list(partitions)

        try:
            response = await self.execute(op, max_rows=op["limit"])
        except Exception as exc:  # noqa: BLE001 - re-raised with what to fix
            raise VectorSearchUnsupported(
                f"searching {obj.name!r} by meaning failed. The commonest cause "
                f"is a width mismatch: the query vector has "
                f"{len(query_vector)} dimensions, and "
                f"{scope.vector_column!r} must hold vectors of exactly that "
                f"width from the same embedding model. Underlying error: {exc}"
            ) from exc

        # The pk rides back as ``id`` whether or not it was asked for, so it is
        # dropped here when the policy hides it — the server has no way to
        # suppress a key it does not know it is sending.
        keep_id = pk is not None and pk in visible
        response.rows = [
            _governed_row(row, visible, keep_id=keep_id) for row in response.rows
        ]
        response.columns = _ordered_keys(response.rows)
        response.row_count = len(response.rows)

        metadata = search_metadata(
            mode=SEARCH_VECTOR,
            ranked=True,
            matched_columns=[scope.vector_column],
            obj=obj,
        )
        # Read off the vector index's metric, never assumed: IP and COSINE are
        # similarities where bigger is nearer, L2 and the binary metrics are
        # distances where smaller is.
        metadata[SCORE_KIND] = await self._score_kind_for(
            obj.name, scope.vector_column
        )
        return attach_search_metadata(response, metadata)

    # ------------------------------------------------------------------
    # Native shaping helpers (Milvus dialect — field kinds)
    # ------------------------------------------------------------------

    async def _field_names(
        self, collection: str
    ) -> tuple[list[str], frozenset[str], str | None]:
        """Return the collection's scalar fields, vector fields, and pk name.

        Read from the server rather than inferred from ``available_columns``,
        because which fields are vectors decides what may be projected — and a
        caller's column list is a description of the schema, not the schema.
        """
        from datalic_milvus.connector import _is_vector_field

        desc = await self._describe_collection(collection)
        scalars: list[str] = []
        vectors: set[str] = set()
        pk: str | None = None
        for field in desc.get("fields") or []:
            name = field.get("name", "")
            if field.get("is_primary"):
                pk = name
            if _is_vector_field(field):
                vectors.add(name)
            else:
                scalars.append(name)
        return scalars, frozenset(vectors), pk


def _governed_row(
    row: dict[str, Any], visible: set[str], *, keep_id: bool
) -> dict[str, Any]:
    """Keep only what the policy allows, and name the score once."""
    out: dict[str, Any] = {}
    for key, value in row.items():
        if key == "score":
            # One score column name across every driver, so a consumer finds it
            # without knowing which engine answered.
            out[SCORE_COLUMN] = value
        elif key == "id":
            if keep_id:
                out[key] = value
        elif key in _ROW_MECHANICS or key in visible:
            out[key] = value
    return out


def _ordered_keys(rows: Sequence[dict[str, Any]]) -> list[str]:
    """Stable union of row keys, in first-seen order."""
    columns: list[str] = []
    seen: set[str] = set()
    for row in rows:
        for key in row:
            if key not in seen:
                seen.add(key)
                columns.append(key)
    return columns


__all__ = [
    "SCORE_KIND",
    "MilvusVectorSearchMixin",
    "attach_search_metadata",
]
