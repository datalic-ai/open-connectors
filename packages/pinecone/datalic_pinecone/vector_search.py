"""Governed search by meaning on Pinecone.

Pinecone is a managed vector index and nothing else — ``query`` IS a
nearest-neighbour search — so the capability needs no detection. The work here
is governance, and Pinecone constrains where that governance can live in a way
the other vector stores do not.

**The row filter goes into the query, and it is the only read that can carry
one.** Pinecone applies metadata filters on ``query`` alone; ``fetch``,
``list`` and the stats calls take none. That is why a governed read here is
always a ``query``: it is the one shape in which the policy's row filter is
enforceable at all.

**The column mask has to be applied in the driver, and that is an honest
limit.** ``include_metadata`` is all-or-nothing — there is no server-side field
projection to hand a visible-field list to. So hidden fields do cross the
network, and are stripped at the row-building seam before anything leaves this
process. Saying that plainly matters: on Qdrant, Weaviate and Milvus the hidden
value never leaves the server, and here it does.

**Raw vectors never come back.** ``include_values`` is forced off: an embedding
is not maskable content, and the policy has no way to grant it.

THE SCORE MEANS DIFFERENT THINGS ON DIFFERENT INDEXES
=====================================================
Cosine and dotproduct indexes return a similarity — bigger is nearer. A
euclidean index returns a squared distance — smaller is nearer. The label is
read off the index's own metric rather than assumed, because a consumer sorting
the wrong way puts the least relevant records on top with no way to notice.
"""

from __future__ import annotations

import logging
from typing import Any, Sequence

from datalic_db_core import (
    AccessDenied,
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

from datalic_pinecone.access_policy import (
    _SUPPORTED_AGGREGATION,
    _SUPPORTED_MASKS,
    _UNMASKABLE_ROW_KEYS,
)

logger = logging.getLogger(__name__)

#: The metadata KEY under which the governed result says what kind of number the
#: score column holds. Named the same on every driver, so a consumer reads one
#: name rather than guessing per engine.
SCORE_KIND = "score_kind"

#: Row keys the driver synthesizes rather than reads from stored metadata. The
#: record id is here because every Pinecone read is id-addressed — a policy that
#: hides it is refused rather than half-enforced.
_ROW_MECHANICS = frozenset({"id", SCORE_COLUMN})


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
            "[pinecone.search] could not attach search metadata to the "
            "response, so the caller cannot tell whether the score column "
            "holds a similarity or a distance",
            exc_info=True,
        )
    return response


class PineconeVectorSearchMixin:
    """Implements governed search by meaning for Pinecone."""

    # Native without qualification: a Pinecone index is an index of embeddings,
    # so there is no per-connection fact to detect.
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
        """Return the records of ``obj`` nearest to ``vector``, governed by ``policy``.

        ``obj`` addresses either a whole index (``name=index``) or one of its
        namespaces (``name=namespace, schema=index``), matching the entries
        ``list_tables`` produces. The policy's row filters are merged into the
        query's own ``filter``, so hidden records are never ranked and never
        counted against the requested k.

        The embedding is refused outright when the policy denies or masks it:
        ranking records by their distance in a vector the caller may not read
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
            dialect="pinecone",
        )

        # Every Pinecone read is id-addressed and every row carries the record
        # id. Refuse rather than half-enforce.
        hidden_mechanics = [
            c
            for c in _UNMASKABLE_ROW_KEYS
            if c in available_columns and c not in scope.visible_columns
        ]
        if hidden_mechanics:
            raise AccessDenied(
                f"policy hides {sorted(hidden_mechanics)} on {obj.name}, but "
                f"every Pinecone read is id-addressed and every row carries "
                f"the record id — the driver cannot suppress it, so the "
                f"search is refused rather than half-enforced (fail closed)"
            )

        bound_subject = resolve_subject(scope.row_filters, subject)
        # A clause this engine cannot express raises out of _filter_clauses.
        # Dropping it would run the search unfiltered, which is the one outcome
        # worse than refusing.
        clauses = self._filter_clauses(scope.row_filters, bound_subject)

        target = f"{obj.schema}/{obj.name}" if obj.schema else obj.name
        limit = clamp_top_k(top_k)
        op: dict[str, Any] = {
            "op": "query",
            "index": target,
            "vector": query_vector,
            "top_k": limit,
            # Metadata must come back so the visible-field strip below shows
            # the caller what the policy allows rather than an unmasked
            # superset that never got trimmed.
            "include_metadata": True,
            # An embedding is not maskable content, and the policy has no way
            # to grant it.
            "include_values": False,
        }
        if len(clauses) == 1:
            op["filter"] = clauses[0]
        elif clauses:
            # $and, so no clause can widen another.
            op["filter"] = {"$and": clauses}

        try:
            response = await self.execute(op, max_rows=limit)
        except Exception as exc:  # noqa: BLE001 - re-raised with what to fix
            raise VectorSearchUnsupported(
                f"searching {target!r} by meaning failed. The commonest cause "
                f"is a width mismatch: the query vector has "
                f"{len(query_vector)} dimensions, and the index must hold "
                f"vectors of exactly that width from the same embedding "
                f"model. Underlying error: {exc}"
            ) from exc

        visible = set(scope.visible_columns)
        visible.discard(scope.vector_column)
        if columns:
            wanted = {c.lower() for c in columns}
            visible = {c for c in visible if c.lower() in wanted}
        response.rows = [_governed_row(row, visible) for row in response.rows]
        response.columns = _ordered_keys(response.rows)
        response.row_count = len(response.rows)

        metadata = search_metadata(
            mode=SEARCH_VECTOR,
            ranked=True,
            matched_columns=[scope.vector_column],
            obj=obj,
        )
        # Read off the index's metric, never assumed: cosine and dotproduct are
        # similarities where bigger is nearer, euclidean is a squared distance
        # where smaller is.
        metadata[SCORE_KIND] = await self._index_score_kind(target)
        return attach_search_metadata(response, metadata)

    # ------------------------------------------------------------------
    # Native resolution helpers (Pinecone dialect — index metric)
    # ------------------------------------------------------------------

    async def _index_score_kind(self, target: str) -> str:
        """Return what a score from ``target`` means, from the index's metric."""
        from datalic_pinecone.connector import _score_kind_for_metric

        index, _namespace = self._split_target(target)
        meta = await self._describe_index(index)
        return _score_kind_for_metric(meta["metric"])


def _governed_row(row: dict[str, Any], visible: set[str]) -> dict[str, Any]:
    """Keep only the fields the policy allows, and name the score once.

    Pinecone has no server-side metadata projection, so this strip is where the
    column mask is actually enforced — the hidden values did cross the network
    and must not cross this seam.
    """
    out: dict[str, Any] = {}
    for key, value in row.items():
        if key == "score":
            # One score column name across every driver, so a consumer finds it
            # without knowing which engine answered.
            out[SCORE_COLUMN] = value
        elif key == "score_kind":
            # The governed result states this once, in its metadata; repeating
            # it on every row invites two answers to the same question.
            continue
        elif key in _ROW_MECHANICS or key in visible:
            out[key] = value
    return out


def _ordered_keys(rows: Sequence[dict[str, Any]]) -> list[str]:
    """Stable union of row keys, in first-seen order (metadata is ragged)."""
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
    "PineconeVectorSearchMixin",
    "attach_search_metadata",
]
