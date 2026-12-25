"""Governed search by meaning on Chroma.

Chroma exists to answer this question — a collection *is* a set of embeddings,
and ``collection.query`` *is* a nearest-neighbour search. So there is nothing to
detect here and no extension to load: the capability is native, unconditionally.

What there IS to get right is the governance. The raw ``vector_search`` on the
connector takes a caller-supplied ``where`` document and runs it; this path
takes an :class:`~datalic_db_core.AccessPolicy` and composes the policy's own
filters into the same ``where``, so the row filters narrow the search *before*
the engine ranks anything. That ordering matters more here than on a SQL engine:
a post-hoc filter over the top-k of an unfiltered search silently returns fewer
rows than asked for, and sometimes none, while the rows the caller was entitled
to sat just outside the k.

WHAT CHROMA CANNOT DO, AND WHAT WE DO ABOUT IT
==============================================
Chroma cannot project metadata fields server-side, and it cannot transform a
value. So this package declares no mask style at all (see ``access_policy``),
which means a masked column is *refused* by the shared gate rather than returned
raw. The remaining column work — dropping fields the policy does not list — is
done on the rows before they leave the driver, because there is nowhere else it
could happen.

Chroma also returns each hit's ``id`` outside metadata, where a field list
cannot suppress it. A policy that hides ``id`` is refused rather than
half-enforced, the same way the scoped-execute path refuses it.

THE SCORE IS A DISTANCE, AND SAYS SO
====================================
``collection.query`` returns a distance under the collection's ``hnsw:space``
metric: smaller is nearer. Qdrant and Weaviate hand back similarity-shaped
numbers for cosine, where bigger is nearer. Both land in the same column, so the
result states which kind it is — a consumer that sorted a distance descending
would put the least relevant rows on top with no way to notice.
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

from datalic_chroma.access_policy import (
    _SUPPORTED_AGGREGATION,
    _SUPPORTED_MASKS,
    _UNMASKABLE_HIT_FIELDS,
    merge_where_and,
)

logger = logging.getLogger(__name__)

#: The metadata KEY under which the governed result says what kind of number the
#: score column holds. Named the same on every driver, so a consumer reads one
#: name rather than guessing per engine. Not to be confused with
#: ``datalic_chroma.connector.SCORE_KIND``, which is the raw path's *value*.
SCORE_KIND = "score_kind"

#: Chroma's ``query`` returns a distance under the collection's configured
#: metric: 0 is identical and bigger is further away. Nearest is smallest.
SCORE_KIND_DISTANCE = "distance"

#: Row keys that are result mechanics rather than stored fields, and therefore
#: survive the field mask. ``id`` is the record's address (a policy hiding it is
#: refused above), and the score is produced by the search itself.
_ROW_MECHANICS = frozenset({"id", SCORE_COLUMN, "query_index"})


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
            "[chroma.search] could not attach search metadata to the response, "
            "so the caller cannot tell what kind of number the score column "
            "holds",
            exc_info=True,
        )
    return response


class ChromaVectorSearchMixin:
    """Implements governed search by meaning for Chroma."""

    # Native without qualification: nearest-neighbour search is the only thing
    # this engine is for, so there is no per-connection fact to detect.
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

        The policy's row filters are compiled into the Chroma ``where`` document
        the search itself runs with, so hidden rows are never ranked, never
        counted against ``top_k``, and never seen. The embedding column is
        refused outright when the policy denies or masks it: ranking rows by
        their distance in a column the caller may not read still tells them what
        is in it, and a masked embedding produces distances that are noise
        presented as relevance.
        """
        query_vector = check_query_vector(vector)
        scope = resolve_vector_scope(
            policy,
            obj,
            available_columns,
            vector_column,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="chroma",
        )

        # Chroma hands back the record id with every hit, outside metadata,
        # where a field list cannot suppress it. Refuse rather than half-enforce.
        hidden_mechanics = [
            c
            for c in _UNMASKABLE_HIT_FIELDS
            if c in available_columns and c not in scope.visible_columns
        ]
        if hidden_mechanics:
            raise AccessDenied(
                f"policy hides {sorted(hidden_mechanics)} on {obj.name}, but "
                f"Chroma returns the record id with every hit — the driver "
                f"cannot suppress it, so the search is refused rather than "
                f"half-enforced (fail closed)"
            )

        bound_subject = resolve_subject(scope.row_filters, subject)
        where: dict[str, Any] | None = None
        # A filter this engine cannot express raises out of _where_clauses.
        # Dropping it would run the search unfiltered, which is the one outcome
        # worse than refusing.
        for clause in self._where_clauses(scope.row_filters, bound_subject):
            where = merge_where_and(where, clause)

        limit = clamp_top_k(top_k)
        op = {
            "collection": obj.name,
            "op": "query",
            "query_embeddings": [query_vector],
            "n_results": limit,
            # Never "embeddings": a page of 1536-float arrays floods whatever is
            # reading this, and the caller asked for rows, not vectors.
            "include": ["metadatas", "documents", "distances"],
        }
        if where is not None:
            op["where"] = where

        try:
            response = await self.execute(op, max_rows=limit)
        except Exception as exc:  # noqa: BLE001 - re-raised with what to fix
            raise VectorSearchUnsupported(
                f"searching {obj.name!r} by meaning failed. The commonest cause "
                f"is a width mismatch: the query vector has "
                f"{len(query_vector)} dimensions, and the collection must hold "
                f"vectors of exactly that width from the same embedding model. "
                f"Underlying error: {exc}"
            ) from exc

        response.rows = self._governed_rows(response.rows, scope, columns)
        response.columns = _columns_from_rows(response.rows)
        response.row_count = len(response.rows)

        metadata = search_metadata(
            mode=SEARCH_VECTOR,
            ranked=True,
            matched_columns=[scope.vector_column],
            obj=obj,
        )
        metadata[SCORE_KIND] = SCORE_KIND_DISTANCE
        return attach_search_metadata(response, metadata)

    # ------------------------------------------------------------------
    # Native result shaping (Chroma dialect — rows, not a projection)
    # ------------------------------------------------------------------

    def _governed_rows(
        self,
        rows: Sequence[dict[str, Any]],
        scope: Any,
        columns: Sequence[str] | None,
    ) -> list[dict[str, Any]]:
        """Keep only the fields the policy allows, and name the score once.

        A column the caller asked for but may not see is dropped rather than
        refused — the honest response is to return what it may see. The
        embedding itself never appears: it is what the search matched on, not
        something the caller asked to read back.
        """
        allowed = {c for c in scope.visible_columns}
        allowed.discard(scope.vector_column)
        if columns:
            wanted = {c.lower() for c in columns}
            allowed = {c for c in allowed if c.lower() in wanted}
        out: list[dict[str, Any]] = []
        for row in rows:
            kept: dict[str, Any] = {}
            for key, value in row.items():
                if key == "score":
                    # One score column name across every driver, so a consumer
                    # finds it without knowing which engine answered.
                    kept[SCORE_COLUMN] = value
                elif key in _ROW_MECHANICS or key in allowed:
                    kept[key] = value
            out.append(kept)
        return out


def _columns_from_rows(rows: Sequence[dict[str, Any]]) -> list[str]:
    """Stable union of row keys, in first-seen order (Chroma rows are ragged)."""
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
    "SCORE_KIND_DISTANCE",
    "ChromaVectorSearchMixin",
    "attach_search_metadata",
]
