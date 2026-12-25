"""Governed search by meaning on Weaviate.

Weaviate is a vector database, so the capability needs no detection: every
collection is an index of embeddings and ``near_vector`` is a nearest-neighbour
query. The work here is governance, and Weaviate gives us two good places to put
it.

**The property projection is the column mask, and the server applies it.**
``return_properties`` is an inclusion list, so a property the policy hides is
never serialised, never crosses the network, and never sits in this process's
memory. That is why the projection is composed from the policy rather than
applied to the rows afterwards.

**The row filter belongs inside the query.** Weaviate ranks and then truncates
to ``limit``. A filter applied to the returned objects would quietly return
fewer rows than asked for — sometimes none — while the objects the caller was
entitled to sat just outside the k. The policy's filter documents are AND-merged
into the query's own filter, so nothing the caller also asks for can widen them.

**A vector is not a property.** ``include_vector`` is forced off: the projection
has no power over a vector, so returning one on a governed read would hand back
the single thing the mask cannot touch.

THE SCORE IS A DISTANCE HERE, WHATEVER THE METRIC IS
====================================================
This is worth stating plainly because it is easy to assume otherwise. Weaviate
reports both a ``distance`` and a ``certainty`` for a cosine collection, and the
certainty is similarity-shaped — bigger is nearer. This driver's ``near_vector``
op reads ``metadata.distance``, so what lands in the score column is a distance
under the collection's configured metric: **smaller is nearer**, on cosine as
much as on L2. Labelling it a similarity because the metric is cosine would make
a consumer sort it descending and put the least relevant objects on top with no
way to notice.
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

from datalic_weaviate.access_policy import (
    _SUPPORTED_AGGREGATION,
    _SUPPORTED_MASKS,
    _UNMASKABLE_OBJECT_METADATA,
)

logger = logging.getLogger(__name__)

#: The metadata KEY under which the governed result says what kind of number the
#: score column holds. Named the same on every driver, so a consumer reads one
#: name rather than guessing per engine.
SCORE_KIND = "score_kind"

#: What ``near_vector`` actually returns: the object's distance from the query
#: vector under the collection's configured metric. Nearest is smallest.
SCORE_KIND_DISTANCE = "distance"

#: The name a legacy single-vector collection's embedding is surfaced under by
#: ``describe_table``. Weaviate has no name for it, so there is no
#: ``target_vector`` to send; every other name is a real named vector and is
#: passed through.
LEGACY_VECTOR_NAME = "vector"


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
            "[weaviate.search] could not attach search metadata to the "
            "response, so the caller cannot tell what kind of number the score "
            "column holds",
            exc_info=True,
        )
    return response


class WeaviateVectorSearchMixin:
    """Implements governed search by meaning for Weaviate."""

    # Native without qualification: a Weaviate collection is an index of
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
        """Return the objects of ``obj`` nearest to ``vector``, governed by ``policy``.

        ``vector_column`` names which embedding to search — a Weaviate
        collection may carry several named vectors. The policy's row filters
        become the query's own filter and the visible properties become the
        return projection, so both are the server's work rather than a second
        pass over the results.

        The embedding is refused outright when the policy denies or masks it:
        ranking objects by their distance in a vector the caller may not read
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
            dialect="weaviate",
        )

        # The object uuid is returned outside the properties, where the
        # projection has no power over it. Refuse rather than half-enforce.
        hidden_metadata = [
            c
            for c in _UNMASKABLE_OBJECT_METADATA
            if c in available_columns and c not in scope.visible_columns
        ]
        if hidden_metadata:
            raise AccessDenied(
                f"policy hides {sorted(hidden_metadata)} on {obj.name}, but "
                f"Weaviate returns these as object metadata outside the "
                f"properties — the driver cannot suppress them, so the search "
                f"is refused rather than half-enforced (fail closed)"
            )

        bound_subject = resolve_subject(scope.row_filters, subject)
        # A filter this engine cannot express raises out of _filter_documents.
        # Dropping it would run the search unfiltered, which is the one outcome
        # worse than refusing.
        filter_docs = self._filter_documents(scope.row_filters, bound_subject)

        vector_names = self._vector_property_names(available_columns)
        includes = [
            c
            for c in scope.visible_columns
            if c not in vector_names and c not in _UNMASKABLE_OBJECT_METADATA
        ]
        if columns:
            wanted = {c.lower() for c in columns}
            includes = [c for c in includes if c.lower() in wanted]

        op: dict[str, Any] = {
            "op": "near_vector",
            "collection": obj.name,
            "vector": query_vector,
            "limit": clamp_top_k(top_k),
            # An inclusion list, so a hidden property is never serialised by
            # the server at all.
            "return_properties": includes,
            # A vector is not a property; the projection cannot mask one, so a
            # governed read never asks for them.
            "include_vector": False,
        }
        if scope.vector_column != LEGACY_VECTOR_NAME:
            op["target_vector"] = scope.vector_column
        if filter_docs:
            # One composite, AND semantics: no filter can widen another.
            op["filters"] = (
                filter_docs[0] if len(filter_docs) == 1 else {"all": filter_docs}
            )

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

        response.rows = [_rename_score(row) for row in response.rows]
        response.columns = _ordered_keys(response.rows)
        response.row_count = len(response.rows)

        metadata = search_metadata(
            mode=SEARCH_VECTOR,
            ranked=True,
            matched_columns=[scope.vector_column],
            obj=obj,
        )
        # near_vector reads metadata.distance, so smaller is nearer even on a
        # cosine collection. Calling it a similarity would make a consumer sort
        # it the wrong way and never find out.
        metadata[SCORE_KIND] = SCORE_KIND_DISTANCE
        return attach_search_metadata(response, metadata)

    # ------------------------------------------------------------------
    # Native shaping helpers (Weaviate dialect — named vectors, properties)
    # ------------------------------------------------------------------

    @staticmethod
    def _vector_property_names(available_columns: Sequence[str]) -> frozenset[str]:
        """Names that address a vector rather than a declared property.

        Only the legacy unnamed surface can be told apart by name alone, so a
        named vector is kept out of the projection by the caller naming it as
        the embedding column. Asking Weaviate to return a property that is
        really a vector yields nothing and reads as if the property were empty.
        """
        return frozenset({LEGACY_VECTOR_NAME})


def _rename_score(row: dict[str, Any]) -> dict[str, Any]:
    """Give the score the one column name every driver's result uses.

    The per-row ``score_kind`` the raw path stamps is dropped here: the governed
    result states it once in its metadata, and repeating it on every row invites
    two answers to the same question.
    """
    out: dict[str, Any] = {}
    for key, value in row.items():
        if key == "score":
            out[SCORE_COLUMN] = value
        elif key == "score_kind":
            continue
        else:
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
    "LEGACY_VECTOR_NAME",
    "SCORE_KIND",
    "SCORE_KIND_DISTANCE",
    "WeaviateVectorSearchMixin",
    "attach_search_metadata",
]
