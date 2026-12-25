"""Governed hybrid search on Weaviate, through its ``hybrid`` query type.

Weaviate needs no detection and no assembly here: ``hybrid`` is a first-class
query, as native as BM25 and ``near_vector``, and it does the blending itself.
One request, one candidate pool, one ranking. Fusing above the driver would cost
two round trips and a second place for the governance to be forgotten.

WHAT ``alpha`` IS, AND WHY IT IS NOT A PARAMETER HERE
=====================================================
``alpha`` weights the two halves: 0 is pure keyword, 1 is pure vector. This
governed path fixes it at the balanced middle, because the two ends already have
their own methods — a caller who wants only words calls the lexical search, a
caller who wants only meaning calls the vector search, and both of those say so
in their result. A hybrid search whose alpha had been turned to 0 would report
itself as a hybrid ranking while being a keyword ranking, and nothing downstream
could tell.

GOVERNANCE IS THE SAME GOVERNANCE, TWICE
========================================
Both halves resolve through the shared resolvers, not through anything invented
here:

* :func:`resolve_search_scope` decides which properties the **words** may be
  matched against, and they are named explicitly in ``query_properties``.
  Weaviate's default is every text property in the collection, so leaving it off
  would quietly match the question against exactly the properties the policy
  withheld;
* :func:`resolve_vector_scope` decides which named vector is searched, and
  refuses the whole search when the policy denies or masks it.

The row filter goes **inside** the query. Weaviate ranks and then truncates to
``limit``, so a filter applied to the returned objects would quietly return
fewer rows than asked for — sometimes none — while the objects the caller was
entitled to sat just outside the k.

``include_vector`` is forced off for the same reason it is on the vector path: a
property projection has no power over a vector, so returning one on a governed
read would hand back the single thing the mask cannot touch.

THE FUSED SCORE IS NOT EITHER HALF'S SCORE
==========================================
Weaviate returns one blended number. It is not a BM25 relevance figure and not a
distance: bigger is better, its scale is a product of the blend, and it is not
comparable with either input. The result says so rather than letting a consumer
assume it inherited one of them — and this matters more here than elsewhere,
because the *vector* half of this engine reports a distance, where smaller is
nearer. A consumer that carried that assumption across would sort a hybrid
result exactly backwards.
"""

from __future__ import annotations

import logging
from typing import Any, Sequence

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    HYBRID_NATIVE,
    ObjectRef,
    QueryResponse,
    SEARCH_HYBRID_NATIVE,
    VectorSearchUnsupported,
    check_query_vector,
    clamp_top_k,
    resolve_search_scope,
    resolve_subject,
    resolve_vector_scope,
    search_metadata,
)
from datalic_db_core.text_search import object_label

from datalic_weaviate.access_policy import (
    _SUPPORTED_AGGREGATION,
    _SUPPORTED_MASKS,
    _UNMASKABLE_OBJECT_METADATA,
)
from datalic_weaviate.vector_search import (
    LEGACY_VECTOR_NAME,
    SCORE_KIND,
    _ordered_keys,
    _rename_score,
    attach_search_metadata,
)

logger = logging.getLogger(__name__)

#: Neither a relevance figure nor a distance: the single blended number Weaviate
#: returns from a hybrid query. Bigger is better. Named the same as the token the
#: raw op stamps on each row, so a consumer reading the governed metadata and a
#: consumer reading a raw row learn the same word.
SCORE_KIND_HYBRID = "hybrid"

#: The balanced blend. Fixed rather than exposed, because the two ends of the
#: range are the other two search methods, and each of those reports itself
#: honestly — see the module docstring.
_ALPHA = 0.5


class WeaviateHybridSearchMixin:
    """Implements governed hybrid search for Weaviate."""

    # A plain string, not a property: ``hybrid`` is a first-class query type on
    # every Weaviate, so there is no per-connection fact to detect and nothing
    # for a driver-side answer to correct.
    HYBRID_SEARCH_MODE = HYBRID_NATIVE

    async def search_hybrid(
        self,
        obj: ObjectRef,
        query: str,
        vector: Sequence[float],
        policy: AccessPolicy,
        available_columns: Sequence[str],
        vector_column: str,
        *,
        columns: Sequence[str] | None = None,
        subject: str | None = None,
        top_k: int = 20,
    ) -> QueryResponse:
        """Rank ``obj`` by words and by meaning together, governed by ``policy``.

        One request. The words are matched against the properties
        :func:`resolve_search_scope` allows, the vector is compared against the
        named vector :func:`resolve_vector_scope` allows, and the policy's row
        filter constrains the query itself so the blended top k is chosen from
        objects the caller may see.
        """
        if not isinstance(query, str) or not query.strip():
            raise ValueError(
                "a hybrid search needs the words as well as the vector: pass a "
                "non-empty query string, or call search_vector, which is what a "
                "vector on its own is"
            )
        query_vector = check_query_vector(vector)

        # Two resolvers, two different questions. The search scope decides what
        # the WORDS may touch (never a masked property); the vector scope
        # decides the embedding and refuses outright when the policy denies or
        # masks it. Deriving one from the other would let a masked property
        # become searchable the moment a vector clause sat next to it.
        search_scope = resolve_search_scope(
            policy,
            obj,
            available_columns,
            columns,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="weaviate",
        )
        vector_scope = resolve_vector_scope(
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
            if c in available_columns and c not in vector_scope.visible_columns
        ]
        if hidden_metadata:
            raise AccessDenied(
                f"policy hides {sorted(hidden_metadata)} on {obj.name}, but "
                f"Weaviate returns these as object metadata outside the "
                f"properties — the driver cannot suppress them, so the search "
                f"is refused rather than half-enforced (fail closed)"
            )

        bound_subject = resolve_subject(vector_scope.row_filters, subject)
        # A filter this engine cannot express raises out of _filter_documents.
        # Dropping it would run the search unfiltered, which is the one outcome
        # worse than refusing.
        filter_docs = self._filter_documents(vector_scope.row_filters, bound_subject)

        vector_names = self._vector_property_names(available_columns)
        # A vector is not a text property and the uuid is not a property at all;
        # asking Weaviate to match words against either matches nothing, and
        # naming them would suggest to a reader that it did something.
        query_properties = [
            c
            for c in search_scope.search_columns
            if c not in vector_names
            and c != vector_scope.vector_column
            and c not in _UNMASKABLE_OBJECT_METADATA
        ]
        if not query_properties:
            # An empty list is not "match nothing" here — Weaviate falls back to
            # every text property in the collection, including the ones the
            # policy just took away. Refusing is the only safe reading: a hybrid
            # search whose keyword half silently widened to the whole object is
            # worse than no hybrid search.
            raise AccessDenied(
                f"no property remains for the keyword half of a hybrid search "
                f"on {object_label(obj)!r}: every candidate is denied, masked, "
                f"or is not a text property. Refusing rather than sending a "
                f"query with no property list, which this engine reads as "
                f"'every text property' and would search exactly what the "
                f"policy withheld."
            )

        includes = [
            c
            for c in vector_scope.visible_columns
            if c not in vector_names and c not in _UNMASKABLE_OBJECT_METADATA
        ]
        if columns:
            wanted = {c.lower() for c in columns}
            includes = [c for c in includes if c.lower() in wanted]

        op: dict[str, Any] = {
            "op": "hybrid",
            "collection": obj.name,
            "query": query,
            "vector": query_vector,
            "alpha": _ALPHA,
            "limit": clamp_top_k(top_k),
            # Explicit, because the default is every text property in the
            # collection — see the refusal above.
            "query_properties": query_properties,
            # An inclusion list, so a hidden property is never serialised by
            # the server at all.
            "return_properties": includes,
            # A vector is not a property; the projection cannot mask one, so a
            # governed read never asks for them.
            "include_vector": False,
        }
        if vector_scope.vector_column != LEGACY_VECTOR_NAME:
            op["target_vector"] = vector_scope.vector_column
        if filter_docs:
            # One composite, AND semantics: no filter can widen another.
            op["filters"] = (
                filter_docs[0] if len(filter_docs) == 1 else {"all": filter_docs}
            )

        try:
            response = await self.execute(op, max_rows=op["limit"])
        except Exception as exc:  # noqa: BLE001 - re-raised with what to fix
            raise VectorSearchUnsupported(
                f"searching {obj.name!r} by words and meaning together failed. "
                f"The commonest cause is a width mismatch: the query vector has "
                f"{len(query_vector)} dimensions, and "
                f"{vector_scope.vector_column!r} must hold vectors of exactly "
                f"that width from the same embedding model. Underlying error: "
                f"{exc}"
            ) from exc

        response.rows = [_rename_score(row) for row in response.rows]
        response.columns = _ordered_keys(response.rows)
        response.row_count = len(response.rows)

        metadata = search_metadata(
            mode=SEARCH_HYBRID_NATIVE,
            ranked=True,
            matched_columns=[*query_properties, vector_scope.vector_column],
            obj=obj,
        )
        # Bigger is better — and this engine's vector path reports a distance,
        # where smaller is nearer. A consumer that carried that assumption
        # across would sort a hybrid result exactly backwards.
        metadata[SCORE_KIND] = SCORE_KIND_HYBRID
        return attach_search_metadata(response, metadata)


__all__ = [
    "SCORE_KIND_HYBRID",
    "WeaviateHybridSearchMixin",
]
