"""Governed search by meaning on Elasticsearch, through ``knn``.

Elasticsearch stores embeddings in a ``dense_vector`` field and ranks them with
a ``knn`` clause in the search body. That clause takes its own ``filter``, and
the filter is applied *while* the approximate nearest-neighbour search walks the
graph rather than afterwards — which is the only placement that is both correct
and governed. Filtering after the fact would ask the engine for the k nearest
documents in the whole index and then throw away the ones the caller may not
see, so a tenant holding a small slice of a large index would get a handful of
rows, or none, and no error to explain it.

So the policy's row filters go into ``knn.filter``, and the policy's visible
fields become the ``_source`` inclusion list — the same two halves the lexical
path composes, produced by the same
:meth:`~datalic_elasticsearch.access_policy.ElasticsearchAccessPolicyMixin.apply_access_policy`
call. Nothing here re-derives them, so a change to how this package governs a
read changes this search too.

WHAT THIS DOES NOT DO
=====================
It never computes an embedding. The caller arrives with a query vector; this
composes one search with it. Document content is never sent anywhere to be
embedded, and there is no code path here that could.

THE SCORE IS A SIMILARITY, AND SAYS SO
======================================
``knn`` returns ``_score``, and on this engine that is a **similarity**: bigger
is better, nearest first is descending. The pgvector and DuckDB paths return a
cosine *distance*, where smaller is better, into the same score column. Calling
this a distance would invert every consumer that sorts on it, so the result
states which kind it is.
"""

from __future__ import annotations

import logging
from typing import Any, Sequence

from datalic_db_core import (
    AccessPolicy,
    Action,
    ObjectRef,
    QueryResponse,
    SCORE_COLUMN,
    SEARCH_VECTOR,
    VECTOR_NATIVE,
    VECTOR_NONE,
    VectorSearchUnsupported,
    check_query_vector,
    clamp_top_k,
    resolve_vector_scope,
    search_metadata,
)

logger = logging.getLogger(__name__)

#: What kind of number the score column holds. The key db-core's vector protocol
#: documents, so a consumer reads one name rather than guessing per driver.
SCORE_KIND = "score_kind"

#: Bigger is better. The opposite of the cosine distance the SQL drivers put in
#: the same column, which is exactly why it is named.
SCORE_KIND_SIMILARITY = "similarity"

#: The first major version with a top-level ``knn`` search clause. A 7.x cluster
#: has ``dense_vector`` fields but no approximate nearest-neighbour search over
#: them, so it cannot answer this.
_MIN_KNN_MAJOR_VERSION = 8

#: How many candidates the approximate search considers per shard before
#: returning the top k. Ten times k is the ratio Elastic's own guidance uses:
#: enough that the row filter does not starve the result, cheap enough that a
#: large ``top_k`` cannot turn one search into a scan.
_CANDIDATE_MULTIPLIER = 10

#: The ceiling Elasticsearch itself puts on ``num_candidates``. Clamping here
#: means a large ``top_k`` produces a smaller result rather than a rejected one.
_MAX_CANDIDATES = 10_000


class ElasticsearchVectorSearchMixin:
    """Implements governed search by meaning for Elasticsearch."""

    #: Set by :meth:`detect_vector_search` and cached for the life of the
    #: connection: the cluster's major version does not change under us, and
    #: asking once per search would put a round trip in front of every query.
    _knn_major_version: int | None = None

    @property
    def VECTOR_SEARCH_MODE(self) -> str:  # noqa: N802 - a declared capability
        """What this particular connection can do for search by meaning.

        Before anything is detected this reports what db-core's shared table
        already says about Elasticsearch, so a control plane planning without a
        live connection reads one answer rather than two. Once the cluster has
        been asked, a pre-8.x answer corrects that **downward** — removing a
        promise is always safe, while adding one produces plans the connection
        cannot honour.
        """
        if self._knn_major_version is None:
            return VECTOR_NATIVE
        return (
            VECTOR_NATIVE
            if self._knn_major_version >= _MIN_KNN_MAJOR_VERSION
            else VECTOR_NONE
        )

    async def detect_vector_search(self) -> int:
        """Return the cluster's major version, asking it at most once."""
        if self._knn_major_version is None:
            info = await self._client.info()
            raw = str((info.get("version") or {}).get("number") or "")
            head = raw.split(".", 1)[0]
            if not head.isdigit():
                raise VectorSearchUnsupported(
                    f"this Elasticsearch cluster reported its version as "
                    f"{raw!r}, which cannot be read as a number, so whether it "
                    f"supports a knn search cannot be established — refusing "
                    f"rather than composing a clause the server may reject"
                )
            self._knn_major_version = int(head)
        return self._knn_major_version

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
        """Return the documents of ``obj`` nearest to ``vector``, governed by ``policy``.

        The governance is not a second pass over the hits — it is the scope this
        package composes for every read, dropped into the ``knn`` clause, so the
        row filters constrain the neighbour search itself and a denied field is
        never named in ``_source``. On top of that the embedding field must be
        readable and unmasked, or the search is refused outright.
        """
        from datalic_elasticsearch.access_policy import (
            _SUPPORTED_AGGREGATION,
            _SUPPORTED_MASKS,
        )

        query_vector = check_query_vector(vector)
        scope = resolve_vector_scope(
            policy,
            obj,
            available_columns,
            vector_column,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="elasticsearch",
        )

        major = await self.detect_vector_search()
        if major < _MIN_KNN_MAJOR_VERSION:
            raise VectorSearchUnsupported(
                f"this Elasticsearch cluster is version {major}.x, which has no "
                f"knn search clause, so it cannot search by meaning. Upgrade to "
                f"8.x or later, or let this connection search by words."
            )

        # The lexical path's scope, composed by the same method: bool.filter
        # clauses for the row filters (with the subject bound) and the _source
        # inclusion list for the column mask. Re-deriving either of those here
        # would let the two paths drift apart, and the one that drifts is always
        # the one nobody is looking at.
        native_scope = self.apply_access_policy(
            obj, policy, available_columns, Action.READ, subject
        )

        k = clamp_top_k(top_k)
        knn: dict[str, Any] = {
            "field": scope.vector_column,
            "query_vector": query_vector,
            "k": k,
            "num_candidates": min(k * _CANDIDATE_MULTIPLIER, _MAX_CANDIDATES),
        }
        filters = list(native_scope["filter"])
        if filters:
            # Inside the knn clause, not beside it: this is a pre-filter, so the
            # k neighbours are chosen from the rows the caller may see rather
            # than chosen first and pruned after.
            knn["filter"] = filters

        body = {
            "index": obj.name,
            "knn": knn,
            "size": k,
            "_source": {"includes": list(native_scope["source_includes"])},
        }

        try:
            response = await self.execute(body, max_rows=k)
        except Exception as exc:  # noqa: BLE001 - re-raised with what to fix
            raise VectorSearchUnsupported(
                f"searching {obj.name!r} by meaning failed. The commonest cause "
                f"is a width mismatch: the query vector has "
                f"{len(query_vector)} dimensions, and the mapping for "
                f"{scope.vector_column!r} must declare a dense_vector of "
                f"exactly that width from the same embedding model. Underlying "
                f"error: {exc}"
            ) from exc

        _carry_score(response)
        metadata = search_metadata(
            mode=SEARCH_VECTOR,
            ranked=True,
            matched_columns=[scope.vector_column],
            obj=obj,
        )
        # Bigger is better here, and the SQL drivers put a distance in the same
        # column where smaller is better. A consumer that guessed would order
        # the results backwards with no way to notice.
        metadata[SCORE_KIND] = SCORE_KIND_SIMILARITY
        return attach_search_metadata(response, metadata)


def _carry_score(response: Any) -> None:
    """Copy each hit's ``_score`` into the column every consumer looks for.

    The driver already surfaces Elasticsearch's own ``_score`` on every row, but
    a consumer reading a search result should not have to know which engine
    produced it to find the relevance number. The engine's field is left in
    place — this adds a name, it does not rename anything.
    """
    rows = getattr(response, "rows", None)
    if not rows:
        return
    for row in rows:
        if isinstance(row, dict):
            row[SCORE_COLUMN] = row.get("_score")
    columns = getattr(response, "columns", None)
    if isinstance(columns, list) and SCORE_COLUMN not in columns:
        columns.append(SCORE_COLUMN)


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
            "[elasticsearch.vector] could not attach search metadata, so the "
            "caller cannot tell what kind of score it is holding",
            exc_info=True,
        )
    return response


__all__ = [
    "SCORE_KIND",
    "SCORE_KIND_SIMILARITY",
    "ElasticsearchVectorSearchMixin",
    "attach_search_metadata",
]
