"""Governed search by meaning on OpenSearch, through the k-NN query.

OpenSearch stores embeddings in a ``knn_vector`` field and ranks them with a
``knn`` query — a *query clause*, unlike Elasticsearch's top-level ``knn``
section. That difference matters here for one reason: a query clause takes its
own ``filter``, and the filter runs *while* the approximate search walks the
graph rather than afterwards. That is the only placement that is both correct
and governed. Filtering after the fact would ask the engine for the k nearest
documents in the whole index and then discard the ones the caller may not see,
so a tenant holding a small slice of a large index would get a handful of rows,
or none, and no error to explain it.

So the policy's row filters go into the k-NN clause's ``filter``, and the
policy's visible fields become the ``_source`` inclusion list — the same two
halves the lexical path composes, produced by the same
:meth:`~datalic_opensearch.access_policy.OpenSearchAccessPolicyMixin.apply_access_policy`
call. Nothing here re-derives them, so a change to how this package governs a
read changes this search too.

THE PLUGIN IS NOT ALWAYS THERE
==============================
k-NN is a plugin. The standard OpenSearch distribution bundles it, the minimum
distribution does not, and a managed cluster can be built either way — so this
asks the cluster which plugins it is running rather than assuming, and remembers
the answer for the life of the connection.

WHAT THIS DOES NOT DO
=====================
It never computes an embedding. The caller arrives with a query vector; this
composes one search with it. Document content is never sent anywhere to be
embedded, and there is no code path here that could.

THE SCORE IS A SIMILARITY, AND SAYS SO
======================================
The k-NN query returns ``_score`` as a **similarity**: bigger is better, nearest
first is descending. The pgvector and DuckDB paths return a cosine *distance*,
where smaller is better, into the same score column. Calling this a distance
would invert every consumer that sorts on it, so the result states which kind it
is.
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

#: The plugin component name the cluster reports when k-NN is installed.
KNN_PLUGIN = "opensearch-knn"


class OpenSearchVectorSearchMixin:
    """Implements governed search by meaning for OpenSearch."""

    #: Set by :meth:`detect_vector_search` and cached for the life of the
    #: connection: a plugin is not installed or removed under a live client, and
    #: asking once per search would put a round trip in front of every query.
    _knn_plugin_installed: bool | None = None

    @property
    def VECTOR_SEARCH_MODE(self) -> str:  # noqa: N802 - a declared capability
        """What this particular connection can do for search by meaning.

        Before anything is detected this reports what db-core's shared table
        already says about OpenSearch, so a control plane planning without a
        live connection reads one answer rather than two. Once the cluster has
        been asked, a missing plugin corrects that **downward** — removing a
        promise is always safe, while adding one produces plans the connection
        cannot honour.
        """
        if self._knn_plugin_installed is None:
            return VECTOR_NATIVE
        return VECTOR_NATIVE if self._knn_plugin_installed else VECTOR_NONE

    async def detect_vector_search(self) -> bool:
        """Return whether the k-NN plugin is installed, asking at most once."""
        if self._knn_plugin_installed is None:
            try:
                plugins = await self._client.cat.plugins(format="json")
            except Exception as exc:  # noqa: BLE001 - re-raised with what to fix
                raise VectorSearchUnsupported(
                    f"this OpenSearch cluster would not report its installed "
                    f"plugins, so whether it can run a k-NN query cannot be "
                    f"established — refusing rather than composing a clause the "
                    f"server may reject. Underlying error: {exc}"
                ) from exc
            names = {
                str((p or {}).get("component") or "").strip().lower()
                for p in (plugins or [])
            }
            self._knn_plugin_installed = KNN_PLUGIN in names
        return self._knn_plugin_installed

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
        package composes for every read, dropped into the k-NN clause, so the row
        filters constrain the neighbour search itself and a denied field is never
        named in ``_source``. On top of that the embedding field must be readable
        and unmasked, or the search is refused outright.
        """
        from datalic_opensearch.access_policy import (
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
            dialect="opensearch",
        )

        if not await self.detect_vector_search():
            raise VectorSearchUnsupported(
                f"this OpenSearch cluster does not have the {KNN_PLUGIN!r} "
                f"plugin, so it cannot search by meaning. Install it on the "
                f"cluster, or let this connection search by words."
            )

        # The lexical path's scope, composed by the same method: query clauses
        # for the row filters (with the subject bound) and the _source inclusion
        # list for the column mask. Re-deriving either of those here would let
        # the two paths drift apart, and the one that drifts is always the one
        # nobody is looking at.
        native_scope = self.apply_access_policy(
            obj, policy, available_columns, Action.READ, subject
        )

        k = clamp_top_k(top_k)
        knn_clause: dict[str, Any] = {"vector": query_vector, "k": k}
        filters = list(native_scope["filter"])
        if filters:
            # Inside the k-NN clause, not beside it: this is a pre-filter, so the
            # k neighbours are chosen from the rows the caller may see rather
            # than chosen first and pruned after. A list of clauses becomes a
            # bool.filter, which is AND semantics — one filter can never widen
            # another.
            knn_clause["filter"] = {"bool": {"filter": filters}}

        body = {
            "index": obj.name,
            "query": {"knn": {scope.vector_column: knn_clause}},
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
                f"{scope.vector_column!r} must declare a knn_vector of exactly "
                f"that width from the same embedding model. Underlying error: "
                f"{exc}"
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

    The driver already surfaces OpenSearch's own ``_score`` on every row, but a
    consumer reading a search result should not have to know which engine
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
            "[opensearch.vector] could not attach search metadata, so the "
            "caller cannot tell what kind of score it is holding",
            exc_info=True,
        )
    return response


__all__ = [
    "KNN_PLUGIN",
    "SCORE_KIND",
    "SCORE_KIND_SIMILARITY",
    "OpenSearchVectorSearchMixin",
    "attach_search_metadata",
]
