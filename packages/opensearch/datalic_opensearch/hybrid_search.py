"""Governed hybrid search on OpenSearch, through the ``hybrid`` query.

Hybrid means one ranking built from two: the documents that contain the words,
and the documents whose embedding sits near the question's. OpenSearch can do
that itself, in a single request, which is why this file exists — fusing above
the driver costs two round trips, two candidate pools, and a second place for
the governance to be forgotten.

THE QUERY IS HALF THE FEATURE; THE PIPELINE IS THE OTHER HALF
=============================================================
The ``hybrid`` query runs its sub-queries and hands their hits to a *search
pipeline* that normalises the two score scales and combines them. Without that
pipeline the query still runs and still returns hits — ranked by whichever
sub-query happened to score higher on a scale the other never shared. That is
the worst possible failure here: a hybrid search that looks like it worked and
is really one half wearing both names. So the pipeline travels **in the request
body**, as a temporary pipeline, and a cluster too old to accept one there is
reported as unable to do this at all rather than searched without it.

WHAT HAS TO BE DETECTED, AND WHY
================================
Three separate facts, none of which db-core's shared table can see:

* the **k-NN plugin**, for the vector sub-query. The standard distribution
  bundles it; the minimum distribution does not;
* the **neural-search plugin**, which is what actually provides the ``hybrid``
  query clause and the normalisation processor. A cluster can have k-NN and not
  have this one, and then the vector search works and the hybrid search does
  not;
* the **version**, because carrying a pipeline inside the search body arrived in
  2.14. Older clusters need a pipeline created ahead of time as a cluster
  object, and this driver is read-only — it will not create one, and it will not
  guess the name of one somebody else made.

Any of the three missing and the connection reports ``HYBRID_FUSED``: the caller
runs the two searches and fuses the ranked lists itself, which costs more and
still answers honestly.

GOVERNANCE IS THE SAME GOVERNANCE, TWICE
========================================
Both halves resolve through the shared resolvers, not through anything invented
here:

* :func:`resolve_search_scope` decides which fields the **words** may be matched
  against, so a masked field is never in the match's field list. Matching a
  query against a value the caller may not see recovers it one yes-or-no answer
  at a time, and the fact that a vector clause sits next to it changes nothing;
* :func:`resolve_vector_scope` decides the embedding field, and refuses the
  whole search when the policy denies or masks it.

The policy's row filters go **inside** both sub-queries. Applying them to the
combined hits afterwards would ask the cluster to rank the whole index, take the
top k, and then throw away the documents the caller may not see — a tenant
holding a small slice of a large index would get a handful of rows, or none, and
no error to explain it.

THE COMBINED SCORE IS NOT EITHER HALF'S SCORE
=============================================
The normalisation processor rescales each sub-query's hits into a common range
and then averages them. What lands in the score column is that average: bigger
is better, its value depends on the other hits in the same result set, and it is
not comparable with a BM25 relevance figure, with a cosine similarity, or with
the same query run yesterday. The result says so rather than letting a consumer
assume it inherited one of them.
"""

from __future__ import annotations

import logging
from typing import Any, Sequence

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    Action,
    HYBRID_FUSED,
    HYBRID_NATIVE,
    ObjectRef,
    QueryResponse,
    SEARCH_HYBRID_NATIVE,
    VectorSearchUnsupported,
    check_query_vector,
    clamp_top_k,
    resolve_search_scope,
    resolve_vector_scope,
    search_metadata,
)
from datalic_db_core.text_search import object_label

from datalic_opensearch.vector_search import (
    KNN_PLUGIN,
    SCORE_KIND,
    _carry_score,
    attach_search_metadata,
)

logger = logging.getLogger(__name__)

#: Neither a relevance figure nor a similarity: each sub-query's scores are
#: rescaled into a common range and then averaged. Bigger is better, and the
#: number is a property of the result set it came from rather than of the
#: document.
SCORE_KIND_NORMALIZED_FUSION = "normalized_fusion"

#: The plugin that provides the ``hybrid`` query clause and the normalisation
#: processor. Separate from k-NN, and a cluster can have one without the other.
NEURAL_SEARCH_PLUGIN = "opensearch-neural-search"

#: The first version whose search body may carry a temporary search pipeline.
#: Before this a pipeline is a cluster object somebody has to create, and this
#: driver is read-only.
_MIN_TEMPORARY_PIPELINE_VERSION = (2, 14)

#: How the two sub-queries' scores are made comparable, and then combined.
#: Stated here rather than left to the server's defaults so the composed body
#: says what produced the number in the score column — a fused score whose
#: recipe nobody wrote down is a score nobody can reason about.
_NORMALIZATION_TECHNIQUE = "min_max"
_COMBINATION_TECHNIQUE = "arithmetic_mean"


def cluster_version(raw: str) -> tuple[int, int]:
    """Read ``major.minor`` out of the version string a cluster reports.

    Only the two leading numbers are read. The patch level never decides whether
    a temporary search pipeline is accepted, and a build qualifier
    (``2.14.0-SNAPSHOT``) must not turn an answerable question into a refusal.
    """
    parts = str(raw or "").split(".")
    if len(parts) < 2 or not parts[0].isdigit() or not parts[1].isdigit():
        raise VectorSearchUnsupported(
            f"this OpenSearch cluster reported its version as {raw!r}, which "
            f"cannot be read as major.minor, so whether it accepts a search "
            f"pipeline inside the request body cannot be established — refusing "
            f"rather than running a hybrid query with no normalisation, which "
            f"returns one sub-query's ranking wearing both names"
        )
    return int(parts[0]), int(parts[1])


class OpenSearchHybridSearchMixin:
    """Implements governed hybrid search for OpenSearch."""

    #: Set by :meth:`detect_hybrid_search` and cached for the life of the
    #: connection: plugins are not installed and versions do not change under a
    #: live client, and asking once per search would put two round trips in
    #: front of every query.
    _hybrid_mode: str | None = None

    @property
    def HYBRID_SEARCH_MODE(self) -> str:  # noqa: N802 - a declared capability
        """How this particular connection should combine words and meaning.

        A property rather than a string because the answer is per cluster, and
        db-core reads a property as exactly that — "ask the driver, it has a
        connection" — falling back to its own conservative table for a caller
        that has none.

        Before anything is detected this reports what that shared table already
        says about OpenSearch, so a control plane planning without a live
        connection reads one answer rather than two. Once the cluster has been
        asked, a missing plugin or an older version corrects it **downward** to
        ``fused``: the caller runs both searches and fuses them, which costs
        more and still answers.
        """
        if self._hybrid_mode is None:
            return HYBRID_NATIVE
        return self._hybrid_mode

    async def detect_hybrid_search(self) -> str:
        """Return this cluster's hybrid mode, asking it at most once."""
        if self._hybrid_mode is not None:
            return self._hybrid_mode

        try:
            plugins = await self._client.cat.plugins(format="json")
        except Exception as exc:  # noqa: BLE001 - re-raised with what to fix
            raise VectorSearchUnsupported(
                f"this OpenSearch cluster would not report its installed "
                f"plugins, so whether it can rank words and meaning in one pass "
                f"cannot be established — refusing rather than composing a "
                f"query the server may reject. Underlying error: {exc}"
            ) from exc
        names = {
            str((p or {}).get("component") or "").strip().lower()
            for p in (plugins or [])
        }
        # The same call already answers the k-NN question, and paying for a
        # second round trip to learn it again would be waste. Only filled in
        # when nothing has detected it yet, so the vector path stays the
        # authority on its own cache.
        if self._knn_plugin_installed is None:
            self._knn_plugin_installed = KNN_PLUGIN in names

        if not {KNN_PLUGIN, NEURAL_SEARCH_PLUGIN} <= names:
            self._hybrid_mode = HYBRID_FUSED
            return self._hybrid_mode

        info = await self._client.info()
        version = cluster_version((info.get("version") or {}).get("number") or "")
        self._hybrid_mode = (
            HYBRID_NATIVE
            if version >= _MIN_TEMPORARY_PIPELINE_VERSION
            else HYBRID_FUSED
        )
        return self._hybrid_mode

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

        One request, carrying its own normalisation pipeline. The words are
        matched against the fields :func:`resolve_search_scope` allows, the
        vector is compared against the field :func:`resolve_vector_scope`
        allows, and the policy's row filters constrain both sub-queries from the
        inside so the combined top k is chosen from rows the caller may see.
        """
        from datalic_opensearch.access_policy import (
            _SUPPORTED_AGGREGATION,
            _SUPPORTED_MASKS,
        )

        if not isinstance(query, str) or not query.strip():
            raise ValueError(
                "a hybrid search needs the words as well as the vector: pass a "
                "non-empty query string, or call search_vector, which is what a "
                "vector on its own is"
            )
        query_vector = check_query_vector(vector)

        # Two resolvers, two different questions. The search scope decides what
        # the WORDS may touch (never a masked field); the vector scope decides
        # the embedding field and refuses outright when the policy denies or
        # masks it. Deriving one from the other would let a masked field become
        # searchable the moment a vector clause sat next to it.
        search_scope = resolve_search_scope(
            policy,
            obj,
            available_columns,
            columns,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="opensearch",
        )
        vector_scope = resolve_vector_scope(
            policy,
            obj,
            available_columns,
            vector_column,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="opensearch",
        )

        if await self.detect_hybrid_search() != HYBRID_NATIVE:
            raise VectorSearchUnsupported(
                f"this OpenSearch cluster cannot rank words and meaning in one "
                f"pass: it needs both the {KNN_PLUGIN!r} and "
                f"{NEURAL_SEARCH_PLUGIN!r} plugins, and a version from "
                f"{_MIN_TEMPORARY_PIPELINE_VERSION[0]}."
                f"{_MIN_TEMPORARY_PIPELINE_VERSION[1]} that accepts a search "
                f"pipeline inside the request body. This connection reports its "
                f"hybrid mode as {HYBRID_FUSED!r}: run the lexical and vector "
                f"searches and fuse the two ranked lists above the driver."
            )

        # The lexical path's scope, composed by the same method: query clauses
        # for the row filters (with the subject bound) and the _source inclusion
        # list for the column mask. Re-deriving either of those here would let
        # the paths drift apart, and the one that drifts is always the one
        # nobody is looking at.
        native_scope = self.apply_access_policy(
            obj, policy, available_columns, Action.READ, subject
        )
        filters = list(native_scope["filter"])

        k = clamp_top_k(top_k)
        # The embedding field is deliberately not in the match's field list:
        # matching the words against a dense vector matches nothing, and naming
        # it would suggest to a reader of the body that it did something.
        text_fields = [
            c for c in search_scope.search_columns if c != vector_scope.vector_column
        ]
        if not text_fields:
            # An empty field list is not "match nothing" on this engine — it
            # falls back to the index's default, which is every field, including
            # the ones the policy just took away. Refusing is the only safe
            # reading: a hybrid search whose lexical half silently widened to
            # the whole document is worse than no hybrid search.
            raise AccessDenied(
                f"no field remains for the lexical half of a hybrid search on "
                f"{object_label(obj)!r}: every candidate is denied, masked, or "
                f"is the embedding field itself. Refusing rather than sending a "
                f"match with no field list, which this engine reads as 'every "
                f"field' and would search exactly what the policy withheld."
            )

        text_query: dict[str, Any] = {
            "multi_match": {"query": query, "fields": text_fields}
        }
        if filters:
            # The same wrap the governed exec path uses: bool.filter is AND
            # semantics, so no filter can widen another.
            text_query = {"bool": {"must": [text_query], "filter": filters}}

        knn_clause: dict[str, Any] = {"vector": query_vector, "k": k}
        if filters:
            # Inside the k-NN clause: a pre-filter, so the k neighbours are
            # chosen from the rows the caller may see rather than chosen first
            # and pruned after.
            knn_clause["filter"] = {"bool": {"filter": filters}}

        body: dict[str, Any] = {
            "index": obj.name,
            "size": k,
            "_source": {"includes": list(native_scope["source_includes"])},
            "query": {
                "hybrid": {
                    "queries": [
                        text_query,
                        {"knn": {vector_scope.vector_column: knn_clause}},
                    ]
                }
            },
            # Carried with the request rather than named: creating a pipeline
            # would be a write, and naming one somebody else created would make
            # this search depend on a cluster object nothing here can verify.
            "search_pipeline": {
                "phase_results_processors": [
                    {
                        "normalization-processor": {
                            "normalization": {
                                "technique": _NORMALIZATION_TECHNIQUE
                            },
                            "combination": {"technique": _COMBINATION_TECHNIQUE},
                        }
                    }
                ]
            },
        }

        try:
            response = await self.execute(body, max_rows=k)
        except Exception as exc:  # noqa: BLE001 - re-raised with what to fix
            raise VectorSearchUnsupported(
                f"searching {obj.name!r} by words and meaning together failed. "
                f"The commonest cause is a width mismatch: the query vector has "
                f"{len(query_vector)} dimensions, and the mapping for "
                f"{vector_scope.vector_column!r} must declare a knn_vector of "
                f"exactly that width from the same embedding model. Underlying "
                f"error: {exc}"
            ) from exc

        _carry_score(response)
        metadata = search_metadata(
            mode=SEARCH_HYBRID_NATIVE,
            ranked=True,
            matched_columns=[*text_fields, vector_scope.vector_column],
            obj=obj,
        )
        # A rescaled average, not a measurement of either half. Averaging it
        # again with a BM25 score or a cosine similarity would be arithmetic on
        # two different kinds of number, and nothing downstream could tell that
        # it had happened.
        metadata[SCORE_KIND] = SCORE_KIND_NORMALIZED_FUSION
        return attach_search_metadata(response, metadata)


__all__ = [
    "NEURAL_SEARCH_PLUGIN",
    "SCORE_KIND_NORMALIZED_FUSION",
    "OpenSearchHybridSearchMixin",
    "cluster_version",
]
