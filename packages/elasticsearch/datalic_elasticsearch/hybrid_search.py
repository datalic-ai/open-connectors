"""Governed hybrid search on Elasticsearch, through reciprocal rank fusion.

Hybrid means one ranking built from two: the documents that contain the words,
and the documents whose embedding sits near the question's. Elasticsearch can do
that itself, in a single request, which is why this file exists — fusing above
the driver costs two round trips, two candidate pools, and a second place for
the governance to be forgotten.

WHICH SPELLING, AND WHY IT HAS TO BE DETECTED
=============================================
Rank fusion arrived in 8.x and was then re-spelled:

* **8.8 to 8.13** — the search body carries ``query`` and ``knn`` side by side
  and a top-level ``rank`` block asking for reciprocal rank fusion over them;
* **8.14 and later** — the same fusion is expressed as a ``retriever`` tree,
  and a body using ``retriever`` may not also carry a top-level ``query`` or
  ``knn``.

Sending the wrong one is not a soft failure: an 8.9 cluster rejects
``retriever`` as an unknown body key, and a 9.x cluster has dropped the
``rank`` block. Neither answer is "the same search, slightly worse", so the
cluster is asked once and the composition follows what it said.

Below 8.8 there is no fusion primitive at all. That connection reports
``HYBRID_FUSED`` — the caller runs the two searches and fuses the ranked lists
itself — rather than this file pretending, because a hybrid search that is
quietly only its lexical half looks exactly like a working one.

GOVERNANCE IS THE SAME GOVERNANCE, TWICE
========================================
Both halves resolve through the shared resolvers, not through anything invented
here:

* :func:`resolve_search_scope` decides which fields the **words** may be matched
  against, so a masked field is never in ``multi_match.fields``. Matching a query
  against a value the caller may not see recovers it one yes-or-no answer at a
  time, and the fact that a vector clause sits next to it changes nothing;
* :func:`resolve_vector_scope` decides the embedding field, and refuses the whole
  search when the policy denies or masks it.

The policy's row filters go **inside** both retrievers. Applying them to the
fused hits afterwards would ask the cluster to rank the whole index, take the
top k, and then throw away the documents the caller may not see — a tenant
holding a small slice of a large index would get a handful of rows, or none, and
no error to explain it.

THE FUSED SCORE IS NOT EITHER HALF'S SCORE
==========================================
Reciprocal rank fusion scores a document by **where it placed** in each list,
never by what either list scored it. So the number in the score column is
roughly ``1/(rank_constant + rank)`` summed across the two — bigger is better,
its scale is a function of how many retrievers ran, and it is not comparable
with a BM25 relevance figure or a cosine similarity. The result says so rather
than letting a consumer assume it inherited one of them.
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

from datalic_elasticsearch.vector_search import (
    SCORE_KIND,
    _CANDIDATE_MULTIPLIER,
    _MAX_CANDIDATES,
    _carry_score,
    attach_search_metadata,
)

logger = logging.getLogger(__name__)

#: Neither a relevance figure nor a similarity: a sum of reciprocal ranks.
#: Bigger is better, and the number means nothing outside the one result set it
#: came from — comparing it with a BM25 score would be comparing a placement
#: with a measurement.
SCORE_KIND_RANK_FUSION = "rank_fusion"

#: The first version whose search body accepts a ``rank`` block asking for
#: reciprocal rank fusion over a ``query`` and a ``knn`` clause.
_MIN_RANK_VERSION = (8, 8)

#: The first version that expresses the same fusion as a ``retriever`` tree.
#: From here on the retriever form is used, because the ``rank`` block is on its
#: way out and a body may not carry both.
_MIN_RETRIEVER_VERSION = (8, 14)

#: The rank constant in ``1/(k + rank)``. Elasticsearch's own default, restated
#: here so the composed body is explicit: a fused score whose scale depends on a
#: server default nobody wrote down is a score nobody can reason about.
_RANK_CONSTANT = 60


def cluster_version(raw: str) -> tuple[int, int]:
    """Read ``major.minor`` out of the version string a cluster reports.

    Only the two leading numbers are read. The patch level never decides which
    fusion spelling exists, and a build qualifier (``8.14.0-SNAPSHOT``) must not
    turn a perfectly answerable question into a refusal.
    """
    parts = str(raw or "").split(".")
    if len(parts) < 2 or not parts[0].isdigit() or not parts[1].isdigit():
        raise VectorSearchUnsupported(
            f"this Elasticsearch cluster reported its version as {raw!r}, which "
            f"cannot be read as major.minor, so which rank-fusion spelling it "
            f"accepts cannot be established — refusing rather than composing a "
            f"body the server may reject"
        )
    return int(parts[0]), int(parts[1])


class ElasticsearchHybridSearchMixin:
    """Implements governed hybrid search for Elasticsearch."""

    #: Set by :meth:`detect_hybrid_search` and cached for the life of the
    #: connection: a cluster does not change version under a live client, and
    #: asking once per search would put a round trip in front of every query.
    _cluster_version: tuple[int, int] | None = None

    @property
    def HYBRID_SEARCH_MODE(self) -> str:  # noqa: N802 - a declared capability
        """How this particular connection should combine words and meaning.

        A property rather than a string because the answer is per cluster, and
        db-core reads a property as exactly that — "ask the driver, it has a
        connection" — falling back to its own conservative table for a caller
        that has none.

        Before anything is detected this reports what that shared table already
        says about Elasticsearch, so a control plane planning without a live
        connection reads one answer rather than two. Once the cluster has been
        asked, a pre-8.8 answer corrects it **downward** to ``fused``: the caller
        runs both searches and fuses them, which costs more and still answers.
        """
        if self._cluster_version is None:
            return HYBRID_NATIVE
        return (
            HYBRID_NATIVE
            if self._cluster_version >= _MIN_RANK_VERSION
            else HYBRID_FUSED
        )

    async def detect_hybrid_search(self) -> tuple[int, int]:
        """Return the cluster's ``(major, minor)`` version, asking it at most once."""
        if self._cluster_version is None:
            info = await self._client.info()
            version = cluster_version((info.get("version") or {}).get("number") or "")
            self._cluster_version = version
            # The same call already answers the knn question, and paying for a
            # second round trip to learn a number this one carried would be
            # waste. Only filled in when nothing has detected it yet, so the
            # vector path stays the authority on its own cache.
            if self._knn_major_version is None:
                self._knn_major_version = version[0]
        return self._cluster_version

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

        One request. The words are matched against the fields
        :func:`resolve_search_scope` allows, the vector is compared against the
        field :func:`resolve_vector_scope` allows, and the policy's row filters
        constrain both retrievers from the inside so the fused top k is chosen
        from rows the caller may see.
        """
        from datalic_elasticsearch.access_policy import (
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
            dialect="elasticsearch",
        )
        vector_scope = resolve_vector_scope(
            policy,
            obj,
            available_columns,
            vector_column,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="elasticsearch",
        )

        version = await self.detect_hybrid_search()
        if version < _MIN_RANK_VERSION:
            raise VectorSearchUnsupported(
                f"this Elasticsearch cluster is version "
                f"{version[0]}.{version[1]}, which has no rank-fusion "
                f"primitive, so it cannot rank words and meaning in one pass. "
                f"This connection reports its hybrid mode as {HYBRID_FUSED!r}: "
                f"run the lexical and vector searches and fuse the two ranked "
                f"lists above the driver."
            )

        # The lexical path's scope, composed by the same method: bool.filter
        # clauses for the row filters (with the subject bound) and the _source
        # inclusion list for the column mask. Re-deriving either of those here
        # would let the paths drift apart, and the one that drifts is always the
        # one nobody is looking at.
        native_scope = self.apply_access_policy(
            obj, policy, available_columns, Action.READ, subject
        )
        filters = list(native_scope["filter"])

        k = clamp_top_k(top_k)
        # The embedding field is deliberately not in `fields`: matching the
        # words against a dense vector matches nothing, and naming it would
        # suggest to a reader of the body that it did something.
        text_fields = [
            c for c in search_scope.search_columns if c != vector_scope.vector_column
        ]
        if not text_fields:
            # An empty `fields` list is not "match nothing" on this engine — it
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

        knn: dict[str, Any] = {
            "field": vector_scope.vector_column,
            "query_vector": query_vector,
            "k": k,
            "num_candidates": min(k * _CANDIDATE_MULTIPLIER, _MAX_CANDIDATES),
        }
        if filters:
            # Inside the knn clause: a pre-filter, so the k neighbours are
            # chosen from the rows the caller may see rather than chosen first
            # and pruned after.
            knn["filter"] = filters

        body: dict[str, Any] = {
            "index": obj.name,
            "size": k,
            "_source": {"includes": list(native_scope["source_includes"])},
        }
        if version >= _MIN_RETRIEVER_VERSION:
            body["retriever"] = {
                "rrf": {
                    "retrievers": [
                        {"standard": {"query": text_query}},
                        {"knn": knn},
                    ],
                    "rank_window_size": k,
                    "rank_constant": _RANK_CONSTANT,
                }
            }
        else:
            body["query"] = text_query
            body["knn"] = knn
            body["rank"] = {
                "rrf": {"window_size": k, "rank_constant": _RANK_CONSTANT}
            }

        try:
            response = await self.execute(body, max_rows=k)
        except Exception as exc:  # noqa: BLE001 - re-raised with what to fix
            raise VectorSearchUnsupported(
                f"searching {obj.name!r} by words and meaning together failed. "
                f"Two causes account for nearly all of these: the query vector "
                f"has {len(query_vector)} dimensions and the mapping for "
                f"{vector_scope.vector_column!r} must declare a dense_vector of "
                f"exactly that width from the same embedding model; or rank "
                f"fusion is a licensed feature this cluster does not have "
                f"enabled, in which case fuse the two searches above the driver "
                f"instead. Underlying error: {exc}"
            ) from exc

        _carry_score(response)
        metadata = search_metadata(
            mode=SEARCH_HYBRID_NATIVE,
            ranked=True,
            matched_columns=[*text_fields, vector_scope.vector_column],
            obj=obj,
        )
        # A placement, not a measurement. Averaging it with a BM25 score or a
        # cosine similarity is arithmetic on two different kinds of number, and
        # nothing downstream could tell that it had happened.
        metadata[SCORE_KIND] = SCORE_KIND_RANK_FUSION
        return attach_search_metadata(response, metadata)


__all__ = [
    "SCORE_KIND_RANK_FUSION",
    "ElasticsearchHybridSearchMixin",
    "cluster_version",
]
