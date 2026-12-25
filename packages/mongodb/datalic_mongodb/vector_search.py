"""Governed search by meaning on MongoDB, through Atlas Vector Search.

ATLAS VECTOR SEARCH IS A PROPERTY OF THE DEPLOYMENT, NOT OF MONGODB
==================================================================
This is the single most important fact in this module. ``$vectorSearch`` is a
managed feature: it runs on Atlas clusters where a search index has been
created, and it does not exist at all on a self-hosted ``mongod``, on a local
replica set, or on a DocumentDB cluster. There is no version to check and no
extension to install — a deployment either has it or does not.

So this asks. It runs ``$listSearchIndexes``, which is the same managed
subsystem answering for itself: an Atlas deployment lists its search indexes, and
everything else rejects the stage as an unrecognised pipeline stage name. The
answer is remembered for the life of the connection, along with the indexes it
found, because neither changes under a live client and a probe in front of every
search would be a round trip nobody asked for.

The reason this matters more here than elsewhere: composing a ``$vectorSearch``
stage against a deployment that lacks it produces a server error about an
unrecognised stage, which reads like a driver bug and sends whoever is on call
looking in the wrong place entirely.

THE ROW FILTER GOES INSIDE THE SEARCH, AND ALSO AFTER IT
========================================================
``$vectorSearch`` takes its own ``filter``, applied *while* the approximate
search runs. That placement is not an optimisation — it is correctness. Filtering
afterwards would ask for the k nearest documents in the whole collection and then
discard the ones the caller may not see, so a tenant holding a small slice of a
large collection would get a handful of documents, or none, and no error to
explain it.

The policy's ``$match`` is then kept *after* the stage as well. It costs one
cheap pass over at most k documents, and it means the governance does not rest on
the managed filter behaving exactly as documented on every Atlas tier.

WHAT THIS DOES NOT DO
=====================
It never computes an embedding. The caller arrives with a query vector; this
composes one pipeline with it. Document content is never sent anywhere to be
embedded, and there is no code path here that could.

THE SCORE IS A SIMILARITY, AND SAYS SO
======================================
``vectorSearchScore`` is a **similarity**: bigger is better, nearest first is
descending. The pgvector and DuckDB paths return a cosine *distance*, where
smaller is better, into the same score column. Calling this a distance would
invert every consumer that sorts on it, so the result states which kind it is.
"""

from __future__ import annotations

import logging
from typing import Any, Sequence

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    ObjectRef,
    Permission,
    QueryResponse,
    SCORE_COLUMN,
    SEARCH_VECTOR,
    VECTOR_NATIVE,
    VECTOR_NONE,
    VectorSearchUnsupported,
    check_query_vector,
    clamp_top_k,
    resolve_subject,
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

#: The index type Atlas reports for an index that can serve ``$vectorSearch``.
#: An Atlas *Search* index (the lexical one) is a different type and cannot.
VECTOR_INDEX_TYPE = "vectorSearch"

#: How many candidates the approximate search considers before returning the top
#: k. Ten times k is the ratio MongoDB's own guidance uses: enough that the row
#: filter does not starve the result, cheap enough that a large ``top_k`` cannot
#: turn one search into a collection scan.
_CANDIDATE_MULTIPLIER = 10

#: The ceiling Atlas puts on ``numCandidates``. Clamping here means a large
#: ``top_k`` produces a smaller candidate pool rather than a rejected request.
_MAX_CANDIDATES = 10_000


class MongoVectorSearchMixin:
    """Implements governed search by meaning for MongoDB on Atlas."""

    #: Whether this deployment answered the ``$listSearchIndexes`` probe.
    #: ``None`` means nobody has asked yet.
    _atlas_vector_search: bool | None = None

    #: Search indexes per collection, as the deployment reported them. Cached
    #: because an index is not created or dropped in the middle of a session,
    #: and the probe is a real round trip.
    _search_index_cache: dict[str, list[dict[str, Any]]] | None = None

    @property
    def VECTOR_SEARCH_MODE(self) -> str:  # noqa: N802 - a declared capability
        """What this particular deployment can do for search by meaning.

        Defaults to none, which is also what db-core's shared table says about
        MongoDB, and for the same reason: most MongoDB deployments in the world
        are not Atlas clusters with a vector index. A deployment that answers the
        probe corrects this **upward** — the only direction that is safe, and the
        reason the shared table is conservative.
        """
        return VECTOR_NATIVE if self._atlas_vector_search else VECTOR_NONE

    async def detect_vector_search(self, collection: str) -> list[dict[str, Any]]:
        """Return the deployment's search indexes for ``collection``, asking once.

        An empty list means either that this is not an Atlas deployment or that
        the collection has no search index; :attr:`VECTOR_SEARCH_MODE` tells the
        two apart, because only the first answers the probe at all.
        """
        if self._search_index_cache is None:
            self._search_index_cache = {}
        cached = self._search_index_cache.get(collection)
        if cached is not None:
            return cached

        coll = self._coll(collection)
        try:
            indexes = await coll.aggregate([{"$listSearchIndexes": {}}]).to_list(
                length=100
            )
        except Exception as exc:  # noqa: BLE001 - a refusal, not a failure
            # A self-hosted mongod rejects the stage outright. That is the
            # answer, not an error: this deployment has no managed search
            # subsystem, so it has no vector search either.
            logger.info(
                "[mongodb.vector] this deployment did not answer "
                "$listSearchIndexes, so it is not an Atlas deployment with "
                "vector search: %s",
                exc,
            )
            self._atlas_vector_search = False
            self._search_index_cache[collection] = []
            return []

        self._atlas_vector_search = True
        found = [dict(i) for i in (indexes or [])]
        self._search_index_cache[collection] = found
        return found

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

        The governance is not a second pass over the results — it is the same
        ``$match`` and ``$project`` this package composes for every read, so the
        row filters apply and masked fields come back masked by construction. On
        top of that the embedding field must be readable and unmasked, or the
        search is refused outright.
        """
        from datalic_mongodb.access_policy import (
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
            dialect="mongodb",
        )
        if scope.decision.permission is Permission.AGGREGATE:
            # The aggregate tier exists so individual documents never leave. A
            # nearest-neighbour search is a per-document ordering, and the
            # ordering is the document: knowing which one ranked first is
            # knowing that one document is about the query.
            raise AccessDenied(
                "the access policy grants this collection the 'aggregate' tier, "
                "which exists so individual documents never leave — but a search "
                "by meaning ranks documents one by one, and the ranking is the "
                "document: knowing which one came first is knowing what it is "
                "about. The search is refused (fail closed)."
            )

        index_name = self._pick_vector_index(
            await self.detect_vector_search(obj.name), scope.vector_column, obj
        )

        row_filters = scope.row_filters
        bound_subject = resolve_subject(row_filters, subject)
        match = self._match_stage(row_filters, bound_subject)
        project = self._project_stage(scope.visible_columns, scope.decision)
        # The score is a computed column, not stored data, so it is named in the
        # inclusion projection explicitly — otherwise the mask that keeps denied
        # fields out would drop it too.
        project[SCORE_COLUMN] = 1

        k = clamp_top_k(top_k)
        stage: dict[str, Any] = {
            "index": index_name,
            "path": scope.vector_column,
            "queryVector": query_vector,
            "numCandidates": min(k * _CANDIDATE_MULTIPLIER, _MAX_CANDIDATES),
            "limit": k,
        }
        if match is not None:
            # Inside the stage: a pre-filter, so the k neighbours are chosen from
            # the documents the caller may see rather than chosen first and
            # pruned after.
            stage["filter"] = match

        pipeline: list[dict[str, Any]] = [
            {"$vectorSearch": stage},
            {"$addFields": {SCORE_COLUMN: {"$meta": "vectorSearchScore"}}},
        ]
        if match is not None:
            # And after it as well: one cheap pass over at most k documents, so
            # the governance does not rest on the managed filter behaving exactly
            # as documented on every tier.
            pipeline.append({"$match": match})
        pipeline.append({"$project": project})

        try:
            response = await self.execute(
                {"collection": obj.name, "pipeline": pipeline}, max_rows=k
            )
        except Exception as exc:  # noqa: BLE001 - re-raised with what to fix
            raise VectorSearchUnsupported(
                f"searching {obj.name!r} by meaning failed. The commonest cause "
                f"is a width mismatch: the query vector has "
                f"{len(query_vector)} dimensions, and the {index_name!r} index "
                f"must declare {scope.vector_column!r} with exactly that many "
                f"dimensions, from the same embedding model. The next commonest "
                f"is a policy row filter over a field the index does not declare "
                f"as a filter field — Atlas can only pre-filter on those. "
                f"Underlying error: {exc}"
            ) from exc

        metadata = search_metadata(
            mode=SEARCH_VECTOR,
            ranked=True,
            matched_columns=[scope.vector_column],
            obj=obj,
        )
        # Bigger is better here, and the SQL drivers put a distance in the same
        # column where smaller is better. A consumer that guessed would order the
        # results backwards with no way to notice.
        metadata[SCORE_KIND] = SCORE_KIND_SIMILARITY
        return attach_search_metadata(response, metadata)

    def _pick_vector_index(
        self, indexes: Sequence[dict[str, Any]], vector_column: str, obj: ObjectRef
    ) -> str:
        """Return the search index that can rank ``vector_column``, or refuse.

        ``$vectorSearch`` names its index, and naming the wrong one fails at the
        server with a message about the index rather than about the field. So the
        index is chosen from what the deployment actually reported: it must be a
        vector index, and it must declare this field as its vector path.
        """
        if not self._atlas_vector_search:
            raise VectorSearchUnsupported(
                f"this MongoDB deployment does not have Atlas Vector Search — it "
                f"did not recognise the search-index listing that every Atlas "
                f"deployment answers. A self-hosted mongod has no vector search "
                f"at all, and composing one against it produces a server error "
                f"about an unrecognised pipeline stage that reads like a driver "
                f"bug. Let this connection search by words instead."
            )
        for index in indexes:
            if str(index.get("type") or "") != VECTOR_INDEX_TYPE:
                continue
            definition = index.get("latestDefinition") or index.get("definition") or {}
            for field in definition.get("fields") or []:
                if str((field or {}).get("path") or "") == vector_column:
                    name = str(index.get("name") or "")
                    if name:
                        return name
        raise VectorSearchUnsupported(
            f"this Atlas deployment has no vector search index declaring "
            f"{vector_column!r} as a vector path on {obj.name!r}, so there is "
            f"nothing to rank against. Create a vectorSearch index on that field "
            f"— the embeddings being stored is not enough on its own, because "
            f"$vectorSearch reads the index rather than the documents."
        )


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
            "[mongodb.vector] could not attach search metadata, so the caller "
            "cannot tell what kind of score it is holding",
            exc_info=True,
        )
    return response


__all__ = [
    "SCORE_KIND",
    "SCORE_KIND_SIMILARITY",
    "VECTOR_INDEX_TYPE",
    "MongoVectorSearchMixin",
    "attach_search_metadata",
]
