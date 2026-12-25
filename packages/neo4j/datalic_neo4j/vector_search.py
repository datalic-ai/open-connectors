"""Governed search by meaning on Neo4j, through a vector index.

Neo4j ranks embeddings with ``db.index.vector.queryNodes``, a procedure that
reads a **vector index**. That is the fact this module is built around: without
an index there is nothing to query, and an index belongs to one database and one
(label, property) pair. Neo4j itself has no opinion about whether embeddings are
stored on a node — the property can be there, full of perfectly good vectors,
and the procedure will still refuse because no index covers it.

So this asks the database which indexes exist, keeps the answer for the life of
the connection, and picks the one that covers the label and property being
searched. A missing index is reported as exactly that, because the alternative is
a procedure error naming an index the caller never mentioned.

THE FILTER RUNS AFTER THE NEIGHBOUR SEARCH, AND THAT IS A REAL LIMITATION
========================================================================
``db.index.vector.queryNodes`` takes no filter. The policy's row filters are
therefore applied to what the procedure yields, which is still fully governed —
a row outside the filter never reaches the caller — but it costs *recall*: ask
for 20 neighbours in a graph where the caller may see a tenth of the nodes, and
most of those 20 are discarded. So when the policy carries row filters, this asks
the index for a larger pool and trims afterwards. Naming the trade-off is the
honest thing to do; pretending the engine pre-filters would not make it true.

WHAT THIS DOES NOT DO
=====================
It never computes an embedding. The caller arrives with a query vector; this
composes one read with it. Node properties are never sent anywhere to be
embedded, and there is no code path here that could.

THE SCORE IS A SIMILARITY, AND SAYS SO
======================================
The procedure yields ``score`` as a **similarity**: bigger is better, nearest
first is descending. The pgvector and DuckDB paths return a cosine *distance*,
where smaller is better, into the same score column. Calling this a distance
would invert every consumer that sorts on it, so the result states which kind it
is.
"""

from __future__ import annotations

import logging
import time
from typing import Any, Sequence

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    ObjectRef,
    QueryResponse,
    SCORE_COLUMN,
    SEARCH_VECTOR,
    SUBJECT_PLACEHOLDER,
    VECTOR_NATIVE,
    VECTOR_NONE,
    VectorSearchUnsupported,
    check_query_vector,
    clamp_top_k,
    resolve_subject,
    resolve_vector_scope,
    search_metadata,
)

from datalic_neo4j.access_policy import _quote_identifier

logger = logging.getLogger(__name__)

#: What kind of number the score column holds. The key db-core's vector protocol
#: documents, so a consumer reads one name rather than guessing per driver.
SCORE_KIND = "score_kind"

#: Bigger is better. The opposite of the cosine distance the SQL drivers put in
#: the same column, which is exactly why it is named.
SCORE_KIND_SIMILARITY = "similarity"

#: The index type Neo4j reports for an index the vector procedure can read.
VECTOR_INDEX_TYPE = "VECTOR"

#: How much bigger a pool to ask the index for when the policy filters rows.
#: The filter runs after the neighbour search, so without this a tenant holding a
#: small share of the graph would see most of its k neighbours discarded.
_FILTERED_POOL_MULTIPLIER = 10

#: The largest pool worth asking for. Beyond this the procedure is doing the work
#: of a scan, and a policy that filters this hard wants a database per tenant
#: rather than a bigger candidate list.
_MAX_POOL = 10_000


class Neo4jVectorSearchMixin:
    """Implements governed search by meaning for Neo4j."""

    #: The database's vector indexes, as it reported them. ``None`` means nobody
    #: has asked yet; an index is not created or dropped mid-session, and the
    #: listing is a real round trip.
    _vector_indexes: list[dict[str, Any]] | None = None

    @property
    def VECTOR_SEARCH_MODE(self) -> str:  # noqa: N802 - a declared capability
        """What this particular database can do for search by meaning.

        Defaults to none, which is also what db-core's shared table says about
        Neo4j, and for the same reason: a vector index is per database, and most
        graphs do not have one. A database that reports an index corrects this
        **upward** — the only direction that is safe, and the reason the shared
        table is conservative.
        """
        if not self._vector_indexes:
            return VECTOR_NONE
        return VECTOR_NATIVE

    async def detect_vector_search(self) -> list[dict[str, Any]]:
        """Return the database's vector indexes, asking it at most once."""
        if self._vector_indexes is None:
            try:
                self._vector_indexes = await self._list_vector_indexes()
            except VectorSearchUnsupported:
                raise
            except Exception as exc:  # noqa: BLE001 - re-raised with what to fix
                raise VectorSearchUnsupported(
                    f"this {self.database_type} database would not list its "
                    f"indexes, so whether it has a vector index cannot be "
                    f"established — refusing rather than calling a procedure "
                    f"that may not exist. Underlying error: {exc}"
                ) from exc
        return self._vector_indexes

    async def _list_vector_indexes(self) -> list[dict[str, Any]]:
        """Ask the database for its vector indexes, in Neo4j's ``SHOW INDEXES`` shape.

        Each entry carries ``name``, ``labelsOrTypes`` and ``properties``. A
        Bolt-family engine with a different catalog statement overrides this
        and normalises its rows to the same keys.
        """
        records = await self._run_query("SHOW INDEXES")
        return [
            dict(r)
            for r in (records or [])
            if str(r.get("type") or "").upper() == VECTOR_INDEX_TYPE
        ]

    def _vector_query_clause(self) -> str:
        """The Cypher that calls the vector index, yielding ``n`` and ``score``.

        ``score`` must be a similarity (bigger is nearer). Binds ``$index``,
        ``$pool`` and ``$vector``. Overridden per engine; the governed
        projection and filters around it are shared.
        """
        return (
            "CALL db.index.vector.queryNodes($index, $pool, $vector) "
            "YIELD node AS n, score "
        )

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
        """Return the nodes of ``obj`` nearest to ``vector``, governed by ``policy``.

        ``obj.name`` is the node label and ``vector_column`` the property holding
        the embeddings. The governance is the same projection and the same
        parameterised predicates this package composes for every read, so a
        denied property is never named in the ``RETURN`` and every row filter
        applies. On top of that the embedding property must be readable and
        unmasked, or the search is refused outright.
        """
        from datalic_neo4j.access_policy import (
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
            dialect="neo4j",
        )

        index_name = self._pick_vector_index(
            await self.detect_vector_search(), obj.name, scope.vector_column
        )

        bound_subject = resolve_subject(scope.row_filters, subject)
        params: dict[str, Any] = {}
        predicates: list[str] = []
        for index, raw in enumerate(scope.row_filters):
            prop, value = self._parse_row_filter(raw)
            if value == SUBJECT_PLACEHOLDER:
                if bound_subject is None:
                    raise AccessDenied(
                        "row filter is subject-templated (:subject) but no "
                        "subject was resolved for this request — refusing "
                        "rather than running the filter unbound (fail closed)"
                    )
                params["subject"] = bound_subject
                predicates.append(f"n.{_quote_identifier(prop)} = $subject")
            else:
                name = f"f{index}"
                params[name] = value
                predicates.append(f"n.{_quote_identifier(prop)} = ${name}")

        k = clamp_top_k(top_k)
        # A filtered search asks the index for more than it will return, because
        # the filter runs after the procedure and would otherwise eat most of the
        # result. An unfiltered one asks for exactly what it needs.
        pool = min(k * _FILTERED_POOL_MULTIPLIER, _MAX_POOL) if predicates else k

        projection = ", ".join(
            f"n.{_quote_identifier(prop)} AS {_quote_identifier(prop)}"
            for prop in scope.visible_columns
        )
        where = f"WITH n, score WHERE {' AND '.join(predicates)} " if predicates else ""
        cypher = (
            f"{self._vector_query_clause()}"
            f"{where}"
            f"RETURN {projection}, score AS {_quote_identifier(SCORE_COLUMN)} "
            # Descending: this is a similarity, and nearest is largest.
            f"ORDER BY score DESC LIMIT {k}"
        )
        params.update({"index": index_name, "pool": pool, "vector": query_vector})

        start = time.perf_counter()
        try:
            records = await self._run_query(cypher, **params)
        except Exception as exc:  # noqa: BLE001 - re-raised with what to fix
            raise VectorSearchUnsupported(
                f"searching {obj.name!r} by meaning failed. The commonest cause "
                f"is a width mismatch: the query vector has "
                f"{len(query_vector)} dimensions, and the {index_name!r} index "
                f"must be built for exactly that many, from the same embedding "
                f"model. Underlying error: {exc}"
            ) from exc
        elapsed = int((time.perf_counter() - start) * 1000)

        rows = [
            {key: self._serialize_value(value) for key, value in record.items()}
            for record in records[:k]
        ]
        response = QueryResponse(
            columns=list(rows[0].keys()) if rows else [],
            rows=rows,
            row_count=len(rows),
            execution_time_ms=elapsed,
            database_type=self.database_type,
            query=cypher,
            query_type="cypher",
        )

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

    @staticmethod
    def _pick_vector_index(
        indexes: Sequence[dict[str, Any]], label: str, vector_column: str
    ) -> str:
        """Return the vector index covering ``label`` and ``vector_column``, or refuse.

        The procedure names its index, and naming the wrong one fails with a
        message about the index rather than about the property. So the index is
        chosen from what the database actually reported.
        """
        for index in indexes:
            labels = index.get("labelsOrTypes") or []
            properties = index.get("properties") or []
            if label in labels and vector_column in properties:
                name = str(index.get("name") or "")
                if name:
                    return name
        raise VectorSearchUnsupported(
            f"this Neo4j database has no vector index on {label}.{vector_column}, "
            f"so there is nothing to rank against. The property holding "
            f"embeddings is not enough on its own — db.index.vector.queryNodes "
            f"reads an index, not the nodes. Create one for that label and "
            f"property, or let this connection search by words."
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
            "[neo4j.vector] could not attach search metadata, so the caller "
            "cannot tell what kind of score it is holding",
            exc_info=True,
        )
    return response


__all__ = [
    "SCORE_KIND",
    "SCORE_KIND_SIMILARITY",
    "VECTOR_INDEX_TYPE",
    "Neo4jVectorSearchMixin",
    "attach_search_metadata",
]
