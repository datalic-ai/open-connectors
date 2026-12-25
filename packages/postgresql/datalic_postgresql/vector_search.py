"""Governed search by meaning on PostgreSQL, through pgvector.

pgvector is an **extension**, and whether it is installed is a fact about one
particular database rather than about Postgres. db-core therefore declares
``postgresql`` as having no vector capability, and this driver corrects that
upward on the connections where the extension is actually there — which is the
only direction the design allows, and the reason the shared table is
conservative.

The correction is per connection and detected, never assumed: the connector
already probes for pgvector when it connects (``has_pgvector``), so this reuses
that answer rather than asking a second time and risking a different one.

The governance story is the same as every other read. The distance is composed
**inside** the policy-scoped projection, so row filters apply and masked columns
come back masked by construction — and the embedding column itself must be
readable and unmasked, or the search is refused outright.

THE OPERATOR, AND WHY IT IS FIXED
=================================
``<=>`` is cosine distance. Fixed rather than chosen from whatever index happens
to exist on the column, because this path is governed search rather than the
raw ``vector_search`` convenience: the caller's query vector came from an
embedding model, embedding models are compared by cosine similarity, and
silently switching to L2 because somebody built an L2 index would reorder the
results without changing anything a caller could see.
"""

from __future__ import annotations

import logging
from typing import Sequence

from datalic_db_core import (
    AccessPolicy,
    ObjectRef,
    QueryResponse,
    SCORE_COLUMN,
    SEARCH_VECTOR,
    VECTOR_NATIVE,
    VectorSearchUnsupported,
    check_query_vector,
    clamp_top_k,
    resolve_vector_scope,
    search_metadata,
)
from datalic_db_core.security import quote_identifier

logger = logging.getLogger(__name__)

#: What kind of number the score column holds. The key db-core's vector protocol
#: documents, so a consumer reads one name rather than guessing per driver.
SCORE_KIND = "score_kind"

#: Cosine distance: 0 is identical, 2 is opposite. Smaller is better — the
#: opposite of the lexical relevance score that shares this column.
SCORE_KIND_DISTANCE = "distance"

#: pgvector's cosine-distance operator.
_COSINE_DISTANCE = "<=>"


def vector_literal(vector: Sequence[float]) -> str:
    """Render a query vector as a pgvector literal.

    Composed here, in the dialect's own package, because the connector
    ``execute`` seam has no parameter channel to bind through — and because
    ``'[...]'::vector`` is Postgres's spelling, not anybody else's.

    Every element has already been checked to be a real number by
    :func:`check_query_vector`, so this is formatting rather than escaping.
    There is no string in a vector, and nothing here that could carry one.
    """
    body = ",".join(repr(float(v)) for v in vector)
    return f"'[{body}]'::vector"


class PostgreSQLVectorSearchMixin:
    """Implements governed search by meaning for PostgreSQL with pgvector."""

    @property
    def VECTOR_SEARCH_MODE(self) -> str:  # noqa: N802 - a declared capability
        """What this particular connection can do for search by meaning.

        A property rather than a class attribute, because the answer is a fact
        about one database. A class attribute would make every Postgres
        connection claim what only some of them can do, and the whole point of
        letting a driver correct db-core's table upward is that the driver
        checked.
        """
        from datalic_db_core import VECTOR_NONE

        return VECTOR_NATIVE if getattr(self, "has_pgvector", False) else VECTOR_NONE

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
        """Return the rows of ``obj`` nearest to ``vector``, governed by ``policy``.

        Refused before anything is composed when the extension is not there:
        a connection without pgvector cannot answer this, and saying so beats
        a syntax error naming an operator the reader has never heard of.
        """
        if not getattr(self, "has_pgvector", False):
            raise VectorSearchUnsupported(
                "this Postgres connection does not have the pgvector extension, "
                "so it cannot search by meaning. Install pgvector on the server, "
                "or let this connection search by words."
            )

        from datalic_postgresql.access_policy import (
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
            dialect="postgresql",
        )

        projection = ", ".join(
            self._projection_term(c, scope.decision.column_mask(c))
            for c in scope.visible_columns
        )
        row_filters = scope.row_filters
        if subject is not None:
            row_filters = tuple(self._bind_subject(f, subject) for f in row_filters)

        distance = (
            f"{quote_identifier(scope.vector_column)} {_COSINE_DISTANCE} "
            f"{vector_literal(query_vector)}"
        )
        # The distance is computed in a subquery so the row filters and the
        # not-null predicate sit in one WHERE without repeating the operator,
        # and so the score column carries the one name every consumer looks for.
        where = " AND ".join(
            [f"{SCORE_COLUMN} IS NOT NULL", *(f"({f})" for f in row_filters)]
        )
        sql = (
            f"SELECT * FROM ("
            f"SELECT {projection}, {distance} AS {SCORE_COLUMN} "
            f"FROM {self._qualified_name(obj)}"
            f") AS _datalic_vector WHERE {where} "
            # Ascending: this is a distance, and nearest is smallest.
            f"ORDER BY {SCORE_COLUMN} ASC LIMIT {clamp_top_k(top_k)}"
        )

        try:
            response = await self.execute(sql)
        except Exception as exc:  # noqa: BLE001 - re-raised with what to fix
            raise VectorSearchUnsupported(
                f"searching {obj.name!r} by meaning failed. The commonest cause "
                f"is a width mismatch: the query vector has "
                f"{len(query_vector)} dimensions, and "
                f"{scope.vector_column!r} must hold vectors of exactly that "
                f"width from the same embedding model. Underlying error: {exc}"
            ) from exc

        metadata = search_metadata(
            mode=SEARCH_VECTOR,
            ranked=True,
            matched_columns=[scope.vector_column],
            obj=obj,
        )
        # Smaller is better here, and the lexical score in the same column is
        # the other way round. A consumer that sorted this descending would put
        # the least relevant rows on top with no way to notice.
        metadata[SCORE_KIND] = SCORE_KIND_DISTANCE
        return _attach(response, metadata)


def _attach(response: object, metadata: dict) -> object:
    """Attach search metadata to a response without rebuilding it.

    ``native_metadata`` is the documented home for connector-specific detail, so
    the search block goes there rather than into a new field every consumer
    would have to learn about.
    """
    existing = getattr(response, "native_metadata", None)
    if isinstance(existing, dict):
        existing.update(metadata)
        return response
    try:
        response.native_metadata = dict(metadata)  # type: ignore[attr-defined]
    except Exception:  # noqa: BLE001 - a frozen response keeps its shape
        logger.warning(
            "[postgresql.vector] could not attach search metadata, so the "
            "caller cannot tell what kind of score it is holding",
            exc_info=True,
        )
    return response


__all__ = [
    "SCORE_KIND",
    "SCORE_KIND_DISTANCE",
    "PostgreSQLVectorSearchMixin",
    "vector_literal",
]
