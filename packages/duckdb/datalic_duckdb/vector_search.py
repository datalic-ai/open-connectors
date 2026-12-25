"""Governed search by meaning on DuckDB.

DuckDB computes distance between two lists of numbers as a built-in function —
no extension, no index, no server. That makes it the honest place to prove this
port: everything below runs against a real engine over real rows, and the
governance it claims can be exercised rather than argued about.

It also makes DuckDB the engine where the capability declaration matters most.
db-core declares ``duckdb`` as having no vector capability, because the shared
table only knows about the ``vss`` extension, which is a per-build fact. This
driver knows better and **corrects it upward** — which is exactly the direction
the design allows, and the reason the shared table is conservative.

WHAT IS NOT HERE
================
Any notion of computing an embedding. The caller arrives with a query vector
already; this composes one query with it. Row content is never sent anywhere to
be embedded, and there is no code path here that could.

THE SCORE IS A DISTANCE, AND SAYS SO
====================================
Lexical search returns a relevance score where bigger is better. This returns a
cosine distance where **smaller** is better. They land in the same column, so
the result states which kind it is — a consumer that sorted a distance
descending would put the least relevant rows on top and have no way to notice.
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

from datalic_duckdb.text_search import attach_search_metadata

logger = logging.getLogger(__name__)

#: What kind of number the score column holds. The key db-core's vector protocol
#: documents, so a consumer reads one name rather than guessing per driver.
SCORE_KIND = "score_kind"

#: Cosine distance: 0 is identical, 2 is opposite. Smaller is better, which is
#: the opposite of the lexical score that shares this column.
SCORE_KIND_DISTANCE = "distance"


def _vector_literal(vector: Sequence[float]) -> str:
    """Render a query vector as a DuckDB array literal.

    Composed here, in the dialect's own package, because the connector
    ``execute`` seam has no parameter channel to bind through — and because the
    cast syntax is DuckDB's, not anybody else's.

    Every element has already been checked to be a real number by
    :func:`check_query_vector`, so this is formatting rather than escaping.
    There is no string in a vector, and nothing here that could carry one.
    """
    body = ", ".join(repr(float(v)) for v in vector)
    return f"[{body}]::FLOAT[{len(vector)}]"


class DuckDBVectorSearchMixin:
    """Implements governed search by meaning for DuckDB."""

    # The declared capability, read by a control plane before it plans. Native
    # because the distance function is built in — no extension to load and no
    # index to build, so there is nothing per-connection to detect.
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
        """Return the rows of ``obj`` nearest to ``vector``, governed by ``policy``.

        The governance is not a second pass over the results — it is the same
        scoped projection every other read composes, so the row filters apply and
        the masked columns come back masked *by construction*. On top of that,
        :func:`resolve_vector_scope` refuses outright when the embedding column
        is denied or masked: ranking by distance in a column the caller may not
        read still tells them what is in it, and a masked embedding produces
        distances that are noise presented as relevance.
        """
        from datalic_duckdb.access_policy import (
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
            dialect="duckdb",
        )

        projection = ", ".join(
            self._projection_term(c, scope.decision.column_mask(c))
            for c in scope.visible_columns
        )
        row_filters = scope.row_filters
        if subject is not None:
            row_filters = tuple(self._bind_subject(f, subject) for f in row_filters)

        distance = (
            f"list_cosine_distance("
            f"{self._quote_column(scope.vector_column)}, "
            f"{_vector_literal(query_vector)})"
        )
        # The distance is computed in a subquery for the same reason the lexical
        # path does it: the row filters and the not-null predicate then sit in
        # one WHERE without repeating the function call, and the score column
        # carries the one name every consumer looks for.
        where = " AND ".join(
            [f"{SCORE_COLUMN} IS NOT NULL", *(f"({f})" for f in row_filters)]
        )
        sql = (
            f"SELECT * FROM ("
            f"SELECT {projection}, {distance} AS {SCORE_COLUMN} "
            f"FROM {self._qualified_name(obj)}"
            f") WHERE {where} "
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
        # Smaller is better here, and the lexical score in the same column is the
        # other way round. A consumer that sorted this descending would put the
        # least relevant rows on top with no way to notice.
        metadata[SCORE_KIND] = SCORE_KIND_DISTANCE
        return attach_search_metadata(response, metadata)


__all__ = ["SCORE_KIND", "SCORE_KIND_DISTANCE", "DuckDBVectorSearchMixin"]
