"""Governed search by meaning on BigQuery, through ``ML.DISTANCE``.

BigQuery compares two arrays of numbers with a built-in function. There is no
extension to install, no index to build, and no per-project feature to switch
on — a vector index makes the same query faster on a large table, but the
answer does not depend on one existing. That makes the capability a fact about
the engine rather than about one project, so it is declared once here rather
than detected per connection. db-core declares ``bigquery`` conservatively
because the shared table cannot see a project; this driver knows better and
**corrects it upward**, which is the only direction the design allows.

WHY THE EMBEDDING COLUMN IS AN ARRAY
====================================
``ML.DISTANCE`` takes two ``ARRAY<FLOAT64>`` values, so the embedding column is
an array column rather than a dedicated type. Nothing about the governance
changes: it is still a column the policy can deny or mask, and denying or
masking it still refuses the search.

THE SCORE IS A DISTANCE, AND SAYS SO
====================================
Lexical search returns a relevance score where bigger is better. This returns a
cosine distance where **smaller** is better. They land in the same column, so
the result states which kind it is — a consumer that sorted a distance
descending would put the least relevant rows on top and have no way to notice.
"""

from __future__ import annotations

import logging
from typing import Any, Sequence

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

#: Cosine distance: 0 is identical, 2 is opposite. Smaller is better, which is
#: the opposite of the lexical score that shares this column.
SCORE_KIND_DISTANCE = "distance"

#: BigQuery's distance function and the metric it is asked for. Cosine because
#: embedding models are compared that way; fixed rather than taken from whatever
#: vector index happens to exist, since silently switching to Euclidean would
#: reorder the results without changing anything a caller could see.
_ML_DISTANCE = "ML.DISTANCE"
_COSINE = "'COSINE'"

#: The score column, backtick-quoted the way every other identifier in this
#: driver's composition is.
_SCORE = quote_identifier(SCORE_COLUMN, "`")


def vector_literal(vector: Sequence[float]) -> str:
    """Render a query vector as a BigQuery array literal.

    Composed here, in the dialect's own package, because the connector
    ``execute`` seam has no parameter channel to bind through.

    Every element has already been checked to be a real number by
    :func:`check_query_vector`, so this is formatting rather than escaping.
    There is no string in a vector, and nothing here that could carry one.
    """
    body = ",".join(repr(float(v)) for v in vector)
    return f"[{body}]"


class BigQueryVectorSearchMixin:
    """Implements governed search by meaning for BigQuery."""

    # The declared capability, read by a control plane before it plans. Native
    # because the distance function is part of the engine — there is nothing
    # per-connection to detect, so a property that could only ever return one
    # answer would be ceremony.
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
        from datalic_bigquery.access_policy import (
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
            dialect="bigquery",
        )

        projection = ", ".join(
            self._projection_term(c, scope.decision.column_mask(c))
            for c in scope.visible_columns
        )
        row_filters = scope.row_filters
        if subject is not None:
            row_filters = tuple(self._bind_subject(f, subject) for f in row_filters)

        distance = (
            f"{_ML_DISTANCE}("
            f"{quote_identifier(scope.vector_column, '`')}, "
            f"{vector_literal(query_vector)}, {_COSINE})"
        )
        # The distance is computed in a subquery so the row filters and the
        # not-null predicate sit in one WHERE without repeating the function
        # call, and so the score column carries the one name every consumer
        # looks for.
        where = " AND ".join(
            [f"{_SCORE} IS NOT NULL", *(f"({f})" for f in row_filters)]
        )
        sql = (
            f"SELECT * FROM ("
            f"SELECT {projection}, {distance} AS {_SCORE} "
            f"FROM {self._qualified_name(obj)}"
            f") AS _datalic_vector WHERE {where} "
            # Ascending: this is a distance, and nearest is smallest.
            f"ORDER BY {_SCORE} ASC LIMIT {clamp_top_k(top_k)}"
        )

        try:
            response = await self.execute(sql)
        except Exception as exc:  # noqa: BLE001 - re-raised with what to fix
            raise VectorSearchUnsupported(
                f"searching {obj.name!r} by meaning failed. The commonest cause "
                f"is a width mismatch: the query vector has "
                f"{len(query_vector)} dimensions, and "
                f"{scope.vector_column!r} must hold arrays of exactly that "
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


def attach_search_metadata(response: Any, metadata: dict) -> Any:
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
        response.native_metadata = dict(metadata)
    except Exception:  # noqa: BLE001 - a frozen response keeps its shape
        logger.warning(
            "[bigquery.vector] could not attach search metadata, so the caller "
            "cannot tell what kind of score it is holding",
            exc_info=True,
        )
    return response


__all__ = [
    "SCORE_KIND",
    "SCORE_KIND_DISTANCE",
    "BigQueryVectorSearchMixin",
    "attach_search_metadata",
    "vector_literal",
]
