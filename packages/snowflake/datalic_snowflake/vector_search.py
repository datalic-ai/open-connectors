"""Governed search by meaning on Snowflake, through its ``VECTOR`` type.

Snowflake stores vectors natively and compares them with a built-in function —
no extension to install, no index to build, no per-account feature to switch on.
That makes the capability a fact about the engine rather than about one
deployment, so it is declared once here rather than detected per connection.
db-core declares ``snowflake`` conservatively because the shared table cannot
see an account; this driver knows better and **corrects it upward**, which is
the only direction the design allows.

THE SCORE IS A SIMILARITY, NOT A DISTANCE
=========================================
This is the one thing about this driver that is different from every other
vector implementation in the platform, and it is the thing most likely to be
got wrong by someone copying one of them.

Snowflake spells the comparison ``VECTOR_COSINE_SIMILARITY``, and a similarity
runs the other way from a distance: 1 is identical, -1 is opposite, and
**bigger is better**. So the ordering here is descending, and the result says
its score is a similarity rather than pretending to be a distance. Reporting it
as a distance would be a lie a consumer could not catch — the numbers are
plausible either way, and the only symptom would be that the most relevant rows
quietly stopped coming first.

Snowflake does have ``VECTOR_COSINE_DISTANCE``, and using it would have made
this file look like the others. It is deliberately not used: the honest thing is
for the driver to report what the engine natively computes, and for the score
kind to carry the difference, because the next engine to be added may have only
one of the two and the port has to survive that.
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

#: Cosine similarity: 1 is identical, -1 is opposite. **Bigger is better** —
#: the opposite of the cosine distance the other vector drivers report into this
#: same column, which is exactly why the kind is stated rather than assumed.
SCORE_KIND_SIMILARITY = "similarity"

#: Snowflake's cosine comparison. Named once so the composition below reads as
#: one thing rather than a string rebuilt in two places.
_COSINE_SIMILARITY = "VECTOR_COSINE_SIMILARITY"

#: The score column, quoted. Snowflake folds unquoted identifiers to UPPERCASE,
#: and the name every consumer looks for is lower case — unquoted it would come
#: back as something else and the metadata would be describing a column that is
#: not in the result.
_SCORE = quote_identifier(SCORE_COLUMN)


def vector_literal(vector: Sequence[float]) -> str:
    """Render a query vector as a Snowflake ``VECTOR`` literal.

    Snowflake needs both the element type and the width in the cast, so the
    width comes from the vector itself rather than from a caller who might have
    a different one in mind. Composed here, in the dialect's own package,
    because the connector ``execute`` seam has no parameter channel to bind
    through.

    Every element has already been checked to be a real number by
    :func:`check_query_vector`, so this is formatting rather than escaping.
    There is no string in a vector, and nothing here that could carry one.
    """
    body = ",".join(repr(float(v)) for v in vector)
    return f"[{body}]::VECTOR(FLOAT, {len(vector)})"


class SnowflakeVectorSearchMixin:
    """Implements governed search by meaning for Snowflake."""

    # The declared capability, read by a control plane before it plans. Native
    # because the vector type and its comparison functions are part of the
    # engine — there is no extension to load and nothing per-connection to
    # detect, so a property that could only ever return one answer would be
    # ceremony.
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
        """Return the rows of ``obj`` most similar to ``vector``, governed by ``policy``.

        The governance is not a second pass over the results — it is the same
        scoped projection every other read composes, so the row filters apply and
        the masked columns come back masked *by construction*. On top of that,
        :func:`resolve_vector_scope` refuses outright when the embedding column
        is denied or masked: ranking by similarity in a column the caller may not
        read still tells them what is in it, and a masked embedding produces
        scores that are noise presented as relevance.
        """
        from datalic_snowflake.access_policy import (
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
            dialect="snowflake",
        )

        projection = ", ".join(
            self._projection_term(c, scope.decision.column_mask(c))
            for c in scope.visible_columns
        )
        row_filters = scope.row_filters
        if subject is not None:
            row_filters = tuple(self._bind_subject(f, subject) for f in row_filters)

        similarity = (
            f"{_COSINE_SIMILARITY}("
            f"{quote_identifier(scope.vector_column)}, "
            f"{vector_literal(query_vector)})"
        )
        # The similarity is computed in a subquery so the row filters and the
        # not-null predicate sit in one WHERE without repeating the function
        # call, and so the score column carries the one name every consumer
        # looks for.
        where = " AND ".join(
            [f"{_SCORE} IS NOT NULL", *(f"({f})" for f in row_filters)]
        )
        sql = (
            f"SELECT * FROM ("
            f"SELECT {projection}, {similarity} AS {_SCORE} "
            f"FROM {self._qualified_name(obj)}"
            f") AS _datalic_vector WHERE {where} "
            # Descending: this is a similarity, not a distance. Most similar is
            # largest, and ascending here would put the least relevant rows on
            # top while still looking like a working search.
            f"ORDER BY {_SCORE} DESC LIMIT {clamp_top_k(top_k)}"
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
        # Bigger is better here, and smaller is better on every driver that
        # reports a distance into this same column. A consumer that assumed a
        # distance would rank the least relevant rows first with no way to
        # notice, so the kind is stated rather than left to be inferred.
        metadata[SCORE_KIND] = SCORE_KIND_SIMILARITY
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
            "[snowflake.vector] could not attach search metadata, so the "
            "caller cannot tell that this score is a similarity rather than "
            "the distance the other drivers report",
            exc_info=True,
        )
    return response


__all__ = [
    "SCORE_KIND",
    "SCORE_KIND_SIMILARITY",
    "SnowflakeVectorSearchMixin",
    "attach_search_metadata",
    "vector_literal",
]
