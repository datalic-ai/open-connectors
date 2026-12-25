"""Governed search by meaning on Oracle, through the 23ai ``VECTOR`` type.

Oracle grew a native vector type in 23ai. Everything before it — and every 19c
database still running the vast majority of Oracle estates — has no ``VECTOR``
type, no ``VECTOR_DISTANCE``, and nothing to fall back on. So whether a
connection can do this is a fact about one *server*, which is why db-core
declares ``oracle`` as having no vector capability and this driver corrects that
upward only where the server answered.

The detection calls the function rather than parsing a version banner. A banner
tells you what was installed; calling ``VECTOR_DISTANCE`` tells you what this
session can actually run, and the two differ often enough — a 23ai binary
serving a pluggable database in an older compatibility mode being the obvious
case — that the banner is not worth trusting.

WHEN IT IS NOT THERE
====================
The search is refused with :class:`VectorSearchUnsupported` rather than quietly
falling back to something else. A caller told "this connection cannot search by
meaning" can run a word search and say which one it ran; a caller handed another
kind of result under this label learns nothing and believes something false.

THE SCORE COLUMN HAS TO BE QUOTED HERE
======================================
Oracle's unquoted identifiers must start with a letter, and the score column
every consumer looks for starts with an underscore. Left unquoted the statement
is a syntax error; quoted, Oracle keeps the name exactly as written, which is
the name the metadata promises.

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
    VECTOR_NONE,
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

#: Oracle's distance function and the metric it is asked for. Cosine because
#: embedding models are compared that way; fixed rather than taken from whatever
#: vector index happens to exist, since silently switching to Euclidean would
#: reorder the results without changing anything a caller could see.
_VECTOR_DISTANCE = "VECTOR_DISTANCE"
_COSINE = "COSINE"

#: The score column, quoted. Oracle folds unquoted identifiers to upper case and
#: refuses one that starts with an underscore outright, so this name only
#: survives the round trip in quotes.
_SCORE = quote_identifier(SCORE_COLUMN)


def vector_literal(vector: Sequence[float]) -> str:
    """Render a query vector as an Oracle ``VECTOR`` constructor call.

    Composed here, in the dialect's own package, because the connector
    ``execute`` seam has no parameter channel to bind through — and because
    ``VECTOR('[...]')`` is Oracle's spelling, not anybody else's.

    Every element has already been checked to be a real number by
    :func:`check_query_vector`, so this is formatting rather than escaping.
    There is no string in a vector, and nothing here that could carry one.
    """
    body = ",".join(repr(float(v)) for v in vector)
    return f"VECTOR('[{body}]')"


class OracleVectorSearchMixin:
    """Implements governed search by meaning for Oracle 23ai."""

    @property
    def VECTOR_SEARCH_MODE(self) -> str:  # noqa: N802 - a declared capability
        """What this particular connection can do for search by meaning.

        Read synchronously by a control plane before it plans, so it can only
        report what detection has already established. A connection nobody has
        searched on yet reports ``none``: the honest answer to "can this do it?"
        before anyone has asked the server is "not as far as I know", and
        under-promising costs a fallback that still answers while
        over-promising produces a plan the connection cannot honour.
        """
        return (
            VECTOR_NATIVE
            if getattr(self, "_datalic_vector_available", None)
            else VECTOR_NONE
        )

    async def _vector_available(self) -> bool:
        """Return True when this server can compute a vector distance.

        Asked once per connection and remembered. A one-element vector is
        enough: the question is whether the type and the function exist at all,
        not how wide anything is.
        """
        cached = getattr(self, "_datalic_vector_available", None)
        if cached is not None:
            return bool(cached)
        available = False
        try:
            await self.execute(
                f"SELECT {_VECTOR_DISTANCE}(VECTOR('[1]'), VECTOR('[1]'), "
                f"{_COSINE}) AS d FROM dual"
            )
            available = True
        except Exception as e:  # noqa: BLE001 - reported, then refused honestly
            logger.warning(
                "[oracle.vector] this server cannot run VECTOR_DISTANCE, which "
                "means it is not 23ai or is not running in a mode that exposes "
                "the vector type, so searching by meaning will be refused "
                "rather than answered with something else wearing its label: %s",
                e,
                exc_info=True,
            )
        self._datalic_vector_available = available
        return available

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
        if not await self._vector_available():
            raise VectorSearchUnsupported(
                "this Oracle connection cannot run VECTOR_DISTANCE, so it "
                "cannot search by meaning. The vector type arrived in 23ai; "
                "on an older server, let this connection search by words."
            )

        from datalic_oracle.access_policy import (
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
            dialect="oracle",
        )

        projection = ", ".join(
            self._projection_term(c, scope.decision.column_mask(c))
            for c in scope.visible_columns
        )
        row_filters = scope.row_filters
        if subject is not None:
            row_filters = tuple(self._bind_subject(f, subject) for f in row_filters)

        distance = (
            f"{_VECTOR_DISTANCE}("
            f"{quote_identifier(scope.vector_column)}, "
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
            f") WHERE {where} "
            # Ascending: this is a distance, and nearest is smallest.
            f"ORDER BY {_SCORE} ASC "
            # Oracle has no LIMIT. ROWNUM is not a substitute either — it is
            # assigned before the ORDER BY runs, so it would cap an arbitrary
            # set of rows and then sort those.
            f"FETCH FIRST {clamp_top_k(top_k)} ROWS ONLY"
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
            "[oracle.vector] could not attach search metadata, so the caller "
            "cannot tell what kind of score it is holding",
            exc_info=True,
        )
    return response


__all__ = [
    "SCORE_KIND",
    "SCORE_KIND_DISTANCE",
    "OracleVectorSearchMixin",
    "attach_search_metadata",
    "vector_literal",
]
