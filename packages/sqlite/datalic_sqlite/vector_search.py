"""Governed search by meaning on SQLite, through the sqlite-vec extension.

SQLite has no vector type of its own. ``vec_distance_cosine`` arrives with
sqlite-vec, a loadable extension, and whether it is there is a fact about one
*build* of SQLite plus one process — a Python built without
``enable_load_extension`` cannot load it at all, and plenty of distributions
ship exactly that. db-core therefore declares ``sqlite`` as having no vector
capability, and this driver corrects that upward only on the connections where
the extension actually answered.

The detection is why this cannot live anywhere shared: only the driver can ask
its own connection whether the function exists. It is asked once per connection
and remembered, the same way the full-text path remembers whether ``fts`` loaded.

WHEN IT IS NOT THERE
====================
The search is refused with :class:`VectorSearchUnsupported` rather than quietly
falling back to a lexical scan. A caller told "this connection cannot search by
meaning" can run the word search and say which one it ran; a caller handed a
word-search result labelled as a vector search learns nothing and believes
something false.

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
    VECTOR_NONE,
    VectorSearchUnsupported,
    check_query_vector,
    clamp_top_k,
    resolve_vector_scope,
    search_metadata,
)
from datalic_db_core.security import quote_identifier

from datalic_sqlite.text_search import attach_search_metadata

logger = logging.getLogger(__name__)

#: What kind of number the score column holds. The key db-core's vector protocol
#: documents, so a consumer reads one name rather than guessing per driver.
SCORE_KIND = "score_kind"

#: Cosine distance: 0 is identical, 2 is opposite. Smaller is better, which is
#: the opposite of the lexical score that shares this column.
SCORE_KIND_DISTANCE = "distance"

#: sqlite-vec's cosine-distance function. Named once so the composition below
#: reads as one thing rather than a string rebuilt in two places.
_COSINE_DISTANCE = "vec_distance_cosine"


def vector_literal(vector: Sequence[float]) -> str:
    """Render a query vector as a sqlite-vec vector literal.

    sqlite-vec accepts a JSON array in a text value, so the literal is the
    numbers between brackets inside ordinary SQLite quotes. Composed here, in
    the dialect's own package, because the connector ``execute`` seam has no
    parameter channel to bind through.

    Every element has already been checked to be a real number by
    :func:`check_query_vector`, so this is formatting rather than escaping.
    There is no string in a vector, and nothing here that could carry one.
    """
    body = ",".join(repr(float(v)) for v in vector)
    return f"'[{body}]'"


class SQLiteVectorSearchMixin:
    """Implements governed search by meaning for SQLite with sqlite-vec."""

    @property
    def VECTOR_SEARCH_MODE(self) -> str:  # noqa: N802 - a declared capability
        """What this particular connection can do for search by meaning.

        Read synchronously by a control plane before it plans, so it can only
        report what detection has already established. A connection nobody has
        searched on yet reports ``none``: the honest answer to "can this do it?"
        before anyone has asked the engine is "not as far as I know", and
        under-promising costs a fallback that still answers while
        over-promising produces a plan the connection cannot honour.
        """
        return (
            VECTOR_NATIVE
            if getattr(self, "_datalic_vec_available", None)
            else VECTOR_NONE
        )

    async def _load_sqlite_vec(self) -> None:
        """Try to load the sqlite-vec extension into this connection.

        Best effort, and silent about the ordinary cases. The extension may
        already be compiled into the build (nothing to load), the ``sqlite_vec``
        package may not be installed (nothing to load it from), or the Python
        build may refuse to load extensions at all. None of those is an error
        worth raising here — the probe in :meth:`_vec_available` is what decides,
        and it decides by asking the engine rather than by guessing.
        """
        conn = getattr(self, "_conn", None)
        if conn is None:
            return
        try:
            import sqlite_vec
        except ImportError:
            # Either the extension is compiled into this build, in which case
            # the probe finds it anyway, or it is genuinely absent.
            return
        await conn.enable_load_extension(True)
        try:
            await conn.load_extension(sqlite_vec.loadable_path())
        finally:
            # Left off again on the way out. A connection that can load
            # arbitrary shared libraries for the rest of its life is a much
            # larger capability than the one this method needed.
            await conn.enable_load_extension(False)

    async def _vec_available(self) -> bool:
        """Return True when this connection can compute a vector distance.

        Asked once per connection and remembered. The answer comes from calling
        the function rather than from a version string or a module list: a
        build that lists the extension and then fails to resolve the symbol is
        exactly the case a version check gets wrong.
        """
        cached = getattr(self, "_datalic_vec_available", None)
        if cached is not None:
            return bool(cached)
        available = False
        try:
            await self._load_sqlite_vec()
            await self.execute(f"SELECT {_COSINE_DISTANCE}('[1]', '[1]') AS d")
            available = True
        except Exception as e:  # noqa: BLE001 - reported, then refused honestly
            logger.warning(
                "[sqlite.vector] the sqlite-vec extension is unavailable on "
                "this connection, so searching by meaning will be refused "
                "rather than answered with a word search wearing its label: %s",
                e,
                exc_info=True,
            )
        self._datalic_vec_available = available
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
        if not await self._vec_available():
            raise VectorSearchUnsupported(
                "this SQLite connection does not have the sqlite-vec extension, "
                "so it cannot search by meaning. Install sqlite-vec for this "
                "build, or let this connection search by words."
            )

        from datalic_sqlite.access_policy import (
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
            dialect="sqlite",
        )

        projection = ", ".join(
            self._projection_term(c, scope.decision.column_mask(c))
            for c in scope.visible_columns
        )
        row_filters = scope.row_filters
        if subject is not None:
            row_filters = tuple(self._bind_subject(f, subject) for f in row_filters)

        distance = (
            f"{_COSINE_DISTANCE}("
            f"{quote_identifier(scope.vector_column)}, "
            f"{vector_literal(query_vector)})"
        )
        # The distance is computed in a subquery for the same reason the lexical
        # path composes its scoped read first: the row filters and the not-null
        # predicate then sit in one WHERE without repeating the function call,
        # and the score column carries the one name every consumer looks for.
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


__all__ = [
    "SCORE_KIND",
    "SCORE_KIND_DISTANCE",
    "SQLiteVectorSearchMixin",
    "vector_literal",
]
