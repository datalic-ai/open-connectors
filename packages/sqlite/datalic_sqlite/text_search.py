"""Governed full-text search on SQLite, through FTS5.

SQLite's FTS5 is excellent and it is also opt-in: matching happens against a
*virtual table* that has to be created and populated, not against the base table.
So a search here is only ranked when such a table exists for the object; without
one, the driver runs the shared governed scan and says the result is unranked.

Detecting that is the reason this lives in the driver: only SQLite knows which
of its own tables are FTS5 virtual tables, and what they are called.

The governance story is the same as every other read. The search runs inside the
policy-scoped projection, so the row filters apply, the masked columns come back
masked, and a masked column is never one of the columns matched against.
"""

from __future__ import annotations

import logging
from typing import Any, Sequence

from datalic_db_core import (
    AccessPolicy,
    ObjectRef,
    QueryResponse,
    SCORE_COLUMN,
    clamp_top_k,
    SEARCH_NATIVE,
    resolve_search_scope,
    search_metadata,
)
from datalic_db_core.security import quote_identifier

logger = logging.getLogger(__name__)


def _scan_helpers():
    """Import the shared ANSI-SQL scan helper, lazily and on purpose.

    This driver's dependency set is deliberately small: an introspection-only
    consumer installs it to list tables and describe
    schemas, and must not be made to pull a library it will never call. The
    helper is only needed on the fallback path, so it is imported when that path
    runs — and a deployment that has not installed it gets a message naming the
    extra rather than an ImportError at connector-construction time.
    """
    try:
        from datalic_db_core.sql_text_search import compose_scan, scan_metadata
    except ImportError as exc:  # pragma: no cover - a packaging state, not a path
        raise RuntimeError(
            "governed text search without a native index needs the shared "
            "ANSI-SQL scan helper. Install this connector's `search` extra."
        ) from exc
    return compose_scan, scan_metadata

#: The naming convention this driver looks for: a table's FTS5 companion.
#: Stated once so a deployment knows exactly what to create for search to be
#: ranked, and so the lookup below is not a guess spread across the file.
FTS_TABLE = "{table}_fts"


def fts5_phrase(term: str) -> str:
    """Wrap a user's search term as an FTS5 *phrase*, not as query syntax.

    FTS5's MATCH argument is a small query language: ``-`` is NOT, ``*`` is a
    prefix, ``AND``/``OR``/``NEAR`` are operators, and a bare word is a token.
    Passing a user's raw text into it means their input is executed as a query —
    which at best makes ``aaa-111`` fail with "no such column: 111", and at
    worst lets a search box drive the matcher.

    Wrapping the term in double quotes makes FTS5 treat the whole thing as one
    phrase to find. A double quote inside is doubled, the same way a quote in a
    SQL literal is.
    """
    return '"' + term.replace('"', '""') + '"'


def sqlite_string_literal(value: str) -> str:
    """Render ``value`` as a SQLite string literal, safely.

    SQLite follows the SQL standard: a single quote inside a literal is written
    twice, and a backslash is an ordinary character. The escape lives here, in
    the dialect's own package, because this is the only place that knows the
    rule — and because the connector ``execute`` seam has no parameter channel
    to bind through.
    """
    return "'" + value.replace("'", "''") + "'"


class SQLiteTextSearchMixin:
    """Implements the text-search port for SQLite.

    Ranked through FTS5 when a companion virtual table exists; an honest
    unranked scan otherwise, with the difference reported in the result.
    """

    # SQLite ships FTS5 in virtually every build, so `native` is the honest
    # declaration for planning purposes. Whether a *given table* has an index is
    # a per-object question, answered at execution time.
    TEXT_SEARCH_MODE = SEARCH_NATIVE

    async def _fts_table_for(self, obj: ObjectRef) -> str | None:
        """Return the FTS5 companion table for ``obj``, or None.

        A table is only accepted when SQLite itself reports it as an FTS5
        virtual table. Matching on the name alone would let an ordinary table
        called ``tickets_fts`` be queried with ``MATCH``, which fails at runtime
        in a way that reads like a driver bug.
        """
        candidate = FTS_TABLE.format(table=obj.name)
        try:
            response = await self.execute(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = "
                f"{sqlite_string_literal(candidate)}"
            )
        except Exception as e:  # noqa: BLE001 - absence is the safe assumption
            logger.warning(
                "[sqlite.search] could not look for an FTS5 table for %s: %s",
                obj.name, e, exc_info=True,
            )
            return None
        rows = list(getattr(response, "rows", None) or [])
        if not rows:
            return None
        first = rows[0]
        definition = first.get("sql") if isinstance(first, dict) else first[0]
        if not definition or "fts5" not in str(definition).lower():
            return None
        return candidate

    async def search_text(
        self,
        obj: ObjectRef,
        query: str,
        policy: AccessPolicy,
        available_columns: Sequence[str],
        *,
        columns: Sequence[str] | None = None,
        subject: str | None = None,
        top_k: int = 20,
    ) -> QueryResponse:
        """Search ``obj`` for ``query``, governed by ``policy``."""
        from datalic_sqlite.access_policy import (
            _SUPPORTED_AGGREGATION,
            _SUPPORTED_MASKS,
        )

        fts_table = await self._fts_table_for(obj)
        if fts_table is None:
            compose_scan, scan_metadata = _scan_helpers()
            sql, scope = compose_scan(
                obj, query, policy, available_columns,
                quote_identifier=quote_identifier,
                qualified_name=self._qualified_name(obj),
                columns=columns,
                subject=subject,
                top_k=top_k,
                bind_subject=self._bind_subject,
                supported_masks=_SUPPORTED_MASKS,
                supported_aggregation=_SUPPORTED_AGGREGATION,
                dialect="sqlite",
                projection_term=self._projection_term,
                string_literal=sqlite_string_literal,
            )
            response = await self.execute(sql)
            return attach_search_metadata(response, scan_metadata(obj, scope))

        scope = resolve_search_scope(
            policy, obj, available_columns, columns,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="sqlite",
        )
        qualified = self._qualified_name(obj)
        projection = ", ".join(
            self._projection_term(c, scope.decision.column_mask(c))
            for c in scope.visible_columns
        )
        row_filters = scope.row_filters
        if subject is not None:
            row_filters = tuple(self._bind_subject(f, subject) for f in row_filters)
        scoped_where = " AND ".join(f"({f})" for f in row_filters)

        fts = quote_identifier(fts_table)
        # Qualified with the subquery alias: the FTS companion table carries the
        # same column names, so a bare name here is ambiguous and SQLite refuses
        # the statement outright.
        outer = ", ".join(f"p.{quote_identifier(c)}" for c in scope.visible_columns)
        # The policy-scoped read is composed first, as its own subquery, and the
        # FTS table is joined onto it by rowid. Composing it the other way — a
        # join with the projection inline — makes every bare column name
        # ambiguous across the two tables, and resolving that by qualifying
        # names would mean rewriting the masked expressions the policy layer
        # produced. This way the scoped read is used verbatim, which is the
        # whole point of having one.
        scoped = (
            f"SELECT rowid AS _datalic_rowid, {projection} FROM {qualified}"
        )
        if scoped_where:
            scoped = f"{scoped} WHERE {scoped_where}"
        # FTS5's `rank` orders ascending (lower is more relevant). It is negated
        # so the score this driver reports means what it means everywhere else —
        # higher is better — and a consumer never has to know which engine
        # produced it.
        sql = (
            f"SELECT {outer}, -m.rank AS {SCORE_COLUMN} "
            f"FROM ({scoped}) p "
            f"JOIN {fts} m ON m.rowid = p._datalic_rowid "
            f"WHERE {fts} MATCH {sqlite_string_literal(fts5_phrase(query))} "
            f"ORDER BY {SCORE_COLUMN} DESC LIMIT {clamp_top_k(top_k)}"
        )
        response = await self.execute(sql)
        return attach_search_metadata(
            response,
            search_metadata(
                mode=SEARCH_NATIVE,
                ranked=True,
                matched_columns=scope.search_columns,
                obj=obj,
            ),
        )


def attach_search_metadata(response: Any, metadata: dict) -> Any:
    """Attach the search metadata to a response without rebuilding it."""
    existing = getattr(response, "native_metadata", None)
    if isinstance(existing, dict):
        existing.update(metadata)
        return response
    try:
        response.native_metadata = dict(metadata)
    except Exception:  # noqa: BLE001 - a frozen response keeps its shape
        logger.warning(
            "[sqlite.search] could not attach search metadata to the response, "
            "so the caller cannot tell a ranked result from an unranked one",
            exc_info=True,
        )
    return response
