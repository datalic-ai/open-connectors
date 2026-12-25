"""Governed full-text search on DuckDB, through its ``fts`` extension.

DuckDB's full-text search is an extension, not a built-in. It ships with the
distribution but has to be loaded, and a BM25 index has to be built for a table
before anything can be matched against it. Neither is something this driver can
assume — so the mode is *detected*, per connection, and a connection where the
extension will not load reports an unranked scan instead of pretending to rank.

That detection is exactly why this cannot live in a shared module: only the
driver can ask its own engine whether the extension is there.

The governance story is the same as every other read. The search runs inside the
policy-scoped projection, so the row filters apply, the masked columns come back
masked, and a masked column is never one of the columns matched against.
"""

from __future__ import annotations

import logging
from typing import Any, Sequence

from datalic_db_core.security import quote_identifier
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

#: The schema DuckDB's fts extension creates its index functions under, given a
#: table name. Named once so the composition below reads as one thing rather
#: than a string rebuilt in three places.
_FTS_SCHEMA = "fts_main_{table}"


def duckdb_string_literal(value: str) -> str:
    """Render ``value`` as a DuckDB string literal, safely.

    DuckDB follows the SQL standard: a single quote inside a literal is written
    twice. The escape happens here, in the dialect's own package, because this
    is the only place that knows the rule — and because the connector ``execute``
    seam has no parameter channel to bind through.

    A backslash is left alone deliberately: DuckDB does not treat it as an
    escape character inside a standard single-quoted literal, so doubling it
    would corrupt a user's search term rather than protect anything.
    """
    return "'" + value.replace("'", "''") + "'"


class DuckDBTextSearchMixin:
    """Implements the text-search port for DuckDB.

    Ranked when the ``fts`` extension loads and the table has an index; an
    honest unranked scan otherwise. The difference is reported in the result's
    metadata, never left for the caller to infer.
    """

    # The declared capability, read by a control plane before it plans.
    # Optimistic on purpose: DuckDB ships the extension, so `native` is right
    # for a normal deployment, and a connection where it will not load degrades
    # at execution time — which is visible — rather than being planned as unable
    # to search at all, which would remove the feature silently.
    TEXT_SEARCH_MODE = SEARCH_NATIVE

    async def _fts_available(self) -> bool:
        """Return True when this connection can load the fts extension.

        Asked once per connection and remembered. A failure is logged with its
        reason and the connection falls back to a scan: a search that quietly
        returned nothing because an extension was missing is far worse than a
        slower one that says it is unranked.
        """
        cached = getattr(self, "_datalic_fts_available", None)
        if cached is not None:
            return bool(cached)
        available = False
        try:
            # Straight to the client: execute() refuses INSTALL and LOAD on a
            # read-only connection, and these two statements are fixed text.
            await self.connect()
            await self._run_on_cursor(lambda cur: cur.execute("INSTALL fts"))
            await self._run_on_cursor(lambda cur: cur.execute("LOAD fts"))
            available = True
        except Exception as e:  # noqa: BLE001 - reported, then degraded honestly
            logger.warning(
                "[duckdb.search] the fts extension is unavailable on this "
                "connection, so searches will scan and report themselves as "
                "unranked: %s",
                e,
                exc_info=True,
            )
        self._datalic_fts_available = available
        return available

    async def _has_fts_index(self, obj: ObjectRef) -> bool:
        """Return True when an fts index already exists for this table."""
        schema = _FTS_SCHEMA.format(table=obj.name)
        try:
            response = await self.execute(
                "SELECT count(*) AS n FROM duckdb_schemas() "
                f"WHERE schema_name = {duckdb_string_literal(schema)}"
            )
        except Exception as e:  # noqa: BLE001 - absence is the safe assumption
            logger.warning(
                "[duckdb.search] could not check for an fts index on %s: %s",
                obj.name, e, exc_info=True,
            )
            return False
        rows = list(getattr(response, "rows", None) or [])
        if not rows:
            return False
        first = rows[0]
        value = first.get("n") if isinstance(first, dict) else first[0]
        return bool(value)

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
        """Search ``obj`` for ``query``, governed by ``policy``.

        Uses the BM25 index when the extension loaded and the table has one;
        otherwise runs the shared governed scan and marks the result unranked.
        """
        from datalic_duckdb.access_policy import (
            _SUPPORTED_AGGREGATION,
            _SUPPORTED_MASKS,
        )

        native = await self._fts_available() and await self._has_fts_index(obj)
        if not native:
            return await self._scan(
                obj, query, policy, available_columns,
                columns=columns, subject=subject, top_k=top_k,
                supported_masks=_SUPPORTED_MASKS,
                supported_aggregation=_SUPPORTED_AGGREGATION,
            )

        scope = resolve_search_scope(
            policy, obj, available_columns, columns,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="duckdb",
        )
        qualified = self._qualified_name(obj)
        projection = ", ".join(
            self._projection_term(c, scope.decision.column_mask(c))
            for c in scope.visible_columns
        )
        match_fn = f"{_FTS_SCHEMA.format(table=obj.name)}.match_bm25"
        row_filters = scope.row_filters
        if subject is not None:
            row_filters = tuple(self._bind_subject(f, subject) for f in row_filters)
        where = " AND ".join(
            [f"{SCORE_COLUMN} IS NOT NULL", *(f"({f})" for f in row_filters)]
        )
        # The score is computed in a subquery so the row filters and the score
        # predicate sit in one WHERE without repeating the function call — and
        # so the score column carries the one name every consumer looks for.
        sql = (
            f"SELECT * FROM ("
            f"SELECT {projection}, "
            f"{match_fn}(rowid, {duckdb_string_literal(query)}) AS {SCORE_COLUMN} "
            f"FROM {qualified}"
            f") WHERE {where} "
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

    async def _scan(
        self,
        obj: ObjectRef,
        query: str,
        policy: AccessPolicy,
        available_columns: Sequence[str],
        *,
        columns: Sequence[str] | None,
        subject: str | None,
        top_k: int,
        supported_masks,
        supported_aggregation,
    ) -> QueryResponse:
        """The governed, unranked scan — the honest answer with no index."""
        compose_scan, scan_metadata = _scan_helpers()
        sql, scope = compose_scan(
            obj, query, policy, available_columns,
            quote_identifier=self._quote_column,
            qualified_name=self._qualified_name(obj),
            columns=columns,
            subject=subject,
            top_k=top_k,
            bind_subject=self._bind_subject,
            supported_masks=supported_masks,
            supported_aggregation=supported_aggregation,
            dialect="duckdb",
            projection_term=self._projection_term,
            string_literal=duckdb_string_literal,
        )
        response = await self.execute(sql)
        return attach_search_metadata(response, scan_metadata(obj, scope))

    @staticmethod
    def _quote_column(column: str) -> str:
        """Quote a column name the way DuckDB does — ANSI double quotes."""
        return quote_identifier(column)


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
            "[duckdb.search] could not attach search metadata to the response, "
            "so the caller cannot tell a ranked result from an unranked one",
            exc_info=True,
        )
    return response
