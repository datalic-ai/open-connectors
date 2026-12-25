"""The ANSI-SQL scan fallback: honest search for engines with no search index.

Plenty of SQL engines have no full-text index — Redshift, ClickHouse, Trino,
Snowflake without Cortex, CockroachDB. They can still answer "which rows contain
this word", with a ``LIKE`` scan. That is genuinely useful and genuinely not
search: no stemming, no relevance, no ranking. So every result this helper
produces is marked unranked, and the surfaces above are required to say so.

This module is the one exception the dialect rule allows: it is explicitly the **ANSI SQL dialect**, not a cross-dialect translator. A
SQL driver opts in; SQL Server, MySQL, and BigQuery each decide for themselves
whether to use it verbatim or override it with their own primitive. Nothing
non-SQL may use it at all.

What it does not do is bypass the policy. The scan is composed inside the same
scoped read the driver would compose for any other query, so the row filters
apply and the masked columns come back masked — and a masked column is never one
of the columns scanned, because matching a query against a value the caller
cannot see would leak that value one yes-or-no answer at a time.
"""

from __future__ import annotations

from typing import Sequence

from datalic_db_core import (
    DEFAULT_TOP_K,
    MAX_TOP_K,
    AccessPolicy,
    ObjectRef,
    SEARCH_FALLBACK,
    SearchScope,
    clamp_top_k,
    resolve_search_scope,
    search_metadata,
)

# The row-limit bounds live in db-core: they are a policy about how much a
# search may return, not a fact about SQL, and the native paths in every driver
# need them too. Re-exported here so a caller that only imports this module
# still finds them.
__all_bounds__ = (DEFAULT_TOP_K, MAX_TOP_K)


def escape_like_term(term: str) -> str:
    """Escape the wildcards in a user's search term.

    ``%`` and ``_`` are wildcards in ``LIKE``, so a user searching for "50%" must
    not accidentally match every row. Backslash is escaped first, or escaping the
    wildcards would produce a dangling escape of its own.
    """
    return term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def compose_scan(
    obj: ObjectRef,
    query: str,
    policy: AccessPolicy,
    available_columns: Sequence[str],
    *,
    quote_identifier,
    qualified_name: str,
    columns: Sequence[str] | None = None,
    subject: str | None = None,
    top_k: int = DEFAULT_TOP_K,
    bind_subject=None,
    supported_masks=(),
    supported_aggregation=(),
    dialect: str | None = None,
    projection_term=None,
    string_literal,
    limit_clause=lambda n: f"LIMIT {n}",
) -> tuple[str, SearchScope]:
    """Compose a governed, unranked scan and return ``(sql, scope)``.

    The caller supplies the handful of things that are genuinely per-dialect and
    this composes the rest:

    * ``quote_identifier`` — ``"col"``, `` `col` ``, or ``[col]``;
    * ``projection_term`` — how a masked column is rendered;
    * ``string_literal`` — how this dialect renders a **string value** safely;
    * ``limit_clause`` — ``LIMIT n`` for most, ``TOP n`` on SQL Server,
      ``FETCH FIRST n ROWS ONLY`` on Oracle. A dialect that cannot express its
      limit as a trailing clause overrides this helper entirely.

    ABOUT ``string_literal``, BECAUSE IT DESERVES THE ATTENTION
    ==========================================================
    A search term is arbitrary text a user typed. The obviously correct thing is
    to bind it as a parameter — but the connector ``execute`` seam in this
    platform takes a query and nothing else; there is no parameter channel to
    bind through. So the term is rendered as a literal by the **driver**, which
    is the only place that knows how its dialect escapes one, and which already
    does exactly this for subject values in row filters.

    That makes ``string_literal`` the single most security-sensitive callable in
    this file. A driver's implementation must escape the dialect's quote
    character and refuse anything it cannot escape, and it must be tested with a
    term that tries to break out. A driver that later gains a real parameter
    channel should stop using this helper rather than pass a weaker escaper.

    Raises :class:`~datalic_db_core.AccessDenied` when the policy leaves nothing
    to search, rather than returning an empty result that would read as "nothing
    matched".
    """
    scope = resolve_search_scope(
        policy,
        obj,
        available_columns,
        columns,
        supported_masks=supported_masks,
        supported_aggregation=supported_aggregation,
        dialect=dialect,
    )

    if projection_term is None:
        def projection_term(column, mask):  # noqa: ANN001 - local default
            return quote_identifier(column)

    projection = ", ".join(
        projection_term(c, scope.decision.column_mask(c)) for c in scope.visible_columns
    )

    # One OR arm per searchable column. Case-insensitive by lowering both sides:
    # ILIKE is a Postgres extension, and this helper is the ANSI dialect.
    term = string_literal(f"%{escape_like_term(query.lower())}%")
    matches = " OR ".join(
        f"LOWER(CAST({quote_identifier(c)} AS VARCHAR)) LIKE {term}"
        for c in scope.search_columns
    )

    clauses = [f"({matches})"]
    row_filters = scope.row_filters
    if subject is not None and bind_subject is not None:
        row_filters = tuple(bind_subject(f, subject) for f in row_filters)
    clauses.extend(f"({f})" for f in row_filters)
    where = " AND ".join(clauses)

    sql = (
        f"SELECT {projection} FROM {qualified_name} "
        f"WHERE {where} {limit_clause(clamp_top_k(top_k))}"
    )
    return sql, scope


def scan_metadata(obj: ObjectRef, scope: SearchScope) -> dict:
    """The metadata a scan result carries: fallback mode, and never ranked."""
    return search_metadata(
        mode=SEARCH_FALLBACK,
        ranked=False,
        matched_columns=scope.search_columns,
        obj=obj,
    )


__all__ = [
    "DEFAULT_TOP_K",
    "MAX_TOP_K",
    "clamp_top_k",
    "compose_scan",
    "escape_like_term",
    "scan_metadata",
]
