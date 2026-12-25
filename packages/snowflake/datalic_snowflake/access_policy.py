"""Snowflake access-policy enforcement — the ``SupportsAccessPolicy`` impl.

Folds a :class:`~datalic_db_core.AccessPolicy` into a native Snowflake SQL
read: the column mask becomes the ``SELECT`` projection, the policy's row
filters become the ``WHERE`` predicate. All dialect SQL + identifier quoting
lives here — datalic-db-core never composes SQL.

Snowflake dialect notes:

- Identifiers are quoted with double quotes (ANSI style), the same
  convention the connector's ``list_tables`` / ``get_column_stats`` /
  paging composition already uses. Quoting matters doubly here because
  Snowflake folds *unquoted* identifiers to UPPERCASE — quoting
  preserves the case-sensitive form Snowflake actually stores, which is
  the form ``INFORMATION_SCHEMA`` returns and ``list_tables`` emits.
  Names pass through as given; no case folding is invented here.
- Objects qualify with up to three parts. When a database is known the
  scoped ``SELECT`` reads ``"DB"."SCHEMA"."TABLE"`` (the same fully
  qualified form ``list_tables`` returns); otherwise ``"SCHEMA"."TABLE"``.

Two guarantees the emitted statement upholds:

- **Column mask.** Only columns the policy allows appear in the projection. A
  denied column is never named in the ``SELECT`` — it cannot leave the driver.
  The projection is an explicit column list, never ``SELECT *`` (a ``*`` would
  return denied columns).
- **Row filter.** Every ``row_filters`` entry is AND-ed into the ``WHERE``
  clause, each wrapped in parentheses so operator precedence can't let one
  filter's ``OR`` widen another. Row filters are SQL boolean expressions
  authored by the policy source (admin-configured, like a Snowflake row
  access policy body) — they are trusted policy, not user input, and are
  emitted verbatim.

Fail-closed: a denied read (or one whose every column is masked) raises
:class:`~datalic_db_core.AccessDenied` from
:func:`~datalic_db_core.resolve_read_scope` — no SQL is emitted.

The module also implements ``execute_scoped``, the seam a governed caller
uses to run an *arbitrary* native read with every scoped object resolved
through its policy-scoped SELECT (the string ``apply_access_policy``
composes) instead of the base table. The Snowflake mechanism is CTE
shadowing: each scoped object becomes a leading CTE named after the
object's leaf name, so every unqualified reference in the query resolves
to the scoped source. Query shapes CTE shadowing cannot cover are refused
with ``ValueError`` — never rewritten.
"""

from __future__ import annotations

import re
from typing import Mapping, Sequence

from datalic_db_core import (
    AccessPolicy,
    Action,
    AccessPolicyPort,
    MaskStyle,
    ObjectRef,
    QueryResponse,
    resolve_read_scope,
    resolve_subject,
)
from datalic_db_core.security import quote_identifier, validate_identifier


# Whole-token match for the ':subject' placeholder inside a row-filter
# template. Mirrors db-core's placeholder semantics exactly (the same
# lookaround boundaries ``filter_requires_subject`` matches with), so the
# two sides agree on what counts as the placeholder: ``:subject_kind``,
# ``:subjectX``, or a word ending in ``:subject`` never bind.
_SUBJECT_PLACEHOLDER_RE = re.compile(r"(?<![A-Za-z0-9_]):subject(?![A-Za-z0-9_])")


# A leading WITH RECURSIVE cannot take our scoped CTE list merged in front
# of it (RECURSIVE binds the whole WITH clause; naive merging composes
# invalid SQL), so execute_scoped refuses that shape outright. Snowflake
# supports RECURSIVE with the same leading-keyword grammar as Postgres.
_WITH_RECURSIVE_RE = re.compile(r"\s*WITH\s+RECURSIVE\b", re.IGNORECASE)

# A query that already opens its own CTE list: our scoped CTEs merge in
# front of it (WITH <scoped...>, <original ctes...> <original body>).
_LEADING_WITH_RE = re.compile(r"\s*WITH\b", re.IGNORECASE)


# The dialect's system namespaces: catalogs/objects that are never in
# the driver's object listing, so the governed object scan alone cannot
# block them — a query touching only these would run unscoped and could
# reveal objects the access policy hides. The governed exec path refuses
# any payload referencing them (shared check:
# datalic_db_core.assert_no_denied_namespaces).
GOVERNED_DENIED_NAMESPACES: tuple = (
    "information_schema",
    "snowflake",
    "account_usage",
)


# This dialect does not render the aggregate-only permission tier.
# Snowflake could express GROUP BY / HAVING, but its aggregate-only
# rendering is not implemented here.
# The empty set is the fail-closed answer: `resolve_read_scope` refuses an
# aggregate grant rather than serving the raw rows the grant withholds. A
# dialect gains the tier only by explicitly declaring it can render one.
_SUPPORTED_AGGREGATION: frozenset = frozenset()


# Every mask style this dialect can render.
_ALL = frozenset(MaskStyle)

# The mask styles this dialect can render inside its own SELECT projection.
# Snowflake spells the hash ``SHA2`` and casts with ``::``.
#
# A style absent from this set is REFUSED by `resolve_read_scope` before any
# SQL is composed — the driver never emits the raw column in place of a mask it
# cannot render (fail closed). Declaring the set explicitly is the point: an
# undeclared driver refuses every masked policy while the author is told only
# that access was denied, never that a mask caused it.
_SUPPORTED_MASKS = _ALL


class SnowflakeAccessPolicyMixin(AccessPolicyPort):
    """Implements ``SupportsAccessPolicy`` for Snowflake.

    Overrides :meth:`apply_access_policy` with native SQL composition; inherits
    the fail-loud ``NotImplementedError`` default only as documentation of the
    seam it fills.
    """

    # Exposed for the governed exec path's system-namespace refusal.
    governed_denied_namespaces = GOVERNED_DENIED_NAMESPACES

    def apply_access_policy(
        self,
        obj: ObjectRef,
        policy: AccessPolicy,
        available_columns: Sequence[str],
        action: Action = Action.READ,
        subject: str | None = None,
    ) -> str:
        """Return a native SQL ``SELECT`` scoped by ``policy`` for ``obj``.

        The projection lists only the policy-visible columns (double-quoted,
        case preserved — Snowflake would uppercase them unquoted); the
        ``WHERE`` clause AND-s every row filter. ``subject`` is the
        per-request tenant value bound into ``:subject`` row-filter
        templates as a quoted SQL literal (``tenant_id = :subject`` +
        subject ``42`` → ``(tenant_id = '42')``). Raises
        :class:`~datalic_db_core.AccessDenied` when the policy forbids the
        read, masks every column, a templated filter has no subject to
        bind, or the subject fails validation — no SQL is produced in any
        of those cases (fail-closed).
        """
        # Shared, dialect-agnostic gate: evaluates the policy, materializes the
        # visible columns, and raises AccessDenied (fail-closed) on a denied
        # action or a fully-masked object. The masking logic is defined once in
        # db-core so every SQL dialect agrees on it.
        decision, visible = resolve_read_scope(
            policy, obj, available_columns, action,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="snowflake",
        )

        # Shared subject gate (db-core): raises AccessDenied when a filter is
        # templated but no subject arrived, or the subject fails the strict
        # value allow-list. Returns None when no filter needs a subject — a
        # provided-but-unused subject binds nothing, and non-templated
        # filters pass through byte-for-byte unchanged.
        bound_subject = resolve_subject(decision.row_filters, subject)
        row_filters = decision.row_filters
        if bound_subject is not None:
            row_filters = tuple(
                self._bind_subject(f, bound_subject) for f in row_filters
            )

        qualified = self._qualified_name(obj)
        projection = ", ".join(
            self._projection_term(c, decision.column_mask(c)) for c in visible
        )

        sql = f"SELECT {projection} FROM {qualified}"

        where = self._row_filter_clause(row_filters)
        if where:
            sql = f"{sql} WHERE {where}"
        return sql

    @staticmethod
    def _projection_term(column: str, mask: "MaskStyle | None") -> str:
        """Render one projected column, applying its mask if any.

        An unmasked column is emitted as its quoted identifier. A masked column
        becomes a native expression aliased back to the column name, so only
        the transformed value ever leaves the driver while the column keeps its
        name (joins and grouping on the masked column still resolve).

        Dialect SQL lives here, never in datalic-db-core. Snowflake spells the hash ``SHA2`` and casts with ``::``.
        """
        quoted = quote_identifier(column)
        if mask is None:
            return quoted
        if mask is MaskStyle.REDACT:
            return f"'***' AS {quoted}"
        if mask is MaskStyle.NULL:
            return f"NULL AS {quoted}"
        if mask is MaskStyle.LAST4:
            return f"'****' || RIGHT({quoted}::string, 4) AS {quoted}"
        if mask is MaskStyle.HASH:
            return f"SHA2({quoted}::string, 256) AS {quoted}"
        # Exhaustive dispatch: an unknown or undeclared style must never fall
        # through to the raw column — that would leak the value the mask exists
        # to hide. `resolve_read_scope` refuses an undeclared style first, so
        # reaching here is a driver bug.
        raise ValueError(f"unsupported snowflake mask style: {mask}")

    async def execute_scoped(
        self,
        query: str,
        scopes: Mapping[str, str],
        *,
        max_rows: int = 1000,
    ) -> QueryResponse:
        """Run ``query`` with every scoped object read through its scoped SELECT.

        ``scopes`` maps an object's listed name (as ``list_tables`` returns
        it — ``ORDERS``, ``PUBLIC.ORDERS``, ``"PUBLIC"."ORDERS"``, or the
        three-part ``"DB"."PUBLIC"."ORDERS"``) to the policy-scoped SELECT
        this driver's own :meth:`apply_access_policy` composed for it. Each
        scope becomes a leading CTE named with the object's quoted leaf
        name (case preserved, matching the listed form — an unquoted
        reference in the query folds to UPPERCASE and resolves to the CTE
        exactly when the listed name is the uppercase form Snowflake
        stores by default), so every *unqualified* reference to the object
        resolves to the CTE — the masked columns never leave the driver
        and every row filter applies.

        Shapes CTE shadowing cannot cover are refused with ``ValueError``
        (fail closed), never rewritten:

        - the query text references a scoped object through a *qualified*
          name (``PUBLIC.ORDERS``, ``"PUBLIC"."ORDERS"``, or the
          three-part ``DB.PUBLIC.ORDERS`` — any ``<qualifier>.<leaf>``
          token, plain or quoted, case-insensitive): a qualified
          reference resolves to the base table, bypassing the CTE shadow;
        - the query already starts with ``WITH RECURSIVE``: merging our CTE
          list in front composes invalid SQL;
        - two scopes collapse to the same leaf name: the CTE list would be
          ambiguous about which scoped source shadows that name.

        The composed statement runs through the normal :meth:`execute` path
        (read-only guard, ``max_rows`` truncation) and its
        :class:`~datalic_db_core.QueryResponse` is returned unchanged.
        """
        if not isinstance(query, str):
            raise ValueError("Snowflake requires SQL query string")
        if not scopes:
            # Nothing constrained — the scoped read equals a plain read.
            return await self.execute(query, max_rows=max_rows)

        if _WITH_RECURSIVE_RE.match(query):
            raise ValueError(
                "Scoped execution cannot cover a query starting with "
                "WITH RECURSIVE: merging the policy-scoped CTE list in "
                "front of a recursive WITH composes invalid SQL — "
                "refusing (fail closed). Rewrite the query without a "
                "leading WITH RECURSIVE."
            )

        seen_leaves: dict[str, str] = {}
        cte_parts: list[str] = []
        for listed_name, scoped_sql in scopes.items():
            leaf = self._scope_leaf(listed_name)
            qualified = self._find_qualified_reference(query, leaf)
            if qualified:
                raise ValueError(
                    f"Scoped execution cannot cover a qualified reference "
                    f"to a scoped object: the query mentions "
                    f"{qualified.strip()!r}, which resolves to the base "
                    f"table and bypasses the CTE shadow for "
                    f"{listed_name!r} — refusing (fail closed). Reference "
                    f"the object by its unqualified name ({leaf!r})."
                )
            prior = seen_leaves.get(leaf.lower())
            if prior is not None:
                raise ValueError(
                    f"Scoped objects {prior!r} and {listed_name!r} share "
                    f"the leaf name {leaf!r}: a single CTE cannot shadow "
                    f"both — refusing (fail closed)."
                )
            seen_leaves[leaf.lower()] = listed_name
            # quote_identifier validates the leaf and raises on anything
            # unquotable — a malformed scope key fails closed here.
            cte_parts.append(f"{quote_identifier(leaf)} AS ({scoped_sql})")

        ctes = ", ".join(cte_parts)
        body = query.rstrip("; \n\t")
        leading_with = _LEADING_WITH_RE.match(body)
        if leading_with:
            composed = f"WITH {ctes}, {body[leading_with.end():].lstrip()}"
        else:
            composed = f"WITH {ctes} {body.lstrip()}"
        return await self.execute(composed, max_rows=max_rows)

    # ------------------------------------------------------------------
    # Scoped-execution helpers (leaf parsing + qualified-reference scan)
    # ------------------------------------------------------------------

    @staticmethod
    def _scope_leaf(listed_name: str) -> str:
        """Leaf (post-last-dot) part of a listed object name, unquoted.

        Handles the shapes ``list_tables`` consumers pass around:
        ``ORDERS``, ``PUBLIC.ORDERS``, the quoted qualified form
        ``"PUBLIC"."ORDERS"``, and Snowflake's three-part
        ``"DB"."PUBLIC"."ORDERS"``.
        """
        leaf = listed_name.split(".")[-1].strip()
        if len(leaf) >= 2 and leaf.startswith('"') and leaf.endswith('"'):
            leaf = leaf[1:-1]
        return leaf

    @staticmethod
    def _find_qualified_reference(query: str, leaf: str) -> str | None:
        """First ``<qualifier>.<leaf>`` token in ``query``, or ``None``.

        Case-insensitive token scan covering plain and quoted spellings of
        both sides (``PUBLIC.ORDERS``, ``"PUBLIC"."ORDERS"``,
        ``PUBLIC."ORDERS"``, ``"PUBLIC".ORDERS``). A three-part reference
        (``DB.PUBLIC.ORDERS``) matches through its trailing
        ``<schema>.<leaf>`` pair, so Snowflake's database-qualified form
        is refused by the same scan. Deliberately broad — any qualifier
        counts, because a qualified reference always resolves to a base
        object rather than the shadowing CTE. Over-matching (e.g. a
        column that happens to share the leaf name, referenced through a
        row alias) refuses a query that could have run; that errs on the
        fail-closed side. The SQL is never parsed or rewritten.
        """
        escaped = re.escape(leaf)
        pattern = re.compile(
            rf'(?:"[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)\s*\.\s*'
            rf'(?:"{escaped}"|{escaped}\b)',
            re.IGNORECASE,
        )
        match = pattern.search(query)
        return match.group(0) if match else None

    # ------------------------------------------------------------------
    # Native composition helpers (Snowflake dialect — quoting + WHERE)
    # ------------------------------------------------------------------

    def _qualified_name(self, obj: ObjectRef) -> str:
        """Build the quoted, fully qualified identifier for ``obj``.

        Follows the connector's ``list_tables`` convention: three-part
        ``"DB"."SCHEMA"."TABLE"`` when a database is known (from the
        object or the connector's session), two-part ``"SCHEMA"."TABLE"``
        otherwise. The schema falls back to the connection's default when
        the object carries none, matching how the row-write path
        qualifies a table. Every part is double-quoted so Snowflake keeps
        it case-sensitive instead of folding it to UPPERCASE.
        """
        schema = obj.schema or getattr(self, "_schema", None)
        database = (
            obj.database
            or getattr(self, "_database", None)
            or getattr(self, "config", {}).get("database")
        )
        validate_identifier(obj.name, "table name")
        parts: list[str] = []
        if database and schema:
            validate_identifier(database, "database name")
            parts.append(quote_identifier(database))
        if schema:
            validate_identifier(schema, "schema name")
            parts.append(quote_identifier(schema))
        parts.append(quote_identifier(obj.name))
        return ".".join(parts)

    @staticmethod
    def _bind_subject(filter_text: str, subject: str) -> str:
        """Bind a validated subject into a filter's ``:subject`` placeholders.

        Every whole-token ``:subject`` occurrence becomes a single-quoted SQL
        literal of the value; ``:subject_kind`` and other longer tokens are
        left untouched (whole-token semantics, matching db-core). The value
        was already validated by ``resolve_subject`` against the strict
        allow-list (no quotes, backslashes, or whitespace), so quoting it is
        safe — the assertion is a defensive second wall so a future loosening
        of the allow-list can never silently open a quoting escape here.
        """
        assert "'" not in subject and "\\" not in subject, (
            "validated subject must never contain a quote or backslash"
        )
        # Lambda replacement so the value is inserted verbatim — never
        # interpreted for re.sub group/escape sequences.
        return _SUBJECT_PLACEHOLDER_RE.sub(lambda _m: f"'{subject}'", filter_text)

    @staticmethod
    def _row_filter_clause(row_filters: tuple[str, ...]) -> str:
        """AND-join the policy's row filters into a single ``WHERE`` predicate.

        Each filter is a SQL boolean expression from the policy source; it is
        wrapped in its own parentheses so a filter containing ``OR`` cannot
        widen the conjunction, then the filters are joined with ``AND``. Blank
        filters are skipped. Returns ``""`` when there are no filters (the
        caller then emits no ``WHERE`` clause).
        """
        parts = [f"({f.strip()})" for f in row_filters if f and f.strip()]
        return " AND ".join(parts)
