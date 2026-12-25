"""Trino access-policy enforcement — the ``SupportsAccessPolicy`` impl.

Folds a :class:`~datalic_db_core.AccessPolicy` into a native SQL read: the
column mask becomes the ``SELECT`` projection, the policy's row filters
become the ``WHERE`` predicate. All dialect SQL + identifier quoting lives
here — datalic-db-core never composes SQL.

Two guarantees the emitted statement upholds:

- **Column mask.** Only columns the policy allows appear in the projection. A
  denied column is never named in the ``SELECT`` — it cannot leave the driver.
  The projection is an explicit column list, never ``SELECT *`` (a ``*`` would
  return denied columns).
- **Row filter.** Every ``row_filters`` entry is AND-ed into the ``WHERE``
  clause, each wrapped in parentheses so operator precedence can't let one
  filter's ``OR`` widen another. Row filters are SQL boolean expressions
  authored by the policy source (admin-configured) — they are trusted
  policy, not user input, and are emitted verbatim.

Fail-closed: a denied read (or one whose every column is masked) raises
:class:`~datalic_db_core.AccessDenied` from
:func:`~datalic_db_core.resolve_read_scope` — no SQL is emitted.

The module also implements ``execute_scoped``, the seam a governed caller
uses to run an *arbitrary* native read with every scoped object resolved
through its policy-scoped SELECT (the string ``apply_access_policy``
composes) instead of the base table. The Trino mechanism is CTE shadowing:
each scoped object becomes a leading CTE named after the object's leaf
name, so every unqualified reference in the query resolves to the scoped
source. Query shapes CTE shadowing cannot cover are refused with
``ValueError`` — never rewritten.

Trino specifics baked into this module:

- Identifier quoting is ANSI double quotes, same as Postgres.
- Names qualify up to THREE parts (``catalog.schema.table``) — the
  connection pins a catalog, and every listing/describe path qualifies
  through it, so the scoped SELECT's ``FROM`` does the same. The
  qualified-reference refusal accordingly covers both the two-part
  (``sales.orders``) and three-part (``hive.sales.orders``) spellings,
  plain and quoted.
- ``WITH RECURSIVE`` exists in Trino and is refused for the same reason
  as on Postgres: merging the scoped CTE list in front of a recursive
  WITH composes invalid SQL.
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
# invalid SQL), so execute_scoped refuses that shape outright.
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
    "system",
)


# This dialect does not render the aggregate-only permission tier.
# Trino could express GROUP BY / HAVING, but its aggregate-only
# rendering is not implemented here.
# The empty set is the fail-closed answer: `resolve_read_scope` refuses an
# aggregate grant rather than serving the raw rows the grant withholds. A
# dialect gains the tier only by explicitly declaring it can render one.
_SUPPORTED_AGGREGATION: frozenset = frozenset()


# Every mask style this dialect can render.
_ALL = frozenset(MaskStyle)

# The mask styles this dialect can render inside its own SELECT projection.
# Trino's ``sha256`` takes and returns varbinary.
#
# A style absent from this set is REFUSED by `resolve_read_scope` before any
# SQL is composed — the driver never emits the raw column in place of a mask it
# cannot render (fail closed). Declaring the set explicitly is the point: an
# undeclared driver refuses every masked policy while the author is told only
# that access was denied, never that a mask caused it.
_SUPPORTED_MASKS = _ALL


class TrinoAccessPolicyMixin(AccessPolicyPort):
    """Implements ``SupportsAccessPolicy`` for Trino (and Presto).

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

        The projection lists only the policy-visible columns (quoted); the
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
            dialect="trino",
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

        Dialect SQL lives here, never in datalic-db-core. Trino's ``sha256`` takes and returns varbinary.
        """
        quoted = quote_identifier(column)
        if mask is None:
            return quoted
        if mask is MaskStyle.REDACT:
            return f"'***' AS {quoted}"
        if mask is MaskStyle.NULL:
            return f"NULL AS {quoted}"
        if mask is MaskStyle.LAST4:
            return f"concat('****', substr(CAST({quoted} AS varchar), -4)) AS {quoted}"
        if mask is MaskStyle.HASH:
            return f"to_hex(sha256(to_utf8(CAST({quoted} AS varchar)))) AS {quoted}"
        # Exhaustive dispatch: an unknown or undeclared style must never fall
        # through to the raw column — that would leak the value the mask exists
        # to hide. `resolve_read_scope` refuses an undeclared style first, so
        # reaching here is a driver bug.
        raise ValueError(f"unsupported trino mask style: {mask}")

    async def execute_scoped(
        self,
        query: str,
        scopes: Mapping[str, str],
        *,
        max_rows: int = 1000,
    ) -> QueryResponse:
        """Run ``query`` with every scoped object read through its scoped SELECT.

        ``scopes`` maps an object's listed name (as ``list_tables`` returns
        it — ``orders``, ``sales.orders``, ``hive.sales.orders``, or the
        quoted ``"hive"."sales"."orders"``) to the policy-scoped SELECT this
        driver's own :meth:`apply_access_policy` composed for it. Each scope
        becomes a leading CTE named with the object's quoted leaf name, so
        in Trino every *unqualified* reference to the object resolves to the
        CTE — the masked columns never leave the driver and every row filter
        applies.

        Shapes CTE shadowing cannot cover are refused with ``ValueError``
        (fail closed), never rewritten:

        - the query text references a scoped object through a *qualified*
          name — either the two-part ``sales.orders`` or the three-part
          ``hive.sales.orders`` form, plain or quoted, case-insensitive:
          a qualified reference resolves to the base table, bypassing the
          CTE shadow;
        - the query already starts with ``WITH RECURSIVE``: merging our CTE
          list in front composes invalid SQL;
        - two scopes collapse to the same leaf name: the CTE list would be
          ambiguous about which scoped source shadows that name.

        The composed statement runs through the normal :meth:`execute` path
        (read-only guard, ``max_rows`` truncation) and its
        :class:`~datalic_db_core.QueryResponse` is returned unchanged.
        """
        if not isinstance(query, str):
            raise ValueError("Trino requires SQL query string")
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
        ``orders``, ``sales.orders``, ``hive.sales.orders``, and the quoted
        qualified form ``"hive"."sales"."orders"``.
        """
        leaf = listed_name.split(".")[-1].strip()
        if len(leaf) >= 2 and leaf.startswith('"') and leaf.endswith('"'):
            leaf = leaf[1:-1]
        return leaf

    @staticmethod
    def _find_qualified_reference(query: str, leaf: str) -> str | None:
        """First qualified reference to ``leaf`` in ``query``, or ``None``.

        Case-insensitive token scan covering plain and quoted spellings of
        every part, in both the two-part (``sales.orders``,
        ``"sales"."orders"``) and three-part (``hive.sales.orders``,
        ``"hive"."sales"."orders"``) forms, including mixed quoting.
        Deliberately broad — any qualifier counts, because a qualified
        reference always resolves to a base object rather than the
        shadowing CTE. Over-matching (e.g. a column that happens to share
        the leaf name, referenced through a row alias) refuses a query
        that could have run; that errs on the fail-closed side. The SQL is
        never parsed or rewritten.
        """
        escaped = re.escape(leaf)
        part = r'(?:"[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)'
        pattern = re.compile(
            rf'(?:{part}\s*\.\s*)?{part}\s*\.\s*'
            rf'(?:"{escaped}"|{escaped}\b)',
            re.IGNORECASE,
        )
        match = pattern.search(query)
        return match.group(0) if match else None

    # ------------------------------------------------------------------
    # Native composition helpers (Trino dialect — quoting + WHERE)
    # ------------------------------------------------------------------

    def _qualified_name(self, obj: ObjectRef) -> str:
        """Build the quoted ``"catalog"."schema"."table"`` identifier.

        Trino connections pin a catalog, and every listing/describe path in
        this driver (``list_tables``, ``describe_table``, ``read_rows``)
        qualifies through ``<catalog>.<schema>.<table>`` — the scoped
        SELECT's ``FROM`` matches that. The schema falls back to the
        connection's default when the object carries none; without a
        pinned catalog the name degrades to the two-part (or bare) form.
        """
        catalog = getattr(self, "_catalog", None)
        schema = obj.schema or getattr(self, "_schema", None)
        validate_identifier(obj.name, "table name")
        parts: list[str] = []
        if catalog:
            validate_identifier(catalog, "catalog name")
            parts.append(quote_identifier(catalog))
        if schema:
            validate_identifier(schema, "schema name")
            parts.append(quote_identifier(schema))
        elif parts:
            # A catalog-qualified name needs the schema level too — a
            # two-part <catalog>.<table> is not a valid Trino reference.
            raise ValueError(
                f"cannot qualify {obj.name!r}: the connection pins catalog "
                f"{catalog!r} but neither the object nor the connection "
                f"carries a schema"
            )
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
