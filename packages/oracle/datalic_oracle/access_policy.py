"""Oracle access-policy enforcement — the ``SupportsAccessPolicy`` impl.

Folds an :class:`~datalic_db_core.AccessPolicy` into a native Oracle read:
the column mask becomes the ``SELECT`` projection, the policy's row filters
become the ``WHERE`` predicate. All dialect SQL + identifier quoting lives
here — datalic-db-core never composes SQL.

Two guarantees the emitted statement upholds:

- **Column mask.** Only columns the policy allows appear in the projection.
  A denied column is never named in the ``SELECT`` — it cannot leave the
  driver. The projection is an explicit column list, never ``SELECT *`` (a
  ``*`` would return denied columns).
- **Row filter.** Every ``row_filters`` entry is AND-ed into the ``WHERE``
  clause, each wrapped in parentheses so operator precedence can't let one
  filter's ``OR`` widen another. Row filters are SQL boolean expressions
  authored by the policy source (admin-configured, like an Oracle VPD
  predicate) — they are trusted policy, not user input, and are emitted
  verbatim.

Oracle casing note: identifiers are ANSI double-quoted case-exact, matching
how the rest of this connector composes SQL (``list_tables`` returns
``"SCHEMA"."TABLE"``; the row-write and read paths quote the case-as-stored
names the data dictionary returns — upper case for identifiers created
unquoted). No case folding happens here: the ``ObjectRef`` and
``available_columns`` carry the catalog's case-as-stored names and are
quoted verbatim.

Oracle bind-variable note: Oracle's native bind-parameter syntax is
``:name``, so a residual ``:subject`` token left in the SQL would be
treated as an *unbound bind variable* by oracledb (ORA-01008) — or worse,
silently bound by an unrelated caller. That must never happen: the
whole-token ``:subject`` replacement (a validated, quoted literal) runs
*before* the SQL ever reaches the driver, and db-core's ``resolve_subject``
gate guarantees a templated filter without a subject refuses instead of
emitting the placeholder.

Fail-closed: a denied read (or one whose every column is masked) raises
:class:`~datalic_db_core.AccessDenied` from
:func:`~datalic_db_core.resolve_read_scope` — no SQL is emitted.

The module also implements ``execute_scoped``, the seam a governed caller
uses to run an *arbitrary* native read with every scoped object resolved
through its policy-scoped SELECT (the string ``apply_access_policy``
composes) instead of the base table. The Oracle mechanism is CTE shadowing
(subquery factoring, ``WITH ... AS (...)``, supported since 11gR2): each
scoped object becomes a leading CTE named after the object's leaf name, so
every unqualified reference in the query resolves to the scoped source.
Query shapes CTE shadowing cannot cover are refused with ``ValueError`` —
never rewritten. Oracle spells recursion as a *plain* ``WITH`` whose CTE
body references its own name (no ``RECURSIVE`` keyword), so the refusal
scans an original leading-``WITH`` query's CTE bodies for self-reference —
conservatively: an unparseable leading ``WITH`` is refused too, and the
recursive-only ``SEARCH``/``CYCLE`` clauses refuse on sight.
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


# Oracle has no WITH RECURSIVE keyword — recursion is a plain WITH whose
# CTE references itself — but a query spelled with the ANSI/Postgres
# keyword is either invalid Oracle or recursive intent. Refuse it up
# front with a policy error instead of composing and letting the server
# throw a syntax error.
_WITH_RECURSIVE_RE = re.compile(r"\s*WITH\s+RECURSIVE\b", re.IGNORECASE)

# A query that already opens its own CTE list: our scoped CTEs merge in
# front of it (WITH <scoped...>, <original ctes...> <original body>).
_LEADING_WITH_RE = re.compile(r"\s*WITH\b", re.IGNORECASE)

# SEARCH DEPTH/BREADTH FIRST BY ... and CYCLE ... SET ... clauses are only
# valid on a *recursive* CTE in Oracle — their presence marks recursion
# even before the self-reference scan runs. The CYCLE match stays inside
# one parenthesis level so a column merely named "cycle" inside a
# subquery is less likely to trip it; over-matching refuses a query that
# could have run, which errs on the fail-closed side.
_RECURSIVE_CLAUSE_RE = re.compile(
    r"\bSEARCH\s+(?:DEPTH|BREADTH)\s+FIRST\s+BY\b|\bCYCLE\b[^()]*\bSET\b",
    re.IGNORECASE,
)

# One CTE header inside a WITH list: a plain or quoted name, an optional
# column-alias list, then AS ( — the body is scanned separately with a
# quote-aware balance counter.
_CTE_HEADER_RE = re.compile(
    r'\s*(?P<name>"[^"]+"|[A-Za-z_][A-Za-z0-9_$#]*)'
    r"\s*(?:\((?P<cols>[^()]*)\))?"
    r"\s+AS\s*\(",
    re.IGNORECASE,
)


# The dialect's system namespaces: catalogs/objects that are never in
# the driver's object listing, so the governed object scan alone cannot
# block them — a query touching only these would run unscoped and could
# reveal objects the access policy hides. The governed exec path refuses
# any payload referencing them (shared check:
# datalic_db_core.assert_no_denied_namespaces).
GOVERNED_DENIED_NAMESPACES: tuple = (
    "sys",
    "system",
    "dba_objects",
    "dba_tables",
    "dba_users",
    "all_objects",
    "all_tables",
    "all_tab_columns",
)


# This dialect does not render the aggregate-only permission tier.
# Oracle could express GROUP BY / HAVING, but its aggregate-only
# rendering is not implemented here.
# The empty set is the fail-closed answer: `resolve_read_scope` refuses an
# aggregate grant rather than serving the raw rows the grant withholds. A
# dialect gains the tier only by explicitly declaring it can render one.
_SUPPORTED_AGGREGATION: frozenset = frozenset()


# Every mask style this dialect can render.
_ALL = frozenset(MaskStyle)

# The mask styles this dialect can render inside its own SELECT projection.
# ``STANDARD_HASH`` takes CHAR/RAW/NUMBER, so the column is
# rendered with ``TO_CHAR`` first.
#
# A style absent from this set is REFUSED by `resolve_read_scope` before any
# SQL is composed — the driver never emits the raw column in place of a mask it
# cannot render (fail closed). Declaring the set explicitly is the point: an
# undeclared driver refuses every masked policy while the author is told only
# that access was denied, never that a mask caused it.
_SUPPORTED_MASKS = _ALL


class OracleAccessPolicyMixin(AccessPolicyPort):
    """Implements ``SupportsAccessPolicy`` for Oracle.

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
        subject ``42`` → ``(tenant_id = '42')``) — the replacement happens
        here, before the SQL reaches oracledb, so the driver never sees a
        ``:subject`` token it would treat as an unbound bind variable.
        Raises :class:`~datalic_db_core.AccessDenied` when the policy
        forbids the read, masks every column, a templated filter has no
        subject to bind, or the subject fails validation — no SQL is
        produced in any of those cases (fail-closed).
        """
        # Shared, dialect-agnostic gate: evaluates the policy, materializes the
        # visible columns, and raises AccessDenied (fail-closed) on a denied
        # action or a fully-masked object. The masking logic is defined once in
        # db-core so every SQL dialect agrees on it.
        decision, visible = resolve_read_scope(
            policy, obj, available_columns, action,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="oracle",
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

        Dialect SQL lives here, never in datalic-db-core. ``STANDARD_HASH`` takes CHAR/RAW/NUMBER, so the column is rendered with
        ``TO_CHAR`` first.
        """
        quoted = quote_identifier(column)
        if mask is None:
            return quoted
        if mask is MaskStyle.REDACT:
            return f"'***' AS {quoted}"
        if mask is MaskStyle.NULL:
            return f"NULL AS {quoted}"
        if mask is MaskStyle.LAST4:
            return f"'****' || SUBSTR(TO_CHAR({quoted}), -4) AS {quoted}"
        if mask is MaskStyle.HASH:
            return f"STANDARD_HASH(TO_CHAR({quoted}), 'SHA256') AS {quoted}"
        # Exhaustive dispatch: an unknown or undeclared style must never fall
        # through to the raw column — that would leak the value the mask exists
        # to hide. `resolve_read_scope` refuses an undeclared style first, so
        # reaching here is a driver bug.
        raise ValueError(f"unsupported oracle mask style: {mask}")

    async def execute_scoped(
        self,
        query: str,
        scopes: Mapping[str, str],
        *,
        max_rows: int = 1000,
    ) -> QueryResponse:
        """Run ``query`` with every scoped object read through its scoped SELECT.

        ``scopes`` maps an object's listed name (as ``list_tables`` returns
        it — ``ORDERS``, ``SCOTT.ORDERS``, or ``"SCOTT"."ORDERS"``) to the
        policy-scoped SELECT this driver's own :meth:`apply_access_policy`
        composed for it. Each scope becomes a leading CTE (subquery
        factoring) named with the object's quoted leaf name, so in Oracle
        every *unqualified* reference to the object resolves to the CTE —
        the masked columns never leave the driver and every row filter
        applies.

        Shapes CTE shadowing cannot cover are refused with ``ValueError``
        (fail closed), never rewritten:

        - the query text references a scoped object through a *qualified*
          name (``SCOTT.ORDERS``, ``"SCOTT"."ORDERS"`` — any
          ``<qualifier>.<leaf>`` token, plain or quoted, case-insensitive):
          a qualified reference resolves to the base table, bypassing the
          CTE shadow;
        - the query is recursive. Oracle spells recursion as a plain
          ``WITH`` whose CTE body references its own name, so an original
          query that opens its own ``WITH`` has each CTE body scanned for a
          self-reference; a ``WITH RECURSIVE`` spelling or a recursive-only
          ``SEARCH``/``CYCLE`` clause refuses on sight; a leading ``WITH``
          whose CTE list cannot be parsed confidently refuses too
          (conservative — an unproven shape is treated as unsafe);
        - two scopes collapse to the same leaf name: the CTE list would be
          ambiguous about which scoped source shadows that name.

        The composed statement runs through the normal :meth:`execute` path
        (read-only guard, ``max_rows`` truncation) and its
        :class:`~datalic_db_core.QueryResponse` is returned unchanged.
        """
        if not isinstance(query, str):
            raise ValueError("Oracle requires SQL query string")
        if not scopes:
            # Nothing constrained — the scoped read equals a plain read.
            return await self.execute(query, max_rows=max_rows)

        if _WITH_RECURSIVE_RE.match(query):
            raise ValueError(
                "Scoped execution cannot cover a query starting with "
                "WITH RECURSIVE: Oracle spells recursion as a plain WITH "
                "whose CTE references itself, so this is either invalid "
                "Oracle SQL or recursive intent — refusing (fail closed). "
                "Rewrite the query without recursion."
            )
        if _RECURSIVE_CLAUSE_RE.search(query):
            raise ValueError(
                "Scoped execution cannot cover a recursive query: a "
                "SEARCH/CYCLE clause is only valid on a recursive CTE, and "
                "merging the policy-scoped CTE list in front of a recursive "
                "WITH composes invalid SQL — refusing (fail closed)."
            )

        body = query.rstrip("; \n\t")
        leading_with = _LEADING_WITH_RE.match(body)
        if leading_with:
            # Oracle recursion check: refuse when any CTE in the original
            # query's own WITH list references its own name inside its body.
            self._refuse_self_referencing_ctes(body[leading_with.end():])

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
        if leading_with:
            composed = f"WITH {ctes}, {body[leading_with.end():].lstrip()}"
        else:
            composed = f"WITH {ctes} {body.lstrip()}"
        return await self.execute(composed, max_rows=max_rows)

    # ------------------------------------------------------------------
    # Scoped-execution helpers (leaf parsing + refusal scans)
    # ------------------------------------------------------------------

    @staticmethod
    def _scope_leaf(listed_name: str) -> str:
        """Leaf (post-last-dot) part of a listed object name, unquoted.

        Handles the three shapes ``list_tables`` consumers pass around:
        ``ORDERS``, ``SCOTT.ORDERS``, and the quoted qualified form
        ``"SCOTT"."ORDERS"``.
        """
        leaf = listed_name.split(".")[-1].strip()
        if len(leaf) >= 2 and leaf.startswith('"') and leaf.endswith('"'):
            leaf = leaf[1:-1]
        return leaf

    @staticmethod
    def _find_qualified_reference(query: str, leaf: str) -> str | None:
        """First ``<qualifier>.<leaf>`` token in ``query``, or ``None``.

        Case-insensitive token scan covering plain and quoted spellings of
        both sides (``SCOTT.ORDERS``, ``"SCOTT"."ORDERS"``,
        ``scott."ORDERS"``, ``"SCOTT".orders`` — Oracle folds unquoted
        identifiers to upper case, so the plain and quoted spellings of the
        same name must both refuse). Deliberately broad — any qualifier
        counts, because a qualified reference always resolves to a base
        object rather than the shadowing CTE. Over-matching (e.g. a column
        that happens to share the leaf name, referenced through a row
        alias) refuses a query that could have run; that errs on the
        fail-closed side. The SQL is never parsed or rewritten.
        """
        escaped = re.escape(leaf)
        pattern = re.compile(
            rf'(?:"[^"]+"|[A-Za-z_][A-Za-z0-9_$#]*)\s*\.\s*'
            rf'(?:"{escaped}"|{escaped}\b)',
            re.IGNORECASE,
        )
        match = pattern.search(query)
        return match.group(0) if match else None

    @classmethod
    def _refuse_self_referencing_ctes(cls, with_list: str) -> None:
        """Refuse when a CTE in the original WITH list references itself.

        ``with_list`` is the original query text *after* its leading
        ``WITH`` keyword. Oracle has no RECURSIVE keyword — a recursive
        query is a plain ``WITH`` whose CTE body names the CTE itself — so
        each ``<name> AS ( <body> )`` entry is walked and the body scanned
        for a whole-token occurrence of its own name (plain or quoted,
        case-insensitive: Oracle folds unquoted identifiers to upper case,
        so ``t`` and ``"T"`` are the same CTE). The body is extracted with
        a quote-aware parenthesis counter (single-quoted strings and
        double-quoted identifiers are skipped, so a paren inside a literal
        can't unbalance the scan).

        Conservative on both axes (fail closed):

        - a CTE list that doesn't match the expected ``name AS (...)``
          shape refuses rather than guessing — an unproven shape is
          treated as unsafe;
        - the self-reference match is textual, not parsed: a CTE whose
          body merely *mentions* its own name (say, as a column alias)
          refuses a query that could have run.
        """
        pos = 0
        while True:
            header = _CTE_HEADER_RE.match(with_list, pos)
            if not header:
                raise ValueError(
                    "Scoped execution cannot cover this query: it opens its "
                    "own WITH clause but the CTE list does not parse as "
                    "'name AS (...)' entries, so recursion (an Oracle CTE "
                    "referencing its own name) cannot be ruled out — "
                    "refusing (fail closed). Rewrite the query without a "
                    "leading WITH."
                )
            name = header.group("name")
            if name.startswith('"') and name.endswith('"'):
                name = name[1:-1]
            body_start = header.end()  # just past 'AS ('
            body_end = cls._matching_paren(with_list, body_start)
            if body_end is None:
                raise ValueError(
                    "Scoped execution cannot cover this query: it opens its "
                    "own WITH clause with an unbalanced CTE body, so "
                    "recursion cannot be ruled out — refusing (fail closed)."
                )
            body = with_list[body_start:body_end]
            escaped = re.escape(name)
            self_ref = re.compile(
                rf'(?<![A-Za-z0-9_$#"]){escaped}(?![A-Za-z0-9_$#"])|"{escaped}"',
                re.IGNORECASE,
            )
            if self_ref.search(body):
                raise ValueError(
                    f"Scoped execution cannot cover a recursive query: the "
                    f"CTE {name!r} references its own name inside its body "
                    f"(Oracle spells recursion as a plain WITH with a "
                    f"self-reference), and merging the policy-scoped CTE "
                    f"list in front of a recursive WITH composes invalid "
                    f"SQL — refusing (fail closed)."
                )
            # Past the close paren: a comma continues the CTE list, anything
            # else starts the main query body — stop scanning.
            rest = with_list[body_end + 1:]
            stripped = rest.lstrip()
            if stripped.startswith(","):
                pos = len(with_list) - len(stripped) + 1
                continue
            return

    @staticmethod
    def _matching_paren(text: str, start: int) -> int | None:
        """Index of the ``)`` closing the paren opened just before ``start``.

        Quote-aware balance counter: single-quoted strings (with Oracle's
        doubled-quote escape) and double-quoted identifiers are skipped so
        a parenthesis inside a literal can't unbalance the scan. Returns
        ``None`` when the text ends before the paren closes.
        """
        depth = 1
        i = start
        n = len(text)
        while i < n:
            ch = text[i]
            if ch == "'":
                i += 1
                while i < n:
                    if text[i] == "'":
                        # Doubled '' is an escaped quote inside the literal.
                        if i + 1 < n and text[i + 1] == "'":
                            i += 2
                            continue
                        break
                    i += 1
            elif ch == '"':
                i += 1
                while i < n and text[i] != '"':
                    i += 1
            elif ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    return i
            i += 1
        return None

    # ------------------------------------------------------------------
    # Native composition helpers (Oracle dialect — quoting + WHERE)
    # ------------------------------------------------------------------

    def _qualified_name(self, obj: ObjectRef) -> str:
        """Build the quoted ``"SCHEMA"."TABLE"`` (or ``"TABLE"``) identifier.

        Falls back to the connection's default schema (the connected user,
        upper-cased) when the object carries none, matching how the
        row-write path qualifies a table. Names are quoted case-exact — the
        ``ObjectRef`` carries the case-as-stored names the data dictionary
        returns, so the quoted form matches ``list_tables``'
        ``fully_qualified`` output.
        """
        schema = obj.schema or getattr(self, "_schema", None)
        validate_identifier(obj.name, "table name")
        if schema:
            validate_identifier(schema, "schema name")
            return f"{quote_identifier(schema)}.{quote_identifier(obj.name)}"
        return quote_identifier(obj.name)

    @staticmethod
    def _bind_subject(filter_text: str, subject: str) -> str:
        """Bind a validated subject into a filter's ``:subject`` placeholders.

        Every whole-token ``:subject`` occurrence becomes a single-quoted SQL
        literal of the value; ``:subject_kind`` and other longer tokens are
        left untouched (whole-token semantics, matching db-core). This runs
        before the SQL reaches oracledb — critical on Oracle, whose native
        bind syntax is ``:name``: a residual ``:subject`` token would be an
        unbound bind variable at execute time. The value was already
        validated by ``resolve_subject`` against the strict allow-list (no
        quotes, backslashes, or whitespace), so quoting it is safe — the
        assertion is a defensive second wall so a future loosening of the
        allow-list can never silently open a quoting escape here.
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
