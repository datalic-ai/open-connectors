"""SQL Server access-policy enforcement — the ``SupportsAccessPolicy`` impl.

Folds a :class:`~datalic_db_core.AccessPolicy` into a native T-SQL read: the
column mask becomes the ``SELECT`` projection, the policy's row filters
become the ``WHERE`` predicate. All dialect SQL + identifier quoting lives
here — datalic-db-core never composes SQL. SQL
Server quotes identifiers with square brackets (``[col]``); a ``]`` inside a
name would need doubling, but db-core's ``validate_identifier`` refuses
bracket characters outright, which is the stricter (fail-closed) stance.

Two guarantees the emitted statement upholds:

- **Column mask.** Only columns the policy allows appear in the projection.
  A denied column is never named in the ``SELECT`` — it cannot leave the
  driver. The projection is an explicit column list, never ``SELECT *`` (a
  ``*`` would return denied columns).
- **Row filter.** Every ``row_filters`` entry is AND-ed into the ``WHERE``
  clause, each wrapped in parentheses so operator precedence can't let one
  filter's ``OR`` widen another. Row filters are SQL boolean expressions
  authored by the policy source (admin-configured, like a security-policy
  predicate) — they are trusted policy, not user input, and are emitted
  verbatim.

Fail-closed: a denied read (or one whose every column is masked) raises
:class:`~datalic_db_core.AccessDenied` from
:func:`~datalic_db_core.resolve_read_scope` — no SQL is emitted.

The module also implements ``execute_scoped``, the seam a governed caller
uses to run an *arbitrary* native read with every scoped object resolved
through its policy-scoped SELECT (the string ``apply_access_policy``
composes) instead of the base table. The mechanism is CTE shadowing: each
scoped object becomes a leading CTE named after the object's leaf name, so
every unqualified reference in the query resolves to the scoped source.
T-SQL requires the statement before a ``WITH`` to be semicolon-terminated;
because the scoped CTE list is composed at the very start of the batch,
that constraint is always met. Query shapes CTE shadowing cannot cover are
refused with ``ValueError`` — never rewritten.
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


# A query that already opens its own CTE list: our scoped CTEs merge in
# front of it (WITH <scoped...>, <original ctes...> <original body>).
_LEADING_WITH_RE = re.compile(r"\s*WITH\b", re.IGNORECASE)

# A plain (unbracketed, unquoted) T-SQL identifier. '#' leads temp-object
# names; '$', '#', '@' may appear inside regular identifiers.
_TSQL_IDENT_RE = re.compile(r"[A-Za-z_#][A-Za-z0-9_$#@]*")


# The dialect's system namespaces: catalogs/objects that are never in
# the driver's object listing, so the governed object scan alone cannot
# block them — a query touching only these would run unscoped and could
# reveal objects the access policy hides. The governed exec path refuses
# any payload referencing them (shared check:
# datalic_db_core.assert_no_denied_namespaces).
GOVERNED_DENIED_NAMESPACES: tuple = (
    "sys",
    "information_schema",
)


# This dialect does not render the aggregate-only permission tier.
# SQL Server could express GROUP BY / HAVING, but its aggregate-only
# rendering is not implemented here.
# The empty set is the fail-closed answer: `resolve_read_scope` refuses an
# aggregate grant rather than serving the raw rows the grant withholds. A
# dialect gains the tier only by explicitly declaring it can render one.
_SUPPORTED_AGGREGATION: frozenset = frozenset()


# Every mask style this dialect can render.
_ALL = frozenset(MaskStyle)

# The mask styles this dialect can render inside its own SELECT projection.
# SQL Server hashes with ``HASHBYTES`` and concatenates with ``+``.
# ``CONVERT(..., 2)`` renders the binary digest as hex.
#
# A style absent from this set is REFUSED by `resolve_read_scope` before any
# SQL is composed — the driver never emits the raw column in place of a mask it
# cannot render (fail closed). Declaring the set explicitly is the point: an
# undeclared driver refuses every masked policy while the author is told only
# that access was denied, never that a mask caused it.
_SUPPORTED_MASKS = _ALL


class SqlServerAccessPolicyMixin(AccessPolicyPort):
    """Implements ``SupportsAccessPolicy`` for SQL Server.

    Overrides :meth:`apply_access_policy` with native T-SQL composition;
    inherits the fail-loud ``NotImplementedError`` default only as
    documentation of the seam it fills.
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
        """Return a native T-SQL ``SELECT`` scoped by ``policy`` for ``obj``.

        The projection lists only the policy-visible columns (bracket
        quoted); the ``WHERE`` clause AND-s every row filter. ``subject``
        is the per-request tenant value bound into ``:subject`` row-filter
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
            dialect="sqlserver",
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

        Dialect SQL lives here, never in datalic-db-core. SQL Server hashes with ``HASHBYTES`` and concatenates with ``+``.
        ``CONVERT(..., 2)`` renders the binary digest as hex.
        """
        quoted = quote_identifier(column, "[")
        if mask is None:
            return quoted
        if mask is MaskStyle.REDACT:
            return f"'***' AS {quoted}"
        if mask is MaskStyle.NULL:
            return f"NULL AS {quoted}"
        if mask is MaskStyle.LAST4:
            return f"'****' + RIGHT(CONVERT(nvarchar(4000), {quoted}), 4) AS {quoted}"
        if mask is MaskStyle.HASH:
            return f"CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(nvarchar(4000), {quoted})), 2) AS {quoted}"
        # Exhaustive dispatch: an unknown or undeclared style must never fall
        # through to the raw column — that would leak the value the mask exists
        # to hide. `resolve_read_scope` refuses an undeclared style first, so
        # reaching here is a driver bug.
        raise ValueError(f"unsupported sqlserver mask style: {mask}")

    async def execute_scoped(
        self,
        query: str,
        scopes: Mapping[str, str],
        *,
        max_rows: int = 1000,
    ) -> QueryResponse:
        """Run ``query`` with every scoped object read through its scoped SELECT.

        ``scopes`` maps an object's listed name (as ``list_tables`` returns
        it — ``orders``, ``dbo.orders``, or ``[dbo].[orders]``) to the
        policy-scoped SELECT this driver's own :meth:`apply_access_policy`
        composed for it. Each scope becomes a leading CTE named with the
        object's bracket-quoted leaf name, so in SQL Server every
        *unqualified* reference to the object resolves to the CTE — the
        masked columns never leave the driver and every row filter applies.

        Shapes CTE shadowing cannot cover are refused with ``ValueError``
        (fail closed), never rewritten:

        - the query text references a scoped object through a *qualified*
          name (``dbo.orders``, ``[dbo].[orders]``, ``db..orders`` — any
          ``<qualifier>.<leaf>`` token, plain or bracketed,
          case-insensitive): a qualified reference resolves to the base
          table, bypassing the CTE shadow;
        - the query begins with a semicolon (a ``;WITH``-style batch
          prefix): the leading terminator would split the batch ahead of
          the scoped CTE list;
        - the query's own leading CTE list contains a *recursive* CTE — one
          whose body mentions its own name. T-SQL spells recursion inside
          the CTE body (no RECURSIVE keyword), and a recursive member's
          self-reference must resolve to the CTE being defined, which the
          merged scoped-CTE list could disturb. The check is a textual
          whole-token scan of each CTE body for its own name, so a body
          that merely *mentions* the name (in a string literal or a
          same-named column) is also refused — deliberate over-refusal on
          the fail-closed side. A leading WITH whose CTE list cannot be
          confidently parsed is refused for the same reason;
        - two scopes collapse to the same leaf name: the CTE list would be
          ambiguous about which scoped source shadows that name.

        The composed statement runs through the normal :meth:`execute` path
        (read-only guard, ``max_rows`` truncation) and its
        :class:`~datalic_db_core.QueryResponse` is returned unchanged.
        """
        if not isinstance(query, str):
            raise ValueError("SQL Server requires SQL query string")
        if not scopes:
            # Nothing constrained — the scoped read equals a plain read.
            return await self.execute(query, max_rows=max_rows)

        if query.lstrip().startswith(";"):
            raise ValueError(
                "Scoped execution cannot cover a query that begins with a "
                "semicolon (';WITH ...' batch prefix): the leading "
                "terminator would split the batch ahead of the scoped CTE "
                "list — refusing (fail closed). Drop the leading semicolon."
            )

        self._refuse_recursive_ctes(query)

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
            cte_parts.append(f"{quote_identifier(leaf, '[')} AS ({scoped_sql})")

        ctes = ", ".join(cte_parts)
        body = query.rstrip("; \n\t")
        leading_with = _LEADING_WITH_RE.match(body)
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
        """Leaf (post-last-dot) part of a listed object name, unbracketed.

        Handles the three shapes ``list_tables`` consumers pass around:
        ``orders``, ``dbo.orders``, and the bracket-quoted qualified form
        ``[dbo].[orders]`` (a ``]]`` escape inside the brackets is undone).
        A double-quoted leaf (``"orders"``, legal under QUOTED_IDENTIFIER)
        is unquoted the same way.
        """
        leaf = listed_name.split(".")[-1].strip()
        if len(leaf) >= 2 and leaf.startswith("[") and leaf.endswith("]"):
            leaf = leaf[1:-1].replace("]]", "]")
        elif len(leaf) >= 2 and leaf.startswith('"') and leaf.endswith('"'):
            leaf = leaf[1:-1]
        return leaf

    @staticmethod
    def _find_qualified_reference(query: str, leaf: str) -> str | None:
        """First ``<qualifier>.<leaf>`` token in ``query``, or ``None``.

        Case-insensitive token scan covering plain and bracketed spellings
        of both sides (``dbo.orders``, ``[dbo].[orders]``, ``dbo.[orders]``,
        ``[dbo].orders``) plus the empty-schema form ``db..orders``.
        Deliberately broad — any qualifier counts, because a qualified
        reference always resolves to a base object rather than the
        shadowing CTE. Over-matching (e.g. a column that happens to share
        the leaf name, referenced through a row alias) refuses a query that
        could have run; that errs on the fail-closed side. The SQL is never
        parsed or rewritten.
        """
        escaped = re.escape(leaf)
        pattern = re.compile(
            rf"(?:\[[^\]]+\]|[A-Za-z_#][A-Za-z0-9_$#@]*)\s*(?:\.\s*){{1,2}}"
            rf"(?:\[{escaped}\]|{escaped}(?![A-Za-z0-9_$#@]))",
            re.IGNORECASE,
        )
        match = pattern.search(query)
        return match.group(0) if match else None

    @classmethod
    def _refuse_recursive_ctes(cls, query: str) -> None:
        """Refuse a leading WITH whose CTE list contains a self-reference.

        T-SQL has no RECURSIVE keyword — a CTE is recursive when its body
        references its own name. Merging the scoped CTE list in front of a
        recursive CTE could disturb how the self-reference resolves, so the
        shape is refused outright. Detection is textual: the top-level CTE
        list is scanned with a paren-balanced walk (skipping string
        literals and bracketed identifiers) and each body is searched for
        its own CTE name as a whole token (plain or bracketed). A body that
        merely mentions the name still refuses — over-refusal is the
        fail-closed side. A WITH list that does not scan cleanly is refused
        too, because a mis-parsed merge could compose SQL that reads a base
        table unscoped.
        """
        if not _LEADING_WITH_RE.match(query):
            return
        try:
            ctes = cls._parse_leading_ctes(query)
        except ValueError as e:
            raise ValueError(
                f"Scoped execution cannot cover this query: its leading "
                f"WITH clause did not scan as a plain CTE list ({e}) — "
                f"refusing (fail closed) rather than risking a merge that "
                f"reads a base table unscoped."
            ) from e
        for name, body in ctes:
            escaped = re.escape(name)
            self_ref = re.compile(
                rf"\[{escaped}\]|(?<![A-Za-z0-9_$#@]){escaped}(?![A-Za-z0-9_$#@])",
                re.IGNORECASE,
            )
            if self_ref.search(body):
                raise ValueError(
                    f"Scoped execution cannot cover a recursive CTE: the "
                    f"body of {name!r} mentions its own name (T-SQL spells "
                    f"recursion as a self-reference inside the CTE body), "
                    f"and merging the policy-scoped CTE list in front "
                    f"could disturb how that self-reference resolves — "
                    f"refusing (fail closed). Rewrite the query without "
                    f"the self-reference."
                )

    @classmethod
    def _parse_leading_ctes(cls, query: str) -> list[tuple[str, str]]:
        """Parse the top-level CTE list of a query that starts with WITH.

        Returns ``[(name, body_text), ...]`` for every CTE defined by the
        statement's own leading WITH. T-SQL only allows CTE definitions at
        the start of a statement (never nested inside a derived table), so
        a single balanced walk over ``name [(cols)] AS ( body )`` items
        separated by commas covers the whole list. Raises ``ValueError``
        when the text does not scan as that shape.
        """
        m = _LEADING_WITH_RE.match(query)
        if m is None:  # caller only invokes this on a leading-WITH query
            return []
        i = m.end()
        out: list[tuple[str, str]] = []
        while True:
            i = cls._skip_ws(query, i)
            name, i = cls._read_cte_name(query, i)
            i = cls._skip_ws(query, i)
            if i < len(query) and query[i] == "(":
                # Optional explicit column list: WITH t (a, b) AS (...)
                i = cls._skip_balanced(query, i)
                i = cls._skip_ws(query, i)
            if query[i : i + 2].upper() != "AS":
                raise ValueError(f"expected AS after CTE name {name!r}")
            i = cls._skip_ws(query, i + 2)
            if i >= len(query) or query[i] != "(":
                raise ValueError(f"expected ( after AS for CTE {name!r}")
            end = cls._skip_balanced(query, i)
            out.append((name, query[i + 1 : end - 1]))
            i = cls._skip_ws(query, end)
            if i < len(query) and query[i] == ",":
                i += 1
                continue
            return out

    @staticmethod
    def _skip_ws(text: str, i: int) -> int:
        """Index of the first non-whitespace character at or after ``i``."""
        while i < len(text) and text[i].isspace():
            i += 1
        return i

    @staticmethod
    def _read_cte_name(text: str, i: int) -> tuple[str, int]:
        """Read a CTE name at ``i``: bracketed, double-quoted, or plain.

        Returns ``(unquoted_name, index_after_name)``; raises ``ValueError``
        when no identifier starts at ``i``.
        """
        if i < len(text) and text[i] == "[":
            j = i + 1
            parts: list[str] = []
            while j < len(text):
                if text[j] == "]":
                    if text[j + 1 : j + 2] == "]":  # ]] escape inside brackets
                        parts.append("]")
                        j += 2
                        continue
                    return "".join(parts), j + 1
                parts.append(text[j])
                j += 1
            raise ValueError("unterminated bracketed identifier")
        if i < len(text) and text[i] == '"':
            j = text.find('"', i + 1)
            if j == -1:
                raise ValueError("unterminated quoted identifier")
            return text[i + 1 : j], j + 1
        m = _TSQL_IDENT_RE.match(text, i)
        if m is None:
            raise ValueError(f"expected identifier at offset {i}")
        return m.group(0), m.end()

    @staticmethod
    def _skip_balanced(text: str, open_idx: int) -> int:
        """Index just past the ``)`` matching the ``(`` at ``open_idx``.

        Skips ``'...'`` string literals (with ``''`` escapes), bracketed
        identifiers, and double-quoted identifiers so parentheses inside
        them never count. Raises ``ValueError`` on an unbalanced clause.
        """
        depth = 0
        i = open_idx
        while i < len(text):
            c = text[i]
            if c == "'":
                j = i + 1
                while j < len(text):
                    if text[j] == "'":
                        if text[j + 1 : j + 2] == "'":  # '' escape
                            j += 2
                            continue
                        break
                    j += 1
                else:
                    raise ValueError("unterminated string literal")
                i = j + 1
                continue
            if c == "[":
                j = text.find("]", i + 1)
                while j != -1 and text[j + 1 : j + 2] == "]":
                    j = text.find("]", j + 2)
                if j == -1:
                    raise ValueError("unterminated bracketed identifier")
                i = j + 1
                continue
            if c == '"':
                j = text.find('"', i + 1)
                if j == -1:
                    raise ValueError("unterminated quoted identifier")
                i = j + 1
                continue
            if c == "(":
                depth += 1
            elif c == ")":
                depth -= 1
                if depth == 0:
                    return i + 1
            i += 1
        raise ValueError("unbalanced parentheses")

    # ------------------------------------------------------------------
    # Native composition helpers (SQL Server dialect — quoting + WHERE)
    # ------------------------------------------------------------------

    def _qualified_name(self, obj: ObjectRef) -> str:
        """Build the bracket-quoted ``[schema].[table]`` (or ``[table]``).

        Falls back to the connection's default schema when the object
        carries none, matching how the row-write path qualifies a table.
        """
        schema = obj.schema or getattr(self, "_schema", None)
        validate_identifier(obj.name, "table name")
        if schema:
            validate_identifier(schema, "schema name")
            return f"{quote_identifier(schema, '[')}.{quote_identifier(obj.name, '[')}"
        return quote_identifier(obj.name, "[")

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
