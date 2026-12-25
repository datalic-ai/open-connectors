"""Neo4j access-policy enforcement — the ``SupportsAccessPolicy`` impl.

Folds an :class:`~datalic_db_core.AccessPolicy` into a native, policy-scoped
Cypher read of one label. Cypher is not SQL, so the enforcement is composed
here and nowhere else: the column mask becomes an
explicit ``RETURN`` projection, the policy's row filters become a ``WHERE``
clause of parameterized equality predicates.

The scope shape this driver emits — and the only shape its
:meth:`~Neo4jAccessPolicyMixin.execute_scoped` consumes — is::

    {"cypher": "MATCH (n:`Label`) WHERE <preds> RETURN <projection>",
     "params": {...}}

Guarantees the emitted scope upholds:

- **Column mask.** The ``RETURN`` clause names only the policy-visible
  properties (``n.`prop` AS `prop```). It is never ``RETURN n`` — returning
  the whole node would leak every masked property.
- **Row filter.** Each policy row filter must be the canonical structured
  JSON form ``{"property": "<name>", "equals": <scalar>}``. The driver
  composes the Cypher predicate itself and binds the comparison value as a
  query PARAMETER — free-form Cypher text from a policy would be an
  injection surface, so any non-conforming filter entry raises
  :class:`~datalic_db_core.AccessDenied` (fail-closed; dropping it would
  widen access). Multiple filters are AND-ed.
- **Subject binding.** A filter may carry the ``":subject"`` placeholder as
  its ``equals`` value — the per-request tenant value arrives from the
  verified caller identity, never from model-generated input. The shared
  gate (:func:`~datalic_db_core.resolve_subject`) validates it; the binding
  here is a Cypher parameter (``$subject``), so the value can never change
  the predicate's shape. A templated filter with no subject to bind, or an
  unsafe subject value, raises :class:`~datalic_db_core.AccessDenied`.
- **Identifier safety.** Labels and property names are backtick-quoted with
  backticks doubled, so a hostile catalog name cannot escape its literal
  position in the composed Cypher.

Fail-closed: a denied read (or one whose every property is masked) raises
:class:`~datalic_db_core.AccessDenied` from
:func:`~datalic_db_core.resolve_read_scope` — no Cypher is emitted.

Deliberately conservative ``execute_scoped``
============================================

Folding scopes into *arbitrary* Cypher safely would require parsing the
query: a pattern can reach a scoped label through an unlabeled node, a
variable-length path, ``OPTIONAL MATCH``, a ``CALL {}`` subquery, or an
APOC procedure, and a textual rewrite would miss those and leak masked
properties. This driver does not attempt it. ``execute_scoped`` executes a
payload only when it IS a driver-composed scoped read (it matches a scope's
own ``cypher``); any other payload is refused with a clear error pointing
at the scoped-read path and at Neo4j-native alternatives
(database-per-tenant, enterprise RBAC). An honest refusal beats a leaky
fold.
"""

from __future__ import annotations

import json
import logging
import re
import time
from typing import Any, Mapping, Sequence

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    AccessPolicyPort,
    Action,
    ObjectRef,
    QueryResponse,
    SUBJECT_PLACEHOLDER,
    resolve_read_scope,
    resolve_subject,
)

from datalic_neo4j.access_control import enforce_read_only_cypher

logger = logging.getLogger(__name__)


#: The two keys — and the only two keys — a canonical structured row filter
#: carries. Anything else (free-form Cypher text, extra keys, nested
#: operators) is refused, fail-closed.
_FILTER_KEYS = frozenset({"property", "equals"})

#: Scalar types accepted as a filter's comparison value. ``bool`` is listed
#: explicitly (and checked before the numeric kinds matter) because
#: ``isinstance(True, int)`` is ``True`` — a bool must be accepted as a bool,
#: not accidentally as an int.
_SCALAR_TYPES = (bool, int, float, str)

_WHITESPACE_RE = re.compile(r"\s+")


def _quote_identifier(name: str) -> str:
    """Backtick-quote a Cypher label / property name, doubling backticks.

    Doubling is Cypher's escape for a literal backtick inside a quoted
    identifier, so any catalog-supplied name stays a name — it can never
    close the quote and continue as Cypher.
    """
    return "`" + name.replace("`", "``") + "`"


def _normalize_cypher(cypher: str) -> str:
    """Whitespace-collapsed form used ONLY to compare payloads to scopes.

    The comparison decides whether a payload is a driver-composed scoped
    read; what actually runs is always the scope's own ``cypher`` with its
    own ``params``, so tolerance here can never change what executes.
    """
    return _WHITESPACE_RE.sub(" ", cypher.strip().rstrip(";").strip())


# This dialect does not render the aggregate-only permission tier.
# The governed read returns nodes and relationships; the driver composes no
# aggregating projection in which a threshold could suppress a small group.
# The empty set is the fail-closed answer: `resolve_read_scope` refuses an
# aggregate grant rather than serving the raw rows the grant withholds. A
# dialect gains the tier only by explicitly declaring it can render one.
_SUPPORTED_AGGREGATION: frozenset = frozenset()


# This dialect renders NO mask style.
# The governed read returns nodes and relationships as stored; the
# driver composes no projection in which a property value could be transformed.
#
# A masked column is therefore REFUSED by `resolve_read_scope` before anything
# is composed — the driver never returns the raw value in place of a mask it
# cannot render (fail closed). The empty set is an honest answer, and an
# explicit one: silence is what kept masking a Postgres-and-Mongo-only feature
# while every other dialect refused the whole read without saying a mask had
# caused it.
_SUPPORTED_MASKS: frozenset = frozenset()


class Neo4jAccessPolicyMixin(AccessPolicyPort):
    """Implements ``SupportsAccessPolicy`` for Neo4j.

    Overrides :meth:`apply_access_policy` with native Cypher composition and
    adds the :meth:`execute_scoped` seam the governed SDK path calls.
    """

    def apply_access_policy(
        self,
        obj: ObjectRef,
        policy: AccessPolicy,
        available_columns: Sequence[str],
        action: Action = Action.READ,
        subject: str | None = None,
    ) -> dict[str, Any]:
        """Return the policy-scoped read of one label as ``{"cypher", "params"}``.

        ``obj.name`` is the node label (as listed by ``list_tables``),
        ``available_columns`` its property names. The emitted Cypher is
        ``MATCH (n:`Label`) [WHERE <filters>] RETURN <visible projection>``;
        every comparison value is bound in ``params``, and a ``":subject"``-
        templated filter binds the validated per-request subject as the
        ``$subject`` parameter. Raises
        :class:`~datalic_db_core.AccessDenied` when the policy forbids the
        read, masks every property, carries a non-canonical row filter, or
        needs a subject it does not (safely) have — no Cypher is produced.
        """
        # Shared, dialect-agnostic gate: evaluates the policy, materializes
        # the visible properties, and raises AccessDenied (fail-closed) on a
        # denied action or a fully-masked object. Defined once in db-core so
        # every dialect masks identically.
        decision, visible = resolve_read_scope(
            policy, obj, available_columns, action,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="neo4j",
        )

        # Shared subject gate: raises AccessDenied when a filter is templated
        # but no subject was provided, or the subject fails the strict value
        # allow-list. Returns None when no filter needs a subject.
        bound_subject = resolve_subject(decision.row_filters, subject)

        params: dict[str, Any] = {}
        predicates: list[str] = []
        for index, raw in enumerate(decision.row_filters):
            prop, value = self._parse_row_filter(raw)
            if value == SUBJECT_PLACEHOLDER:
                if bound_subject is None:
                    # resolve_subject only returns None when no filter's text
                    # carries the placeholder token; a parsed value equal to
                    # it anyway is a shape we refuse to run unbound.
                    raise AccessDenied(
                        "row filter is subject-templated (:subject) but no "
                        "subject was resolved for this request — refusing "
                        "rather than running the filter unbound (fail closed)"
                    )
                params["subject"] = bound_subject
                predicates.append(f"n.{_quote_identifier(prop)} = $subject")
            else:
                param_name = f"f{index}"
                params[param_name] = value
                predicates.append(f"n.{_quote_identifier(prop)} = ${param_name}")

        projection = ", ".join(
            f"n.{_quote_identifier(prop)} AS {_quote_identifier(prop)}"
            for prop in visible
        )
        where = f" WHERE {' AND '.join(predicates)}" if predicates else ""
        cypher = f"MATCH (n:{_quote_identifier(obj.name)}){where} RETURN {projection}"
        return {"cypher": cypher, "params": params}

    @staticmethod
    def _parse_row_filter(raw: str) -> tuple[str, Any]:
        """Parse one canonical structured row filter into ``(property, value)``.

        The only accepted form is the JSON object
        ``{"property": "<name>", "equals": <scalar>}`` — exactly those two
        keys, a non-empty string property name, and a bool / int / float /
        str comparison value. Everything else — free-form Cypher text,
        extra keys, nested operator documents, null — raises
        :class:`~datalic_db_core.AccessDenied`: the driver composes the
        predicate itself, so filter text is never spliced into Cypher, and
        silently dropping a filter it cannot enforce would widen access.
        """
        refusal = (
            "Neo4j row filters must be the canonical structured JSON form "
            '{"property": "<name>", "equals": <scalar>} — free-form Cypher '
            "text is not accepted (it would be an injection surface) and an "
            "unenforceable filter is refused rather than dropped (fail "
            f"closed): {raw!r}"
        )
        try:
            doc = json.loads(raw)
        except (json.JSONDecodeError, TypeError) as e:
            raise AccessDenied(refusal) from e
        if not isinstance(doc, dict) or set(doc) != _FILTER_KEYS:
            raise AccessDenied(refusal)
        prop = doc["property"]
        value = doc["equals"]
        if not isinstance(prop, str) or not prop:
            raise AccessDenied(refusal)
        if not isinstance(value, _SCALAR_TYPES):
            raise AccessDenied(refusal)
        return prop, value

    async def execute_scoped(
        self,
        query: str | dict | list,
        scopes: Mapping[str, dict[str, Any]],
        *,
        max_rows: int = 1000,
    ) -> QueryResponse:
        """Execute a payload under access-policy scopes — conservatively.

        ``scopes`` maps a label's listed name to the scope composed by
        :meth:`apply_access_policy` (``{"cypher", "params"}``). What runs:

        - A payload that IS a driver-composed scoped read (its text matches
          a scope's own ``cypher``, modulo whitespace and a trailing ``;``)
          executes with that scope's params, capped by ``max_rows``.
        - With no scopes at all, the payload is unconstrained and delegates
          to :meth:`execute` unchanged.
        - Anything else is refused with ``ValueError``: folding scopes into
          arbitrary Cypher safely requires parsing the query (unlabeled
          nodes, variable-length paths, subqueries, and procedures can all
          reach a scoped label), and a textual rewrite would leak masked
          properties. Fail closed beats a leaky fold.

        Write clauses (``CREATE`` / ``MERGE`` / ``DELETE`` / ``SET`` /
        ``REMOVE`` / mutating procedures / admin DDL) are refused up front
        by the repo's Cypher read-only guard, regardless of scope matching.
        """
        if not isinstance(query, str):
            raise ValueError("Neo4j requires Cypher query strings")

        # Read-only gate first: a mutation never executes on the governed
        # path, even if it somehow matched a scope's text.
        enforce_read_only_cypher(query)
        self._guard_read(query)

        if not scopes:
            # Nothing is constrained — the scoped read would equal a plain
            # read.
            return await self.execute(query, max_rows=max_rows)

        normalized = _normalize_cypher(query)
        for scope in scopes.values():
            if (
                isinstance(scope, dict)
                and isinstance(scope.get("cypher"), str)
                and _normalize_cypher(scope["cypher"]) == normalized
            ):
                return await self._execute_scope_read(scope, max_rows)

        raise ValueError(
            "This Neo4j connection carries an access policy with row filters "
            "or a column mask, and folding those constraints into arbitrary "
            "Cypher is not supported yet — doing it textually (without "
            "parsing the query) could reach a scoped label through an "
            "unlabeled node, a variable-length path, a subquery, or a "
            "procedure and leak masked data, so the query is refused instead "
            "(fail closed). Use the policy-scoped read the driver composes "
            "via apply_access_policy (execute_scoped runs that form as-is), "
            "or isolate tenants natively: one Neo4j database per tenant "
            "(multi-database, Neo4j 4.x+) or enterprise RBAC label/property "
            "privileges enforced by the server."
        )

    async def _execute_scope_read(
        self, scope: dict[str, Any], max_rows: int
    ) -> QueryResponse:
        """Run one driver-composed scoped read with its bound parameters.

        Fetches ``max_rows + 1`` via ``LIMIT`` so the ``truncated`` flag can
        report a further page, exactly as :meth:`execute` detects it by
        over-reading.
        """
        cypher: str = scope["cypher"]
        params: dict[str, Any] = dict(scope.get("params") or {})
        fetch = int(max_rows) + 1
        to_run = f"{cypher} LIMIT {fetch}"

        start = time.perf_counter()
        records = await self._run_query(to_run, **params)
        elapsed = int((time.perf_counter() - start) * 1000)

        rows = [
            {k: self._serialize_value(v) for k, v in record.items()}
            for record in records[:max_rows]
        ]
        columns = list(rows[0].keys()) if rows else []
        return QueryResponse(
            columns=columns,
            rows=rows,
            row_count=len(rows),
            execution_time_ms=elapsed,
            database_type=self.database_type,
            query=cypher,
            query_type="cypher",
            truncated=len(records) > max_rows,
        )
