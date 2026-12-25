"""Weaviate access-policy enforcement — the ``SupportsAccessPolicy`` impl.

Folds an :class:`~datalic_db_core.AccessPolicy` into a native Weaviate
scope: the policy's row filters become extra AND clauses (merged via
``Filter.all_of`` — an AND clause can never widen another), the column mask
becomes a ``return_properties`` inclusion list. Weaviate doesn't speak SQL,
so the enforcement is a wrap-don't-parse scope document consumed by
``WeaviateConnector.execute_scoped`` — dialect-native code lives here and
not in datalic-db-core.

The scope shape — defined ONCE, here; ``execute_scoped`` is its only consumer:

.. code-block:: python

    {
        # Filter documents in this repo's JSON filter shape (see
        # datalic_weaviate.filters), AND-ed into the query's filters via
        # an {"all": [...]} composite -> Filter.all_of. May be [] when the
        # policy has no row filters.
        "filter": [ {<filter doc>}, ... ],
        # Visible properties, applied as the return_properties INCLUSION
        # list. A denied property is never named, so it never comes back.
        "property_includes": [ "<property>", ... ],
    }

Guarantees the emitted scope upholds:

- **Column mask.** ``property_includes`` lists only the policy-allowed
  properties. ``execute_scoped`` forces ``return_properties`` to it
  (overriding, never merging, any caller projection). The object uuid is
  returned outside the properties and cannot be suppressed, so a policy
  that masks ``id`` is refused rather than half-enforced. Vectors are
  enforced by refusing ``include_vector`` on scoped reads — vectors are not
  properties, so the projection cannot mask them. Aggregations that
  reference a masked property are refused — a mean/sum/count over a masked
  column leaks its values through the metric.
- **Row filter.** Each policy ``row_filters`` entry is a JSON document in
  this repo's filter shape (e.g. ``{"path": "tenant_id", "op": "eq",
  "value": "t1"}``). All of them land in one ``Filter.all_of`` composition
  with the caller's filter, which is AND semantics, so no filter can widen
  another. A filter that isn't valid JSON, doesn't decode to an object, or
  doesn't compile to a Weaviate filter raises
  :class:`~datalic_db_core.AccessDenied` — dropping or guessing at it would
  widen access (fail closed).
- **Subject binding.** A row filter may be a TEMPLATE carrying the
  ``":subject"`` placeholder as a value — ``{"path": "tenant_id", "op":
  "eq", "value": ":subject"}`` — bound per request from the verified caller
  identity, never from model-generated input. The binding is structural, on
  the PARSED filter document (never text substitution on the JSON),
  replacing only string VALUES exactly equal to the placeholder. Keys are
  never substituted.

Fail-closed: a denied read (or one whose every field is masked) raises
:class:`~datalic_db_core.AccessDenied` from
:func:`~datalic_db_core.resolve_read_scope` — no scope is emitted.
"""

from __future__ import annotations

import json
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

# Row values the connector synthesizes from object metadata (not
# properties). A return_properties projection cannot suppress them, so a
# policy that masks one is refused rather than half-enforced. Only ``id``
# is surfaced as a schema column; ``score``/``score_kind`` are derived and
# carry no source data.
_UNMASKABLE_OBJECT_METADATA = frozenset({"id"})


# This dialect does not render the aggregate-only permission tier.
# Weaviate returns matched objects from a vector search; it has no grouping
# stage in which a k-anonymity threshold could suppress a small group.
# The empty set is the fail-closed answer: `resolve_read_scope` refuses an
# aggregate grant rather than serving the raw rows the grant withholds. A
# dialect gains the tier only by explicitly declaring it can render one.
_SUPPORTED_AGGREGATION: frozenset = frozenset()


# This dialect renders NO mask style.
# Weaviate returns matched objects from a vector search; there is
# no projection stage in which a property value could be transformed.
#
# A masked column is therefore REFUSED by `resolve_read_scope` before anything
# is composed — the driver never returns the raw value in place of a mask it
# cannot render (fail closed). The empty set is an honest answer, and an
# explicit one: silence is what kept masking a Postgres-and-Mongo-only feature
# while every other dialect refused the whole read without saying a mask had
# caused it.
_SUPPORTED_MASKS: frozenset = frozenset()


class WeaviateAccessPolicyMixin(AccessPolicyPort):
    """Implements ``SupportsAccessPolicy`` + policy-scoped execution for
    Weaviate."""

    def apply_access_policy(
        self,
        obj: ObjectRef,
        policy: AccessPolicy,
        available_columns: Sequence[str],
        action: Action = Action.READ,
        subject: str | None = None,
    ) -> dict[str, Any]:
        """Return the native scope for one collection, shaped as documented
        above.

        ``subject`` is the per-request tenant value bound into
        ``":subject"``-templated row filters. Raises
        :class:`~datalic_db_core.AccessDenied` when the policy forbids the
        read, masks every field, masks the unmaskable ``id`` metadata, a
        templated filter has no (safe) subject to bind, or a row filter is
        not expressible in this repo's filter shape — no scope is produced.
        """
        decision, visible = resolve_read_scope(
            policy, obj, available_columns, action,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="weaviate",
        )

        unmaskable = [
            c
            for c in _UNMASKABLE_OBJECT_METADATA
            if c in available_columns and c not in visible
        ]
        if unmaskable:
            raise AccessDenied(
                f"policy masks {sorted(unmaskable)} on {obj.name}, but "
                f"Weaviate returns these as object metadata outside the "
                f"properties — the driver cannot suppress them, so the read "
                f"is refused rather than half-enforced (fail closed)"
            )

        bound_subject = resolve_subject(decision.row_filters, subject)

        return {
            "filter": self._filter_documents(decision.row_filters, bound_subject),
            "property_includes": list(visible),
        }

    # ------------------------------------------------------------------
    # Policy-scoped execution (SupportsScopedExecute seam)
    # ------------------------------------------------------------------

    async def execute_scoped(
        self,
        query: str | dict | list,
        scopes: Mapping[str, dict[str, Any]],
        *,
        max_rows: int = 1000,
    ) -> QueryResponse:
        """Execute ``query`` with every read of a scoped collection resolved
        through its policy scope — wrap, don't parse.

        ``scopes`` maps a collection's listed name (Weaviate names are
        unqualified) to the scope composed by :meth:`apply_access_policy`.
        When the query's target collection is scoped:

        - the scope's filter documents are AND-merged with the caller's
          filter through an ``{"all": [...]}`` composite, which the
          connector compiles to ``Filter.all_of`` — the caller's filter can
          narrow but never widen what the policy allows;
        - ``return_properties`` is FORCED to the scope's
          ``property_includes`` projection — overriding, never merging, any
          caller projection (search ops only; aggregate has no projection);
        - ``include_vector`` is refused — vectors live outside the
          properties, so the projection cannot mask them (fail closed);
        - an ``aggregate`` whose metrics or ``group_by`` reference a
          property outside the visible set is refused — the metric values
          would leak the masked column (fail closed).

        An unscoped target runs through the plain :meth:`execute` path
        unchanged. Ops other than the read ops are handled by
        :meth:`execute` (write ops refused, unknown ops raise).
        """
        if isinstance(query, str):
            try:
                parsed = json.loads(query)
            except json.JSONDecodeError as e:
                raise ValueError(
                    "Weaviate `query` must be an op dict (a real dict) or "
                    "JSON encoding one. The string you sent could not be "
                    "parsed: " + str(e)
                ) from e
            return await self.execute_scoped(parsed, scopes, max_rows=max_rows)
        if not isinstance(query, dict):
            raise ValueError('Weaviate requires a query dict with an "op" key')

        body = dict(query)  # shallow copy — never mutate the caller's dict
        collection = body.get("collection")

        if not collection or str(collection) not in scopes:
            # Target touches no scoped collection — the scoped read would
            # equal a plain read.
            return await self.execute(query, max_rows=max_rows)

        scope = scopes[str(collection)]
        filter_docs = scope.get("filter")
        includes = scope.get("property_includes")
        if not isinstance(filter_docs, list) or not isinstance(includes, list):
            raise ValueError(
                f"malformed scope for collection {collection!r}: expected "
                '{"filter": [...], "property_includes": [...]} as composed '
                "by apply_access_policy"
            )

        if body.get("include_vector"):
            raise ValueError(
                f"include_vector is refused on access-policy-scoped "
                f"collection {collection!r}: vectors are returned outside "
                f"the properties, so the policy's projection cannot mask "
                f"them (fail closed)"
            )

        if body.get("op") == "aggregate":
            referenced: set[str] = set()
            for spec in body.get("metrics") or []:
                if isinstance(spec, dict) and isinstance(spec.get("property"), str):
                    referenced.add(spec["property"])
            group_by = body.get("group_by")
            if isinstance(group_by, str):
                referenced.add(group_by)
            elif isinstance(group_by, dict) and isinstance(group_by.get("prop"), str):
                referenced.add(group_by["prop"])
            outside = sorted(referenced - set(includes))
            if outside:
                raise ValueError(
                    f"aggregate references properties {outside} that the "
                    f"access policy masks on collection {collection!r} — "
                    f"metric values would leak the masked column, so the "
                    f"read is refused (fail closed)"
                )
        else:
            # Force the mask: override, never merge, any caller projection.
            body["return_properties"] = list(includes)

        if filter_docs:
            user_filter = body.get("filters")
            clauses = ([user_filter] if user_filter is not None else []) + list(filter_docs)
            body["filters"] = {"all": clauses}

        return await self.execute(body, max_rows=max_rows)

    # ------------------------------------------------------------------
    # Native composition helpers (Weaviate dialect — JSON filter docs +
    # return_properties projection)
    # ------------------------------------------------------------------

    @classmethod
    def _filter_documents(
        cls, row_filters: tuple[str, ...], subject: str | None = None
    ) -> list[dict[str, Any]]:
        """Parse the policy's row filters into this repo's JSON filter docs.

        Each filter is a JSON document in the shape
        :func:`datalic_weaviate.filters.compile_filter` accepts. The
        returned list is AND-merged into the query's filters, so no filter
        can widen another. An empty list means "no row filter" (the mask
        still applies).

        When ``subject`` is a validated subject (from
        :func:`~datalic_db_core.resolve_subject`), every string VALUE in a
        parsed filter that is exactly the ``":subject"`` placeholder is
        replaced with it — structurally, at any nesting depth, never by
        text substitution on the raw JSON. Keys are never substituted.

        Fail-closed: a filter that is not valid JSON, does not decode to an
        object, or does not compile to a Weaviate filter raises
        :class:`~datalic_db_core.AccessDenied` — silently dropping a filter
        would widen access.
        """
        # Imported here (not module top) so importing the mixin never pulls
        # the driver filter classes unless a policy is actually composed.
        from datalic_weaviate.filters import compile_filter

        documents: list[dict[str, Any]] = []
        for raw in row_filters:
            if not raw or not raw.strip():
                continue
            try:
                doc = json.loads(raw)
            except (json.JSONDecodeError, TypeError) as e:
                raise AccessDenied(
                    f"row filter is not valid JSON and cannot be enforced as "
                    f"a Weaviate filter — refusing the read rather than "
                    f"dropping the filter (fail closed): {raw!r}"
                ) from e
            if not isinstance(doc, dict):
                raise AccessDenied(
                    f"row filter must decode to a filter document object, "
                    f"got {type(doc).__name__} — refusing the read "
                    f"(fail closed): {raw!r}"
                )
            if subject is not None:
                doc = cls._bind_subject(doc, subject)
            try:
                compile_filter(doc)
            except ValueError as e:
                raise AccessDenied(
                    f"row filter does not express a valid Weaviate filter — "
                    f"refusing the read rather than running it unfiltered "
                    f"(fail closed): {raw!r} ({e})"
                ) from e
            documents.append(doc)
        return documents

    @classmethod
    def _bind_subject(cls, node: Any, subject: str) -> Any:
        """Return ``node`` with every ``":subject"`` string VALUE replaced.

        Walks the parsed filter document recursively (dicts and lists).
        Only a string value exactly equal to the placeholder is substituted
        — a value like ``":subject_kind"`` is left alone, and dict KEYS are
        never touched. Structural substitution on the parsed document —
        never text mangling the JSON — so a subject value can never change
        the filter's shape, name a different property, or escape its
        position as a literal value.
        """
        if isinstance(node, dict):
            return {k: cls._bind_subject(v, subject) for k, v in node.items()}
        if isinstance(node, list):
            return [cls._bind_subject(item, subject) for item in node]
        if isinstance(node, str) and node == SUBJECT_PLACEHOLDER:
            return subject
        return node
