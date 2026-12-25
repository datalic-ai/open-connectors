"""Qdrant access-policy enforcement — the ``SupportsAccessPolicy`` impl.

Folds an :class:`~datalic_db_core.AccessPolicy` into a native Qdrant scope:
the policy's row filters become extra ``must`` clauses (AND semantics — a
``must`` condition can never widen another), the column mask becomes a
payload projection list. Qdrant doesn't speak SQL, so the enforcement is a
wrap-don't-parse scope document consumed by
``QdrantConnector.execute_scoped`` — dialect-native code lives here and not
in datalic-db-core.

The scope shape — defined ONCE, here; ``execute_scoped`` is its only consumer:

.. code-block:: python

    {
        # Qdrant filter conditions AND-ed into the request's filter.must
        # list. May be [] when the policy has no row filters.
        "filter": [ {<qdrant condition>}, ... ],
        # Visible payload fields, applied as the with_payload INCLUSION
        # list. A denied field is never named, so it never comes back.
        "payload_includes": [ "<field>", ... ],
    }

Guarantees the emitted scope upholds:

- **Column mask.** ``payload_includes`` lists only the policy-allowed payload
  fields. ``execute_scoped`` forces ``with_payload`` to it (overriding, never
  merging, any caller projection). Point ids are returned outside the
  payload and cannot be suppressed by a payload projection, so a policy that
  masks ``id`` is refused rather than half-enforced. Vector columns are
  enforced by forbidding ``with_vectors`` on scoped reads entirely — vectors
  are not payload, so the projection cannot mask them.
- **Row filter.** Each policy ``row_filters`` entry is a JSON document — one
  Qdrant filter condition (e.g. ``{"key": "tenant_id", "match": {"value":
  "t1"}}``). All of them land in the request's single ``must`` list, which
  is AND semantics. A filter that isn't valid JSON, doesn't decode to an
  object, or doesn't validate as a Qdrant condition raises
  :class:`~datalic_db_core.AccessDenied` — dropping or guessing at it would
  widen access (fail closed).
- **Subject binding.** A row filter may be a TEMPLATE carrying the
  ``":subject"`` placeholder as a value — ``{"key": "tenant_id", "match":
  {"value": ":subject"}}`` — bound per request from the verified caller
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

# Row values the connector synthesizes from point metadata (not payload).
# A payload projection cannot suppress them, so a policy that masks one is
# refused rather than half-enforced. Only ``id`` is surfaced as a schema
# column; ``score``/``score_kind`` are derived and carry no source data.
_UNMASKABLE_POINT_METADATA = frozenset({"id"})


# This dialect does not render the aggregate-only permission tier.
# Qdrant returns matched points and their payloads; it has no grouping
# stage in which a k-anonymity threshold could suppress a small group.
# The empty set is the fail-closed answer: `resolve_read_scope` refuses an
# aggregate grant rather than serving the raw rows the grant withholds. A
# dialect gains the tier only by explicitly declaring it can render one.
_SUPPORTED_AGGREGATION: frozenset = frozenset()


# This dialect renders NO mask style.
# Qdrant returns matched points and their payloads as stored; there
# is no projection stage in which a value could be transformed.
#
# A masked column is therefore REFUSED by `resolve_read_scope` before anything
# is composed — the driver never returns the raw value in place of a mask it
# cannot render (fail closed). The empty set is an honest answer, and an
# explicit one: silence is what kept masking a Postgres-and-Mongo-only feature
# while every other dialect refused the whole read without saying a mask had
# caused it.
_SUPPORTED_MASKS: frozenset = frozenset()


class QdrantAccessPolicyMixin(AccessPolicyPort):
    """Implements ``SupportsAccessPolicy`` + policy-scoped execution for Qdrant."""

    def apply_access_policy(
        self,
        obj: ObjectRef,
        policy: AccessPolicy,
        available_columns: Sequence[str],
        action: Action = Action.READ,
        subject: str | None = None,
    ) -> dict[str, Any]:
        """Return the native scope for one collection, shaped as documented above.

        ``subject`` is the per-request tenant value bound into
        ``":subject"``-templated row filters. Raises
        :class:`~datalic_db_core.AccessDenied` when the policy forbids the
        read, masks every field, masks the unmaskable ``id`` metadata, a
        templated filter has no (safe) subject to bind, or a row filter is
        not expressible as a Qdrant condition — no scope is produced.
        """
        decision, visible = resolve_read_scope(
            policy, obj, available_columns, action,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="qdrant",
        )

        unmaskable = [
            c
            for c in _UNMASKABLE_POINT_METADATA
            if c in available_columns and c not in visible
        ]
        if unmaskable:
            raise AccessDenied(
                f"policy masks {sorted(unmaskable)} on {obj.name}, but Qdrant "
                f"returns these as point metadata outside the payload — the "
                f"driver cannot suppress them, so the read is refused rather "
                f"than half-enforced (fail closed)"
            )

        bound_subject = resolve_subject(decision.row_filters, subject)

        return {
            "filter": self._filter_conditions(decision.row_filters, bound_subject),
            "payload_includes": list(visible),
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

        ``scopes`` maps a collection's listed name (Qdrant names are
        unqualified) to the scope composed by :meth:`apply_access_policy`.
        When the query's target collection is scoped:

        - the scope's conditions are APPENDED to the request filter's
          ``must`` list (creating the filter when absent). ``must`` is AND
          semantics, so caller ``should`` / ``must_not`` clauses can narrow
          but never widen what the policy allows;
        - ``with_payload`` is FORCED to the scope's ``payload_includes``
          projection — overriding, never merging, any caller projection;
        - ``with_vectors`` is refused — vectors live outside the payload, so
          the projection cannot mask them (fail closed);
        - the ``retrieve`` op is refused — it takes no filter, so the
          policy's row filter cannot apply. Use a ``scroll`` with a
          ``has_id`` condition instead, which IS wrapped.

        An unscoped target runs through the plain :meth:`execute` path
        unchanged. Ops other than the read ops are handled by
        :meth:`execute` (write ops refused, unknown ops raise).
        """
        if isinstance(query, str):
            try:
                parsed = json.loads(query)
            except json.JSONDecodeError as e:
                raise ValueError(
                    "Qdrant `query` must be an op dict (a real dict) or JSON "
                    "encoding one. The string you sent could not be parsed: "
                    + str(e)
                ) from e
            return await self.execute_scoped(parsed, scopes, max_rows=max_rows)
        if not isinstance(query, dict):
            raise ValueError('Qdrant requires a query dict with an "op" key')

        body = dict(query)  # shallow copy — never mutate the caller's dict
        collection = body.get("collection") or body.get("collection_name")

        if not collection or str(collection) not in scopes:
            # Target touches no scoped collection — the scoped read would
            # equal a plain read.
            return await self.execute(query, max_rows=max_rows)

        scope = scopes[str(collection)]
        conditions = scope.get("filter")
        includes = scope.get("payload_includes")
        if not isinstance(conditions, list) or not isinstance(includes, list):
            raise ValueError(
                f"malformed scope for collection {collection!r}: expected "
                '{"filter": [...], "payload_includes": [...]} as composed by '
                "apply_access_policy"
            )

        op = body.get("op")
        if op == "retrieve":
            raise ValueError(
                f"the retrieve op is refused on access-policy-scoped "
                f"collection {collection!r}: retrieve takes no filter, so the "
                f"policy's row filter cannot apply (fail closed). Use "
                f'{{"op": "scroll", "filter": {{"must": [{{"has_id": '
                f'[...]}}]}}}} instead — that path is policy-wrapped.'
            )

        if body.get("with_vectors"):
            raise ValueError(
                f"with_vectors is refused on access-policy-scoped collection "
                f"{collection!r}: vectors are returned outside the payload, "
                f"so the policy's payload projection cannot mask them "
                f"(fail closed)"
            )

        user_filter = body.get("filter")
        if user_filter is None:
            user_filter = {}
        if not isinstance(user_filter, dict):
            raise ValueError(
                f"filter must be a dict with must/should/must_not lists, got "
                f"{type(user_filter).__name__}"
            )
        must = user_filter.get("must")
        if must is None:
            must = []
        if not isinstance(must, list):
            # Qdrant also accepts a single bare condition for `must`.
            must = [must]
        composed = dict(user_filter)
        composed["must"] = list(must) + list(conditions)

        body["filter"] = composed
        # Force the mask: override, never merge, any caller projection.
        body["with_payload"] = list(includes)
        body["with_vectors"] = False

        return await self.execute(body, max_rows=max_rows)

    # ------------------------------------------------------------------
    # Native composition helpers (Qdrant dialect — must conditions +
    # payload projection)
    # ------------------------------------------------------------------

    @classmethod
    def _filter_conditions(
        cls, row_filters: tuple[str, ...], subject: str | None = None
    ) -> list[dict[str, Any]]:
        """Parse the policy's row filters into Qdrant ``must`` conditions.

        Each filter is a JSON document — one Qdrant filter condition. The
        returned list is meant for a filter's ``must`` array, which AND-joins
        its conditions, so no filter can widen another. An empty list means
        "no row filter" (the mask still applies).

        When ``subject`` is a validated subject (from
        :func:`~datalic_db_core.resolve_subject`), every string VALUE in a
        parsed filter that is exactly the ``":subject"`` placeholder is
        replaced with it — structurally, at any nesting depth, never by text
        substitution on the raw JSON. Keys are never substituted.

        Fail-closed: a filter that is not valid JSON, does not decode to an
        object, or does not validate as a Qdrant condition raises
        :class:`~datalic_db_core.AccessDenied` — silently dropping a filter
        would widen access.
        """
        # Imported here (not module top) so importing the mixin never pulls
        # the driver models unless a policy is actually composed.
        from qdrant_client import models

        conditions: list[dict[str, Any]] = []
        for raw in row_filters:
            if not raw or not raw.strip():
                continue
            try:
                doc = json.loads(raw)
            except (json.JSONDecodeError, TypeError) as e:
                raise AccessDenied(
                    f"row filter is not valid JSON and cannot be enforced as "
                    f"a Qdrant filter condition — refusing the read rather "
                    f"than dropping the filter (fail closed): {raw!r}"
                ) from e
            if not isinstance(doc, dict):
                raise AccessDenied(
                    f"row filter must decode to a Qdrant filter condition "
                    f"object, got {type(doc).__name__} — refusing the read "
                    f"(fail closed): {raw!r}"
                )
            if subject is not None:
                doc = cls._bind_subject(doc, subject)
            try:
                models.Filter.model_validate({"must": [doc]})
            except Exception as e:
                raise AccessDenied(
                    f"row filter does not express a valid Qdrant filter "
                    f"condition — refusing the read rather than running it "
                    f"unfiltered (fail closed): {raw!r} ({e})"
                ) from e
            conditions.append(doc)
        return conditions

    @classmethod
    def _bind_subject(cls, node: Any, subject: str) -> Any:
        """Return ``node`` with every ``":subject"`` string VALUE replaced.

        Walks the parsed filter document recursively (dicts and lists). Only
        a string value exactly equal to the placeholder is substituted — a
        value like ``":subject_kind"`` is left alone, and dict KEYS are never
        touched. Structural substitution on the parsed document — never text
        mangling the JSON — so a subject value can never change the filter's
        shape, name a different field, or escape its position as a literal
        value.
        """
        if isinstance(node, dict):
            return {k: cls._bind_subject(v, subject) for k, v in node.items()}
        if isinstance(node, list):
            return [cls._bind_subject(item, subject) for item in node]
        if isinstance(node, str) and node == SUBJECT_PLACEHOLDER:
            return subject
        return node
