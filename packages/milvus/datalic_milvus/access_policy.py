"""Milvus access-policy enforcement — the ``SupportsAccessPolicy`` impl.

Folds an :class:`~datalic_db_core.AccessPolicy` into a native Milvus scope:
the policy's row filters compile to a Milvus boolean expression AND-merged
into every read, the column mask becomes the ``output_fields`` projection
the driver forces server-side, and partition-grain rules become a partition
allow-list passed as ``partition_names``. Milvus doesn't speak SQL, so the
enforcement is a wrap-don't-parse scope document consumed by
``MilvusConnector.execute_scoped`` — dialect-native code lives here and not
in datalic-db-core.

The scope shape — defined ONCE, here; ``execute_scoped`` is its only
consumer:

.. code-block:: python

    {
        # Milvus boolean expression AND-merged into the read's filter
        # (None when the policy has no row filters).
        "expr": 'tenant_id == "t1"' | None,
        # Visible fields. The driver forces output_fields to (visible ∩
        # scalar fields) server-side and masks rows again before they
        # leave it.
        "fields": ["<field>", ...],
        # Partition allow-list, or None for "all partitions". Composed
        # from partition-grain policy entries (see below).
        "partitions": ["<partition>", ...] | None,
    }

Guarantees the emitted scope upholds:

- **Column mask.** ``fields`` lists only the policy-allowed fields.
  ``execute_scoped`` forces ``output_fields`` to the visible scalar fields
  (overriding, never merging, any caller list) and drops every other key
  from result rows — including the pk column when the policy masks it
  (search hits carry the pk as ``id``; the driver strips it post-read).
- **Row filter.** Each policy ``row_filters`` entry is a JSON document —
  one structured filter dict (the same grammar ``vector_search`` accepts,
  e.g. ``{"tenant_id": {"$eq": "t1"}}``). Every filter compiles through
  the injection-safe compiler in :mod:`datalic_milvus.expr` and the
  results AND-merge, so one filter can never widen another and a filter
  VALUE can never change the expression shape. A filter that is not valid
  JSON, does not decode to an object, or that the expression grammar
  cannot express raises :class:`~datalic_db_core.AccessDenied` — dropping
  or passing it through unchecked would widen access (fail closed).
- **Partition allow/deny.** A partition-grain rule is expressed as a
  policy object whose ``schema`` is the COLLECTION name and whose ``name``
  is the PARTITION name (partitions live inside a collection the way
  tables live inside a schema). When any partition entry exists for the
  collection, the scope's ``partitions`` becomes the allow-list of
  partitions granted read (or better); a collection with partition entries
  but none readable is refused. No partition entries → ``partitions`` is
  ``None`` (the whole collection, as granted at collection level).
- **Subject binding.** A row filter may be a TEMPLATE carrying the
  ``":subject"`` placeholder as a value — ``{"tenant_id": {"$eq":
  ":subject"}}`` — bound per request from the verified caller identity,
  never from model-generated input. The shared gate
  (:func:`~datalic_db_core.resolve_subject`) validates the subject; the
  binding here is structural, on the PARSED filter document (never text
  substitution), replacing only string VALUES exactly equal to the
  placeholder. Keys are never substituted, and the bound value then goes
  through the same escaping compiler as any other literal.

Fail-closed: a denied read (or one whose every field is masked) raises
:class:`~datalic_db_core.AccessDenied` from
:func:`~datalic_db_core.resolve_read_scope` — no scope is emitted.
"""

from __future__ import annotations

import json
from typing import Any, Sequence

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    AccessPolicyPort,
    Action,
    ObjectRef,
    Permission,
    SUBJECT_PLACEHOLDER,
    resolve_read_scope,
    resolve_subject,
)

from datalic_milvus.expr import compile_filter, merge_expr_and


# This dialect does not render the aggregate-only permission tier.
# Milvus returns matched entities from a vector search; it has no grouping
# stage in which a k-anonymity threshold could suppress a small group.
# The empty set is the fail-closed answer: `resolve_read_scope` refuses an
# aggregate grant rather than serving the raw rows the grant withholds. A
# dialect gains the tier only by explicitly declaring it can render one.
_SUPPORTED_AGGREGATION: frozenset = frozenset()


# This dialect renders NO mask style.
# Milvus returns matched entities from a vector search; there is no
# projection stage in which a field value could be transformed.
#
# A masked column is therefore REFUSED by `resolve_read_scope` before anything
# is composed — the driver never returns the raw value in place of a mask it
# cannot render (fail closed). The empty set is an honest answer, and an
# explicit one: silence is what kept masking a Postgres-and-Mongo-only feature
# while every other dialect refused the whole read without saying a mask had
# caused it.
_SUPPORTED_MASKS: frozenset = frozenset()


class MilvusAccessPolicyMixin(AccessPolicyPort):
    """Implements ``SupportsAccessPolicy`` for Milvus.

    Overrides :meth:`apply_access_policy` with native scope composition
    (a compiled boolean expression + visible-field list + partition
    allow-list); inherits the fail-loud ``NotImplementedError`` default
    only as documentation of the seam it fills.
    """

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
        read, masks every field, a filter cannot be compiled to a Milvus
        expression, a templated filter has no (safe) subject to bind, or
        partition-grain entries exist but grant no partition — no scope is
        produced.
        """
        # Shared, dialect-agnostic gate: evaluates the policy, materializes
        # the visible fields, and raises AccessDenied (fail-closed) on a
        # denied action or a fully-masked object.
        decision, visible = resolve_read_scope(
            policy, obj, available_columns, action,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="milvus",
        )

        # Shared subject gate: raises AccessDenied when a filter is
        # templated but no subject was provided, or the subject fails the
        # strict value allow-list. Returns None when no filter needs one.
        bound_subject = resolve_subject(decision.row_filters, subject)

        exprs = self._compiled_filters(decision.row_filters, bound_subject)
        expr = merge_expr_and(*exprs) or None

        return {
            "expr": expr,
            "fields": list(visible),
            "partitions": self._partition_allow_list(obj, policy),
        }

    # ------------------------------------------------------------------
    # Native composition helpers (Milvus dialect — boolean expressions)
    # ------------------------------------------------------------------

    @classmethod
    def _compiled_filters(
        cls, row_filters: tuple[str, ...], subject: str | None = None
    ) -> list[str]:
        """Parse + compile the policy's row filters to Milvus expressions.

        Each filter is a JSON document — one structured filter dict. The
        caller AND-merges the compiled expressions, so no filter can widen
        another. An empty list means "no row filter" (the mask still
        applies).

        Fail-closed: a filter that is not valid JSON, does not decode to
        an object, or that the expression grammar cannot express raises
        :class:`~datalic_db_core.AccessDenied` — silently dropping a
        filter (or passing an uncompiled shape through) would widen access.
        """
        exprs: list[str] = []
        for raw in row_filters:
            if not raw or not raw.strip():
                continue
            try:
                doc = json.loads(raw)
            except (json.JSONDecodeError, TypeError) as e:
                raise AccessDenied(
                    f"row filter is not valid JSON and cannot be enforced "
                    f"as a Milvus expression — refusing the read rather "
                    f"than dropping the filter (fail closed): {raw!r}"
                ) from e
            if not isinstance(doc, dict):
                raise AccessDenied(
                    f"row filter must decode to a structured filter dict, "
                    f"got {type(doc).__name__} — refusing the read "
                    f"(fail closed): {raw!r}"
                )
            if subject is not None:
                doc = cls._bind_subject(doc, subject)
            try:
                exprs.append(compile_filter(doc))
            except ValueError as e:
                raise AccessDenied(
                    f"row filter cannot be expressed as a Milvus boolean "
                    f"expression — refusing the read rather than running "
                    f"it unfiltered (fail closed): {e}"
                ) from e
        return exprs

    @classmethod
    def _bind_subject(cls, node: Any, subject: str) -> Any:
        """Return ``node`` with every ``":subject"`` string VALUE replaced.

        Walks the parsed filter document recursively (dicts and lists).
        Only a string value exactly equal to the placeholder is
        substituted — dict KEYS are never touched. Structural substitution
        on the parsed document — never text mangling — and the bound value
        still passes through the escaping compiler, so a subject can never
        change the filter's shape, name a different field, or escape its
        position as a literal value.
        """
        if isinstance(node, dict):
            return {k: cls._bind_subject(v, subject) for k, v in node.items()}
        if isinstance(node, list):
            return [cls._bind_subject(item, subject) for item in node]
        if isinstance(node, str) and node == SUBJECT_PLACEHOLDER:
            return subject
        return node

    @staticmethod
    def _partition_allow_list(
        obj: ObjectRef, policy: AccessPolicy
    ) -> list[str] | None:
        """Compose the partition allow-list for ``obj`` (a collection).

        Partition-grain rules are policy objects keyed
        ``ObjectRef(database=<db>, schema=<collection>, name=<partition>)``
        — the partition sits inside the collection the way a table sits
        inside a schema. When any such entry exists for this collection,
        only the partitions granted READ (or better) are readable;
        everything unlisted is denied (allow-list semantics). Raises
        :class:`~datalic_db_core.AccessDenied` when entries exist but none
        grants read. Returns ``None`` when the policy has no
        partition-grain entries (all partitions, as granted at collection
        level).
        """
        entries = {
            ref.name: grant
            for ref, grant in policy.objects.items()
            if ref.schema == obj.name and ref.database == obj.database
        }
        if not entries:
            return None
        allowed = sorted(
            name
            for name, grant in entries.items()
            if grant.permission in (Permission.READ, Permission.WRITE)
        )
        if not allowed:
            raise AccessDenied(
                f"partition-grain policy entries exist for collection "
                f"{obj.name!r} but none grants read — refusing the read "
                f"(fail closed)"
            )
        return allowed
