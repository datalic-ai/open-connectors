"""Chroma access-policy enforcement — the ``SupportsAccessPolicy`` impl.

Folds an :class:`~datalic_db_core.AccessPolicy` into a native Chroma scope:
the policy's row filters become metadata ``where`` clauses AND-merged into
every read, the column mask becomes a visible-field list the driver enforces
on rows before they leave it (Chroma cannot project metadata fields
server-side). Chroma doesn't speak SQL, so the enforcement is a
wrap-don't-parse scope document consumed by
``ChromaConnector.execute_scoped`` — dialect-native code lives here and not
in datalic-db-core.

The scope shape — defined ONCE, here; ``execute_scoped`` is its only consumer:

.. code-block:: python

    {
        # One Chroma `where` clause AND-merged into the read's `where`
        # (None when the policy has no row filters).
        "where": {"tenant": {"$eq": "t1"}} | {"$and": [...]} | None,
        # Visible fields. The driver drops every other field from result
        # rows; 'document' only survives when listed here.
        "fields": ["<field>", ...],
    }

Guarantees the emitted scope upholds:

- **Column mask.** ``fields`` lists only the policy-allowed fields. The
  driver masks rows post-read. Chroma always returns each hit's ``id`` (it
  is the record address, not a metadata field), so a policy that masks
  ``id`` is refused rather than half-enforced.
- **Row filter.** Each policy ``row_filters`` entry is a JSON document — one
  Chroma ``where`` clause (e.g. ``{"tenant_id": {"$eq": "t1"}}``). Multiple
  clauses are combined with ``{"$and": [...]}``, so one filter can never
  widen another. A filter that isn't valid JSON, or doesn't decode to an
  object, raises :class:`~datalic_db_core.AccessDenied` — dropping it would
  widen access (fail closed).
- **Subject binding.** A row filter may be a TEMPLATE carrying the
  ``":subject"`` placeholder as a value — ``{"tenant_id": {"$eq":
  ":subject"}}`` — bound per request from the verified caller identity,
  never from model-generated input. The shared gate
  (:func:`~datalic_db_core.resolve_subject`) validates the subject; the
  binding here is structural, on the PARSED filter document (never text
  substitution on the JSON), replacing only string VALUES exactly equal to
  the placeholder. Keys are never substituted.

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
    SUBJECT_PLACEHOLDER,
    resolve_read_scope,
    resolve_subject,
)


# Chroma returns each hit's id as the record address, outside metadata — a
# field mask cannot suppress it, so a policy masking it is refused.
_UNMASKABLE_HIT_FIELDS = frozenset({"id"})


def merge_where_and(
    user_where: dict[str, Any] | None, policy_where: dict[str, Any] | None
) -> dict[str, Any] | None:
    """AND-merge the caller's ``where`` with the policy's ``where``.

    Chroma's ``$and`` requires at least two clauses, so a single surviving
    clause is returned bare. Returns ``None`` when neither side filters.
    The policy clause can only narrow the read — ``$and`` semantics mean the
    caller's clause can never widen past it.
    """
    clauses = [c for c in (user_where, policy_where) if c]
    if not clauses:
        return None
    if len(clauses) == 1:
        return clauses[0]
    return {"$and": clauses}


# This dialect does not render the aggregate-only permission tier.
# Chroma returns whole records from a vector search; it has no grouping
# stage in which a k-anonymity threshold could suppress a small group.
# The empty set is the fail-closed answer: `resolve_read_scope` refuses an
# aggregate grant rather than serving the raw rows the grant withholds. A
# dialect gains the tier only by explicitly declaring it can render one.
_SUPPORTED_AGGREGATION: frozenset = frozenset()


# This dialect renders NO mask style.
# Chroma returns whole records from a vector search; there is no
# projection stage in which a metadata value could be transformed.
#
# A masked column is therefore REFUSED by `resolve_read_scope` before anything
# is composed — the driver never returns the raw value in place of a mask it
# cannot render (fail closed). The empty set is an honest answer, and an
# explicit one: silence is what kept masking a Postgres-and-Mongo-only feature
# while every other dialect refused the whole read without saying a mask had
# caused it.
_SUPPORTED_MASKS: frozenset = frozenset()


class ChromaAccessPolicyMixin(AccessPolicyPort):
    """Implements ``SupportsAccessPolicy`` for Chroma.

    Overrides :meth:`apply_access_policy` with native scope composition
    (a metadata ``where`` clause + visible-field list); inherits the
    fail-loud ``NotImplementedError`` default only as documentation of the
    seam it fills.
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
        ``":subject"``-templated row filters (as a string value, at any
        nesting depth). Raises :class:`~datalic_db_core.AccessDenied` when
        the policy forbids the read, masks every field, masks the record
        ``id`` the driver cannot suppress, or a templated filter has no
        (safe) subject to bind — no scope is produced.
        """
        # Shared, dialect-agnostic gate: evaluates the policy, materializes
        # the visible fields, and raises AccessDenied (fail-closed) on a
        # denied action or a fully-masked object.
        decision, visible = resolve_read_scope(
            policy, obj, available_columns, action,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="chroma",
        )

        # Every Chroma result carries the record id outside metadata; the
        # field mask cannot remove it. Refuse instead of leaking.
        unmaskable = [
            c
            for c in _UNMASKABLE_HIT_FIELDS
            if c in available_columns and c not in visible
        ]
        if unmaskable:
            raise AccessDenied(
                f"policy masks {sorted(unmaskable)} on {obj.name}, but Chroma "
                f"returns the record id with every hit — the driver cannot "
                f"suppress it, so the read is refused rather than "
                f"half-enforced (fail closed)"
            )

        # Shared subject gate: raises AccessDenied when a filter is templated
        # but no subject was provided, or the subject fails the strict value
        # allow-list. Returns None when no filter needs a subject.
        bound_subject = resolve_subject(decision.row_filters, subject)

        clauses = self._where_clauses(decision.row_filters, bound_subject)
        where: dict[str, Any] | None = None
        for clause in clauses:
            where = merge_where_and(where, clause)

        return {"where": where, "fields": list(visible)}

    # ------------------------------------------------------------------
    # Native composition helpers (Chroma dialect — metadata `where`)
    # ------------------------------------------------------------------

    @classmethod
    def _where_clauses(
        cls, row_filters: tuple[str, ...], subject: str | None = None
    ) -> list[dict[str, Any]]:
        """Parse the policy's row filters into Chroma ``where`` clauses.

        Each filter is a JSON document — one Chroma ``where`` clause. The
        caller combines them with ``$and``, so no filter can widen another.
        An empty list means "no row filter" (the mask still applies).

        Fail-closed: a filter that is not valid JSON, or does not decode to
        an object, raises :class:`~datalic_db_core.AccessDenied` — silently
        dropping a filter would widen access.
        """
        clauses: list[dict[str, Any]] = []
        for raw in row_filters:
            if not raw or not raw.strip():
                continue
            try:
                doc = json.loads(raw)
            except (json.JSONDecodeError, TypeError) as e:
                raise AccessDenied(
                    f"row filter is not valid JSON and cannot be enforced as "
                    f"a Chroma where clause — refusing the read rather than "
                    f"dropping the filter (fail closed): {raw!r}"
                ) from e
            if not isinstance(doc, dict):
                raise AccessDenied(
                    f"row filter must decode to a Chroma where clause object, "
                    f"got {type(doc).__name__} — refusing the read "
                    f"(fail closed): {raw!r}"
                )
            if subject is not None:
                doc = cls._bind_subject(doc, subject)
            clauses.append(doc)
        return clauses

    @classmethod
    def _bind_subject(cls, node: Any, subject: str) -> Any:
        """Return ``node`` with every ``":subject"`` string VALUE replaced.

        Walks the parsed filter document recursively (dicts and lists). Only
        a string value exactly equal to the placeholder is substituted — dict
        KEYS are never touched. Structural substitution on the parsed
        document — never text mangling the JSON — so a subject value can
        never change the filter's shape, name a different field, or escape
        its position as a literal value.
        """
        if isinstance(node, dict):
            return {k: cls._bind_subject(v, subject) for k, v in node.items()}
        if isinstance(node, list):
            return [cls._bind_subject(item, subject) for item in node]
        if isinstance(node, str) and node == SUBJECT_PLACEHOLDER:
            return subject
        return node
