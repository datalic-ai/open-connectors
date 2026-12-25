"""Pinecone access-policy enforcement — the ``SupportsAccessPolicy`` impl.

Folds an :class:`~datalic_db_core.AccessPolicy` into a native Pinecone scope:
the policy's row filters become metadata-filter clauses AND-merged into the
query ``filter``; the column mask becomes a visible-metadata-field list the
driver applies when it builds result rows (Pinecone's ``include_metadata`` is
all-or-nothing — there is no server-side field projection — so the mask is
enforced at the row-building seam inside the driver, before anything leaves
it). Dialect-native composition lives here, not in datalic-db-core.

The scope shape — defined ONCE, here; ``execute_scoped`` is its only consumer:

.. code-block:: python

    {
        # Pinecone metadata-filter clauses AND-merged (via $and) into the
        # query's filter. May be [] when the policy has no row filters.
        "filter": [ {<metadata filter clause>}, ... ],
        # Metadata fields allowed in result rows. A denied field is stripped
        # from every row before the response leaves the driver.
        "visible_fields": [ "<field>", ... ],
    }

Scoping granularity: a policy entry can target a whole index (the
``list_tables`` index entry — ``ObjectRef(name=index)``) or one namespace
(the namespace entry — ``ObjectRef(name=ns, schema=index)``). The scopes
mapping handed to ``execute_scoped`` is keyed by the entry's
``fully_qualified`` name (``"idx"`` or ``"idx/ns"``); when both an index
scope and a namespace scope match one read, BOTH apply (filters AND, visible
fields intersect) — narrowing only.

Fail-closed refusals:

- denied read / fully-masked object → :class:`~datalic_db_core.AccessDenied`
  from ``resolve_read_scope`` (no scope emitted).
- a policy that masks ``id`` → refused: every Pinecone read is id-addressed
  and every row carries the record id; the driver cannot suppress it.
- a row filter that is not valid JSON, or not an object →
  :class:`~datalic_db_core.AccessDenied` (dropping it would widen access).
- a templated filter with no (or an unsafe) subject →
  :class:`~datalic_db_core.AccessDenied` via the shared
  :func:`~datalic_db_core.resolve_subject` gate.
- at execution time (``execute_scoped``): ops that cannot carry a metadata
  filter server-side (``fetch``, ``list``, ``describe_stats``) are refused on
  a scoped target — Pinecone applies filters only on ``query``, and running
  an unfilterable read would bypass the row filter (inexpressible → refuse).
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


# Row keys the driver emits that a metadata mask cannot cover. ``id`` is the
# record's identity — present on every read path (query match, fetch key,
# list page) — so a policy masking it is refused rather than half-enforced.
_UNMASKABLE_ROW_KEYS = frozenset({"id"})


# This dialect does not render the aggregate-only permission tier.
# Pinecone returns matched vectors and their metadata; it has no grouping
# stage in which a k-anonymity threshold could suppress a small group.
# The empty set is the fail-closed answer: `resolve_read_scope` refuses an
# aggregate grant rather than serving the raw rows the grant withholds. A
# dialect gains the tier only by explicitly declaring it can render one.
_SUPPORTED_AGGREGATION: frozenset = frozenset()


# This dialect renders NO mask style.
# Pinecone returns matched vectors and their metadata as stored;
# there is no projection stage in which a value could be transformed.
#
# A masked column is therefore REFUSED by `resolve_read_scope` before anything
# is composed — the driver never returns the raw value in place of a mask it
# cannot render (fail closed). The empty set is an honest answer, and an
# explicit one: silence is what kept masking a Postgres-and-Mongo-only feature
# while every other dialect refused the whole read without saying a mask had
# caused it.
_SUPPORTED_MASKS: frozenset = frozenset()


class PineconeAccessPolicyMixin(AccessPolicyPort):
    """Implements ``SupportsAccessPolicy`` for Pinecone.

    Overrides :meth:`apply_access_policy` with native scope composition
    (metadata-filter clauses + visible-field list); inherits the fail-loud
    ``NotImplementedError`` default only as documentation of the seam.
    """

    def apply_access_policy(
        self,
        obj: ObjectRef,
        policy: AccessPolicy,
        available_columns: Sequence[str],
        action: Action = Action.READ,
        subject: str | None = None,
    ) -> dict[str, Any]:
        """Return the native scope for one index or namespace (shape above).

        ``obj`` is the ``list_tables`` entry being scoped: an index entry
        (``name=index, schema=None``) or a namespace entry (``name=ns,
        schema=index``). ``subject`` is the per-request tenant value bound
        into ``":subject"``-templated row filters. Raises
        :class:`~datalic_db_core.AccessDenied` when the policy forbids the
        read, masks every field, or masks ``id`` — no scope is produced.
        """
        decision, visible = resolve_read_scope(
            policy, obj, available_columns, action,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="pinecone",
        )

        unmaskable = [
            c
            for c in _UNMASKABLE_ROW_KEYS
            if c in available_columns and c not in visible
        ]
        if unmaskable:
            raise AccessDenied(
                f"policy masks {sorted(unmaskable)} on {obj.name}, but every "
                f"Pinecone read is id-addressed and every row carries the "
                f"record id — the driver cannot suppress it, so the read is "
                f"refused rather than half-enforced (fail closed)"
            )

        bound_subject = resolve_subject(decision.row_filters, subject)

        return {
            "filter": self._filter_clauses(decision.row_filters, bound_subject),
            "visible_fields": list(visible),
        }

    # ------------------------------------------------------------------
    # Native composition helpers (Pinecone metadata-filter dialect)
    # ------------------------------------------------------------------

    @classmethod
    def _filter_clauses(
        cls, row_filters: tuple[str, ...], subject: str | None = None
    ) -> list[dict[str, Any]]:
        """Parse the policy's row filters into Pinecone metadata-filter clauses.

        Each filter is a JSON document — one Pinecone metadata-filter clause
        (e.g. ``{"tenant_id": {"$eq": "t1"}}``). The returned list is meant
        for a ``$and`` merge, so no filter can widen another. An empty list
        means "no row filter" (the field mask still applies).

        When ``subject`` is a validated subject, every string VALUE in a
        parsed filter exactly equal to the ``":subject"`` placeholder is
        replaced — structurally on the parsed document, at any nesting depth,
        never by text substitution on the raw JSON. Keys are never
        substituted.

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
                    f"a Pinecone metadata-filter clause — refusing the read "
                    f"rather than dropping the filter (fail closed): {raw!r}"
                ) from e
            if not isinstance(doc, dict):
                raise AccessDenied(
                    f"row filter must decode to a Pinecone metadata-filter "
                    f"object, got {type(doc).__name__} — refusing the read "
                    f"(fail closed): {raw!r}"
                )
            if subject is not None:
                doc = cls._bind_subject(doc, subject)
            clauses.append(doc)
        return clauses

    @classmethod
    def _bind_subject(cls, node: Any, subject: str) -> Any:
        """Return ``node`` with every ``":subject"`` string VALUE replaced.

        Structural substitution on the parsed document — a subject value can
        never change the filter's shape, name a different field, or escape
        its position as a literal value. Only a string value exactly equal to
        the placeholder is substituted; dict KEYS are never touched.
        """
        if isinstance(node, dict):
            return {k: cls._bind_subject(v, subject) for k, v in node.items()}
        if isinstance(node, list):
            return [cls._bind_subject(item, subject) for item in node]
        if isinstance(node, str) and node == SUBJECT_PLACEHOLDER:
            return subject
        return node
