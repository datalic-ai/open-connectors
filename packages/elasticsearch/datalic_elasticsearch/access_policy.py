"""Elasticsearch access-policy enforcement — the ``SupportsAccessPolicy`` impl.

Folds an :class:`~datalic_db_core.AccessPolicy` into a native Elasticsearch
scope: the policy's row filters become ``bool.filter`` clauses, the column
mask becomes a ``_source`` inclusion list. Elasticsearch doesn't speak SQL, so
the enforcement is a wrap-don't-parse scope document consumed by
``ElasticsearchConnector.execute_scoped`` — dialect-native code lives here and
not in datalic-db-core.

The scope shape — defined ONCE, here; ``execute_scoped`` is its only consumer:

.. code-block:: python

    {
        # ES query clauses AND-ed into the search's bool.filter list.
        # May be [] when the policy has no row filters.
        "filter": [ {<es query clause>}, ... ],
        # Visible fields, applied as the _source INCLUSION list. A denied
        # field is never named, so it never comes back in _source.
        "source_includes": [ "<field>", ... ],
    }

Guarantees the emitted scope upholds:

- **Column mask.** ``source_includes`` is an inclusion list of only the
  policy-allowed fields. ``execute_scoped`` forces ``_source.includes`` to it
  (overriding, never merging, any caller-provided ``_source``). The driver's
  ``execute`` additionally injects hit METADATA (``_id``, ``_index``,
  ``_score``) into every row from outside ``_source`` — those cannot be
  suppressed by a ``_source`` mask, so a policy that masks ``_id`` (the one
  metadata field surfaced as a mapping column) is refused rather than
  half-enforced.
- **Row filter.** Each policy ``row_filters`` entry is a JSON document — one
  Elasticsearch query clause (e.g. ``{"term": {"tenant_id": "t1"}}``). All of
  them land in a single ``bool.filter`` list, which is AND semantics, so one
  filter can never widen another. A filter that isn't valid JSON, or doesn't
  decode to an object, raises :class:`~datalic_db_core.AccessDenied` —
  dropping it would widen access (fail closed).
- **Subject binding.** A row filter may be a TEMPLATE carrying the
  ``":subject"`` placeholder as a value — ``{"term": {"tenant_id":
  ":subject"}}`` — bound per request from the verified caller identity, never
  from model-generated input. The shared gate
  (:func:`~datalic_db_core.resolve_subject`) validates the subject; the
  binding here is structural, on the PARSED filter document (never text
  substitution on the JSON), replacing only string VALUES exactly equal to
  the placeholder. Keys are never substituted. A templated filter with no
  subject to bind, or an unsafe subject value, raises
  :class:`~datalic_db_core.AccessDenied` (fail closed).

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


# Hit metadata the driver's execute() injects into every row from OUTSIDE
# _source. A _source inclusion mask cannot suppress these; of them, only
# _id is surfaced as a mapping column, so only _id can be policy-masked —
# and when it is, the read is refused rather than half-enforced.
_UNMASKABLE_HIT_METADATA = frozenset({"_id"})


# The dialect's system namespaces: catalogs/objects that are never in
# the driver's object listing, so the governed object scan alone cannot
# block them — a query touching only these would run unscoped and could
# reveal objects the access policy hides. The governed exec path refuses
# any payload referencing them (shared check:
# datalic_db_core.assert_no_denied_namespaces).
GOVERNED_DENIED_NAMESPACES: tuple = (
    ".security",
    ".kibana",
    ".tasks",
)


# This dialect does not render the aggregate-only permission tier.
# The governed read here is a `_search` returning hits (documents), not
# an aggregation; a hit is a raw document, so the tier cannot be honored.
# The empty set is the fail-closed answer: `resolve_read_scope` refuses an
# aggregate grant rather than serving the raw rows the grant withholds. A
# dialect gains the tier only by explicitly declaring it can render one.
_SUPPORTED_AGGREGATION: frozenset = frozenset()


# This dialect renders NO mask style.
# A `_search` returns `_source` documents as stored; `_source`
# filtering can drop a field but cannot transform its value.
#
# A masked column is therefore REFUSED by `resolve_read_scope` before anything
# is composed — the driver never returns the raw value in place of a mask it
# cannot render (fail closed). The empty set is an honest answer, and an
# explicit one: silence is what kept masking a Postgres-and-Mongo-only feature
# while every other dialect refused the whole read without saying a mask had
# caused it.
_SUPPORTED_MASKS: frozenset = frozenset()


class ElasticsearchAccessPolicyMixin(AccessPolicyPort):
    """Implements ``SupportsAccessPolicy`` for Elasticsearch.

    Overrides :meth:`apply_access_policy` with native scope composition
    (``bool.filter`` clauses + ``_source`` inclusion list); inherits the
    fail-loud ``NotImplementedError`` default only as documentation of the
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
    ) -> dict[str, Any]:
        """Return the native scope for one index, shaped as documented above.

        ``subject`` is the per-request tenant value bound into
        ``":subject"``-templated row filters (as a string value, at any
        nesting depth). Raises :class:`~datalic_db_core.AccessDenied` when
        the policy forbids the read, masks every field, masks a hit-metadata
        field the driver cannot suppress (``_id``), or a templated filter has
        no (safe) subject to bind — no scope is produced.
        """
        # Shared, dialect-agnostic gate: evaluates the policy, materializes
        # the visible fields, and raises AccessDenied (fail-closed) on a
        # denied action or a fully-masked object. The masking logic is
        # defined once in db-core so all dialect families agree on it.
        decision, visible = resolve_read_scope(
            policy, obj, available_columns, action,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="elasticsearch",
        )

        # execute() copies _id (hit metadata) into every returned row — it
        # does not come from _source, so the inclusion mask cannot remove
        # it. Enforcing "mask _id" is impossible here; refuse instead of
        # returning a scope that silently leaks it.
        unmaskable = [
            c
            for c in _UNMASKABLE_HIT_METADATA
            if c in available_columns and c not in visible
        ]
        if unmaskable:
            raise AccessDenied(
                f"policy masks {sorted(unmaskable)} on {obj.name}, but "
                f"Elasticsearch returns these as hit metadata outside "
                f"_source — the driver cannot suppress them, so the read is "
                f"refused rather than half-enforced (fail closed)"
            )

        # Shared subject gate: raises AccessDenied when a filter is templated
        # but no subject was provided, or the subject fails the strict value
        # allow-list. Returns None when no filter needs a subject (a
        # provided-but-unused subject is ignored — binding only on demand).
        bound_subject = resolve_subject(decision.row_filters, subject)

        return {
            "filter": self._filter_clauses(decision.row_filters, bound_subject),
            "source_includes": list(visible),
        }

    # ------------------------------------------------------------------
    # Native composition helpers (ES dialect — bool.filter + _source)
    # ------------------------------------------------------------------

    @classmethod
    def _filter_clauses(
        cls, row_filters: tuple[str, ...], subject: str | None = None
    ) -> list[dict[str, Any]]:
        """Parse the policy's row filters into ``bool.filter`` clauses.

        Each filter is a JSON document — one Elasticsearch query clause. The
        returned list is meant for a ``bool.filter`` array, which AND-joins
        its clauses, so no filter can widen another. An empty list means "no
        row filter" (the mask still applies).

        When ``subject`` is a validated subject (from
        :func:`~datalic_db_core.resolve_subject`), every string VALUE in a
        parsed filter that is exactly the ``":subject"`` placeholder is
        replaced with it — structurally, at any nesting depth, never by text
        substitution on the raw JSON. Keys are never substituted.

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
                    f"an Elasticsearch query clause — refusing the read "
                    f"rather than dropping the filter (fail closed): {raw!r}"
                ) from e
            if not isinstance(doc, dict):
                raise AccessDenied(
                    f"row filter must decode to an Elasticsearch query "
                    f"clause object, got {type(doc).__name__} — refusing "
                    f"the read (fail closed): {raw!r}"
                )
            if subject is not None:
                doc = cls._bind_subject(doc, subject)
            clauses.append(doc)
        return clauses

    @classmethod
    def _bind_subject(cls, node: Any, subject: str) -> Any:
        """Return ``node`` with every ``":subject"`` string VALUE replaced.

        Walks the parsed filter document recursively (dicts and lists). Only
        a string value exactly equal to the placeholder is substituted — a
        value like ``":subject_kind"`` is left alone, and dict KEYS are never
        touched. The subject is bound as a STRING (its verified token form);
        an index storing numeric tenant ids needs a keyword sub-field or a
        filter written around that.

        Structural substitution on the parsed document — never text mangling
        the JSON — so a subject value can never change the filter's shape,
        name a different field, or escape its position as a literal value.
        """
        if isinstance(node, dict):
            return {k: cls._bind_subject(v, subject) for k, v in node.items()}
        if isinstance(node, list):
            return [cls._bind_subject(item, subject) for item in node]
        if isinstance(node, str) and node == SUBJECT_PLACEHOLDER:
            return subject
        return node
