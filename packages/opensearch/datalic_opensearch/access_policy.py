"""OpenSearch access-policy enforcement — the ``SupportsAccessPolicy`` impl.

Folds an :class:`~datalic_db_core.AccessPolicy` into a native OpenSearch
scope: the policy's row filters become Query DSL filter clauses, the column
mask becomes a ``_source`` inclusion list. OpenSearch doesn't speak SQL, so
enforcement is a search-body fragment, not a ``WHERE`` clause — the whole
reason dialect-native code lives here and not in datalic-db-core.

THE SCOPE SHAPE (defined once, here)
====================================
:meth:`apply_access_policy` returns::

    {
        "filter":          [<Query DSL clause>, ...],   # AND-ed row filters
        "source_includes": [<visible field name>, ...], # _source inclusion mask
    }

Only :meth:`~datalic_opensearch.connector.OpenSearchConnector.execute_scoped`
needs to understand this shape: it wraps the user's query as
``{"bool": {"must": [<user query or match_all>], "filter": [<clauses>]}}``
and forces ``_source.includes`` to the visible fields. The clauses go under
``bool.filter`` (never ``should``), so every filter applies — AND, not OR —
and one filter can never widen another.

Guarantees the emitted scope upholds:

- **Column mask.** ``source_includes`` is an *inclusion* list naming only the
  policy-allowed fields. A denied field is never named, so ``_source``
  filtering never returns it. Response paths the ``_source`` mask cannot
  cover are refused at compose time (fail-closed) rather than leaked:

  - ``_id`` rides on every hit as metadata outside ``_source`` (and the
    driver surfaces it as a result column), so a policy that masks ``_id``
    raises :class:`~datalic_db_core.AccessDenied` — ``_source`` filtering
    cannot suppress it.
  - a visible field that is a dot-path *ancestor* of a masked field (e.g.
    ``user`` visible while ``user.ssn`` is denied) raises too: including
    the parent object would return the denied child inside it.

- **Row filter.** Each policy ``row_filters`` entry is a JSON *object* — one
  OpenSearch query clause (e.g. ``{"term": {"tenant_id": "acme"}}``). A
  filter that isn't valid JSON, or doesn't decode to an object, is a
  fail-closed error (dropping it would widen access) — it raises
  :class:`~datalic_db_core.AccessDenied`.
- **Subject binding.** A row filter may be a TEMPLATE carrying the
  ``":subject"`` placeholder as a value — ``{"term": {"tenant_id":
  ":subject"}}`` — bound per request from the verified caller identity,
  never from model-generated input. The shared gate
  (:func:`~datalic_db_core.resolve_subject`) validates the subject; the
  binding here is structural, on the PARSED filter document (never text
  substitution on the JSON), replacing only string VALUES exactly equal to
  the placeholder, at any nesting depth. Keys are never substituted. A
  templated filter with no subject to bind, or an unsafe subject value,
  raises :class:`~datalic_db_core.AccessDenied` (fail-closed).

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
    ".opendistro_security",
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


class OpenSearchAccessPolicyMixin(AccessPolicyPort):
    """Implements ``SupportsAccessPolicy`` for OpenSearch.

    Overrides :meth:`apply_access_policy` with native Query-DSL composition;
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
    ) -> dict[str, Any]:
        """Return the native scope for one index (see module docstring).

        The scope is ``{"filter": [<clauses>], "source_includes": [<fields>]}``
        — AND-ed row-filter clauses plus the ``_source`` inclusion mask.
        ``subject`` is the per-request tenant value bound into
        ``":subject"``-templated row filters (as a string value, at any
        nesting depth). Raises :class:`~datalic_db_core.AccessDenied` when the
        policy forbids the read, masks every field, masks a field the
        ``_source`` mask cannot suppress (``_id``, or a masked child of a
        visible parent path), or a templated filter has no (safe) subject to
        bind — no scope is produced.
        """
        # Shared, dialect-agnostic gate: evaluates the policy, materializes
        # the visible fields, and raises AccessDenied (fail-closed) on a
        # denied action or a fully-masked object. The masking logic is
        # defined once in db-core so the SQL and non-SQL families agree.
        decision, visible = resolve_read_scope(
            policy, obj, available_columns, action,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="opensearch",
        )

        self._refuse_uncoverable_mask(visible, available_columns)

        # Shared subject gate: raises AccessDenied when a filter is templated
        # but no subject was provided, or the subject fails the strict value
        # allow-list. Returns None when no filter needs a subject (a
        # provided-but-unused subject is ignored — binding on demand only).
        bound_subject = resolve_subject(decision.row_filters, subject)

        return {
            "filter": self._filter_clauses(decision.row_filters, bound_subject),
            "source_includes": list(visible),
        }

    # ------------------------------------------------------------------
    # Native composition helpers (OpenSearch dialect — filter + _source)
    # ------------------------------------------------------------------

    @staticmethod
    def _refuse_uncoverable_mask(
        visible: Sequence[str], available_columns: Sequence[str]
    ) -> None:
        """Raise when the ``_source`` inclusion mask cannot enforce the policy.

        Two response paths escape ``_source`` filtering, so a mask relying on
        them is refused rather than silently leaked (fail-closed):

        - ``_id`` is hit metadata, returned outside ``_source`` and attached
          to every result row by the driver. If the policy masks it, no
          ``_source`` mask can suppress it.
        - a masked field nested under a visible parent path (``user`` visible,
          ``user.ssn`` masked): including the parent returns the whole object,
          denied child included.
        """
        visible_set = set(visible)
        if "_id" in available_columns and "_id" not in visible_set:
            raise AccessDenied(
                "the access policy masks '_id', but OpenSearch returns the "
                "document _id as hit metadata outside _source — a _source "
                "inclusion mask cannot suppress it, so the read is refused "
                "(fail closed). Allow '_id', or enforce the mask engine-side "
                "(security-plugin field-level security)."
            )
        masked = [c for c in available_columns if c not in visible_set]
        for parent in visible:
            prefix = parent + "."
            for child in masked:
                if child.startswith(prefix):
                    raise AccessDenied(
                        f"the access policy masks {child!r} but leaves its "
                        f"parent path {parent!r} visible — a _source "
                        f"inclusion of the parent object would return the "
                        f"masked child inside it, so the read is refused "
                        f"(fail closed). Mask the parent path too, or "
                        f"allow the child."
                    )

    @classmethod
    def _filter_clauses(
        cls, row_filters: tuple[str, ...], subject: str | None = None
    ) -> list[dict[str, Any]]:
        """Parse the policy's row filters into Query DSL clauses.

        Each filter is one JSON query clause; the caller puts them all under
        ``bool.filter`` so they AND — no clause can widen another. Returns
        ``[]`` when there are no filters (the scope then only masks columns).

        When ``subject`` is a validated subject (from
        :func:`~datalic_db_core.resolve_subject`), every string VALUE in a
        parsed clause that is exactly the ``":subject"`` placeholder is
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
                    f"an OpenSearch query clause — refusing the read rather "
                    f"than dropping the filter (fail-closed): {raw!r}"
                ) from e
            if not isinstance(doc, dict):
                raise AccessDenied(
                    f"row filter must decode to a query-clause object, got "
                    f"{type(doc).__name__} — refusing the read (fail-closed): "
                    f"{raw!r}"
                )
            if subject is not None:
                doc = cls._bind_subject(doc, subject)
            clauses.append(doc)
        return clauses

    @classmethod
    def _bind_subject(cls, node: Any, subject: str) -> Any:
        """Return ``node`` with every ``":subject"`` string VALUE replaced.

        Walks the parsed clause recursively (dicts and lists). Only a string
        value exactly equal to the placeholder is substituted — a value like
        ``":subject_kind"`` is left alone, and dict KEYS are never touched.
        The subject is bound as a STRING (its verified token form); an index
        storing numeric tenant ids needs string-typed ids or a filter written
        around that (e.g. a keyword sub-field).

        Structural substitution on the parsed document — never text mangling
        the JSON — so a subject value can never change the clause's shape,
        name a different field, or escape its position as a literal value.
        """
        if isinstance(node, dict):
            return {k: cls._bind_subject(v, subject) for k, v in node.items()}
        if isinstance(node, list):
            return [cls._bind_subject(item, subject) for item in node]
        if isinstance(node, str) and node == SUBJECT_PLACEHOLDER:
            return subject
        return node
