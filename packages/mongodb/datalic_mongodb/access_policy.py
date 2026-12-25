"""MongoDB access-policy enforcement — the ``SupportsAccessPolicy`` impl.

Folds an :class:`~datalic_db_core.AccessPolicy` (task C1) into a native
aggregation pipeline: the column mask becomes a ``$project`` stage, the policy's
row filters become a ``$match`` stage. MongoDB doesn't speak SQL, so the
enforcement is a pipeline (``list[dict]``), not a ``WHERE`` clause — the whole
reason dialect-native code lives here and not in datalic-db-core.

Two guarantees the emitted pipeline upholds:

- **Column mask.** ``$project`` is an *inclusion* projection listing only the
  policy-allowed fields (``{field: 1}``). A denied field is never named, so it
  is never returned. ``_id`` is included by MongoDB unless explicitly excluded,
  so when it is not among the visible fields the stage adds ``{"_id": 0}`` —
  otherwise a denied ``_id`` would leak.
- **Row filter.** Each ``row_filters`` entry is a JSON ``$match`` filter
  document; every filter is AND-ed (a single ``$and`` over all of them) so one
  filter can never widen another. A filter that isn't valid JSON is a
  fail-closed error (dropping it would widen access) — it raises
  :class:`~datalic_db_core.AccessDenied`.
- **Aggregate-only tier.** An object granted ``aggregate`` is never returned
  as raw documents. Its pipeline groups on the whole (masked) projection and
  keeps only groups at least ``min_group_size`` documents share, then projects
  the field names back to the top level.
- **Subject binding.** A row filter may be a TEMPLATE carrying the
  ``":subject"`` placeholder as a value — ``{"tenant_id": ":subject"}`` — bound
  per request from the verified caller identity, never from model-generated
  input. The shared gate (:func:`~datalic_db_core.resolve_subject`) validates
  the subject; the binding here is structural, on the PARSED filter document
  (never text substitution on the JSON), replacing only string VALUES exactly
  equal to the placeholder. Keys are never substituted. A templated filter
  with no subject to bind, or an unsafe subject value, raises
  :class:`~datalic_db_core.AccessDenied` (fail-closed).

Fail-closed: a denied read (or one whose every field is masked) raises
:class:`~datalic_db_core.AccessDenied` from
:func:`~datalic_db_core.resolve_read_scope` — no pipeline is emitted.
"""

from __future__ import annotations

import json
from typing import Any, Sequence

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    Action,
    AccessPolicyPort,
    Decision,
    MaskStyle,
    ObjectRef,
    Permission,
    SUBJECT_PLACEHOLDER,
    resolve_read_scope,
    resolve_subject,
)


# MongoDB's aggregation language has no native cryptographic hash operator, so
# the driver cannot render a deterministic HASH mask in a pipeline — it
# supports the styles it CAN express and refuses HASH (fail closed via
# resolve_read_scope), rather than returning the raw value.
_SUPPORTED_MASKS = frozenset({MaskStyle.REDACT, MaskStyle.NULL, MaskStyle.LAST4})

# MongoDB renders the aggregate-only tier natively: a ``$group`` keyed on the
# whole projection, then a ``$match`` on the group's size. Declaring it is what
# lets `resolve_read_scope` route an aggregate grant here instead of refusing
# it — a driver that declares nothing refuses (fail closed).
_SUPPORTED_AGGREGATION = frozenset({Permission.AGGREGATE})

# The group-size accumulator's field name inside the aggregate-only pipeline.
# It exists only between the ``$group`` and the final ``$project`` that drops
# it, so it never reaches a caller — but it must not collide with a real field,
# hence the reserved prefix.
_GROUP_SIZE_FIELD = "__datalic_group_size"


# The dialect's system namespaces: catalogs/objects that are never in
# the driver's object listing, so the governed object scan alone cannot
# block them — a query touching only these would run unscoped and could
# reveal objects the access policy hides. The governed exec path refuses
# any payload referencing them (shared check:
# datalic_db_core.assert_no_denied_namespaces).
GOVERNED_DENIED_NAMESPACES: tuple = (
    "system.users",
    "system.profile",
    "system.js",
    "system.views",
    "$currentop",
    "$collstats",
    "$indexstats",
    "$listsessions",
    "$listlocalsessions",
)


class MongoAccessPolicyMixin(AccessPolicyPort):
    """Implements ``SupportsAccessPolicy`` for MongoDB.

    Overrides :meth:`apply_access_policy` with native aggregation-pipeline
    composition; inherits the fail-loud ``NotImplementedError`` default only as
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
    ) -> list[dict[str, Any]]:
        """Return a native aggregation pipeline scoped by ``policy`` for ``obj``.

        The pipeline is ``[$match?, $project]``: the optional ``$match`` carries
        the AND-ed row filters, the ``$project`` masks columns to the policy-
        allowed set. ``subject`` is the per-request tenant value bound into
        ``":subject"``-templated row filters (as a string value, at any nesting
        depth). Raises :class:`~datalic_db_core.AccessDenied` when the policy
        forbids the read, masks every field, or a templated filter has no
        (safe) subject to bind — no pipeline is produced.
        """
        # Shared, dialect-agnostic gate: evaluates the policy, materializes the
        # visible fields, and raises AccessDenied (fail-closed) on a denied
        # action, a fully-masked object, or a mask style this dialect cannot
        # render (HASH). The masking logic is defined once in db-core so the
        # SQL and non-SQL families agree on it.
        decision, visible = resolve_read_scope(
            policy, obj, available_columns, action,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="mongodb",
        )

        # Shared subject gate: raises AccessDenied when a filter is templated
        # but no subject was provided, or the subject fails the strict value
        # allow-list. Returns None when no filter needs a subject (a provided-
        # but-unused subject is ignored — binding only happens on demand).
        bound_subject = resolve_subject(decision.row_filters, subject)

        pipeline: list[dict[str, Any]] = []

        match = self._match_stage(decision.row_filters, bound_subject)
        if match is not None:
            pipeline.append({"$match": match})

        if decision.permission is Permission.AGGREGATE:
            pipeline.extend(self._aggregate_stages(visible, decision))
            return pipeline

        pipeline.append({"$project": self._project_stage(visible, decision)})
        return pipeline

    @classmethod
    def _aggregate_stages(
        cls, visible: Sequence[str], decision: Decision
    ) -> list[dict[str, Any]]:
        """Render the aggregate-only tail: ``$group`` → ``$match`` → ``$project``.

        An object granted the aggregate tier is never returned as raw
        documents. Instead the pipeline groups on the whole (already masked)
        projection and keeps only groups at least ``min_group_size`` documents
        share, so what leaves the driver is a set of value combinations, never
        an individual document.

        The ``$group`` key is a sub-document, one entry per visible field, so
        the trailing ``$project`` can lift each field back to the top level
        under its original name — a caller reading this source sees the same
        field names it would have seen from a plain read.

        A field name carrying ``.`` or ``$`` cannot be a ``$group`` ``_id``
        key (Mongo reads a dot as a path and a leading ``$`` as an operator),
        so such a field is refused rather than silently dropped from the group
        key — dropping it would widen the group and weaken the threshold.
        """
        for field in visible:
            if "." in field or field.startswith("$"):
                raise AccessDenied(
                    f"the aggregate-only grant projects field {field!r}, whose "
                    f"name cannot be used as a group key in an aggregation "
                    f"pipeline — refusing rather than grouping without it, "
                    f"which would weaken the threshold (fail closed)"
                )
        group_key = {
            field: cls._group_key_expression(field, decision.column_mask(field))
            for field in visible
        }
        stages: list[dict[str, Any]] = [
            {"$group": {"_id": group_key, _GROUP_SIZE_FIELD: {"$sum": 1}}}
        ]
        if decision.min_group_size is not None:
            stages.append(
                {"$match": {_GROUP_SIZE_FIELD: {"$gte": int(decision.min_group_size)}}}
            )
        projection: dict[str, Any] = {"_id": 0}
        for field in visible:
            projection[field] = f"$_id.{field}"
        stages.append({"$project": projection})
        return stages

    @classmethod
    def _group_key_expression(cls, field: str, mask: MaskStyle | None) -> Any:
        """The expression a field contributes to the aggregate group key.

        An unmasked field groups on its raw value; a masked field groups on its
        MASKED value, because that is the only value permitted to leave the
        driver. Grouping on the raw value and projecting the mask would let two
        distinct raw values look like one group while the threshold was
        computed on the raw split — the mask must be applied before the group.
        """
        if mask is None:
            return f"${field}"
        return cls._mask_expression(field, mask)

    # ------------------------------------------------------------------
    # Native composition helpers (Mongo dialect — $match + $project)
    # ------------------------------------------------------------------

    @classmethod
    def _project_stage(
        cls, visible: Sequence[str], decision: Decision
    ) -> dict[str, Any]:
        """Build a ``$project`` for the visible fields, masking where required.

        An unmasked field uses the inclusion form (``{field: 1}``) so a field
        the policy does not name is never returned. A masked field uses a
        COMPUTED form (``{field: <expr>}``) so only its transformed value ever
        leaves the driver while the field keeps its name. ``_id`` is included
        by MongoDB by default, so when it is not among the visible fields it is
        explicitly suppressed with ``{"_id": 0}`` — otherwise a denied ``_id``
        would leak past the mask.
        """
        project: dict[str, Any] = {}
        for field in visible:
            mask = decision.column_mask(field)
            project[field] = 1 if mask is None else cls._mask_expression(field, mask)
        if "_id" not in project:
            project["_id"] = 0
        return project

    @staticmethod
    def _mask_expression(field: str, mask: MaskStyle) -> Any:
        """Render a masked field as an aggregation expression.

        - REDACT → the fixed literal ``"***"``.
        - NULL   → a literal ``null``.
        - LAST4  → the last four characters of the stringified value,
          prefixed with ``"****"`` (``$substrCP`` on the tail).

        HASH is unreachable here — the driver declares no HASH support, so
        ``resolve_read_scope`` refuses a HASH policy before composition.
        """
        if mask is MaskStyle.REDACT:
            return {"$literal": "***"}
        if mask is MaskStyle.NULL:
            return {"$literal": None}
        if mask is MaskStyle.LAST4:
            as_str = {"$toString": f"${field}"}
            start = {"$max": [0, {"$subtract": [{"$strLenCP": as_str}, 4]}]}
            return {"$concat": ["****", {"$substrCP": [as_str, start, 4]}]}
        # Exhaustive dispatch: an unknown/unsupported style must never fall
        # through to an included raw field (that would leak the value).
        raise ValueError(f"unsupported mongo mask style: {mask}")

    @classmethod
    def _match_stage(
        cls, row_filters: tuple[str, ...], subject: str | None = None
    ) -> dict[str, Any] | None:
        """AND-join the policy's row filters into a single ``$match`` document.

        Each filter is a JSON ``$match`` filter document; multiple filters are
        combined under ``$and`` so no filter can widen another. Returns ``None``
        when there are no filters (the caller then emits no ``$match`` stage).

        When ``subject`` is a validated subject (from
        :func:`~datalic_db_core.resolve_subject`), every string VALUE in a
        parsed filter that is exactly the ``":subject"`` placeholder is
        replaced with it — structurally, at any nesting depth, never by text
        substitution on the raw JSON. Keys are never substituted.

        Fail-closed: a filter that is not valid JSON, or does not decode to an
        object, raises :class:`~datalic_db_core.AccessDenied` — silently
        dropping a filter would widen access.
        """
        parsed: list[dict[str, Any]] = []
        for raw in row_filters:
            if not raw or not raw.strip():
                continue
            try:
                doc = json.loads(raw)
            except (json.JSONDecodeError, TypeError) as e:
                raise AccessDenied(
                    f"row filter is not valid JSON and cannot be enforced as a "
                    f"MongoDB $match — refusing the read rather than dropping "
                    f"the filter (fail-closed): {raw!r}"
                ) from e
            if not isinstance(doc, dict):
                raise AccessDenied(
                    f"row filter must decode to a $match object, got "
                    f"{type(doc).__name__} — refusing the read (fail-closed): {raw!r}"
                )
            if subject is not None:
                doc = cls._bind_subject(doc, subject)
            parsed.append(doc)

        if not parsed:
            return None
        if len(parsed) == 1:
            return parsed[0]
        return {"$and": parsed}

    @classmethod
    def _bind_subject(cls, node: Any, subject: str) -> Any:
        """Return ``node`` with every ``":subject"`` string VALUE replaced.

        Walks the parsed filter document recursively (dicts and lists). Only a
        string value exactly equal to the placeholder is substituted — a value
        like ``":subject_kind"`` is left alone, and dict KEYS are never
        touched. The subject is bound as a STRING (its verified token form); a
        collection storing numeric tenant ids needs a filter written around
        that (e.g. ``$expr`` with a conversion) or string-typed ids.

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
