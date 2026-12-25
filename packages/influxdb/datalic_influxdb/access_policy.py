"""InfluxDB access-policy enforcement — the ``SupportsAccessPolicy`` impl.

Folds an :class:`~datalic_db_core.AccessPolicy` into a native Flux scope for
ONE measurement: the policy's row filters become Flux boolean predicates, the
column mask becomes a field gate (a ``contains(value: r._field, set: [...])``
predicate) plus a ``keep(columns: [...])`` stage. InfluxDB doesn't speak SQL,
so the enforcement is a prepend-don't-parse scope document consumed by
``InfluxDBConnector.execute_scoped`` — dialect-native code lives here and not
in datalic-db-core.

The scope shape — defined ONCE, here; ``execute_scoped`` is its only consumer:

.. code-block:: python

    {
        # The measurement the scope constrains. execute_scoped pins the
        # stream to it (a measurement filter) before any user stage runs.
        "measurement": "cpu",
        # Flux boolean predicates over the record ``r``, AND-ed into ONE
        # ``|> filter(fn: (r) => ...)`` stage injected right after the
        # source. Row-filter predicates first (policy order), then the
        # field gate implementing the field arm of the column mask.
        "filters": [
            'r["tenant_id"] == "t-42"',
            'contains(value: r._field, set: ["usage_user", "region"])',
        ],
        # Columns for the ``|> keep(columns: [...])`` stage — the tag arm
        # of the column mask, plus the structural columns Flux streams
        # need (see below).
        "keep": ["_start", "_stop", "_field", "_time", "_value",
                 "_measurement", "usage_user", "region"],
    }

Why the mask has TWO arms: an InfluxDB measurement's "columns" are tags and
fields, but in the raw (unpivoted) Flux stream a FIELD's data does not live in
a column named after it — every field value rides in ``_value`` with the field
name in ``_field``. ``keep`` therefore cannot mask a field; only the field
gate (drop rows whose ``_field`` is not a policy-visible name) can. Tags DO
appear as stream columns, so ``keep`` masks them. Both arms are composed here,
from the same visible-column list, so a denied name appears in neither.

Structural columns and the mask:

- ``_start``, ``_stop``, ``_field`` are always kept. They are stream
  mechanics (window bounds, series key) that stages like ``aggregateWindow``
  need; the driver's result normalization never surfaces ``_start`` /
  ``_stop``, and after the field gate ``_field`` can only carry
  policy-visible field names.
- ``_time``, ``_value``, ``_measurement`` are the CARRIERS of every field's
  data in the unpivoted stream — an allow-list naming a field implicitly
  needs them to read that field at all, so mere omission from an allow-list
  does not drop them. Only an EXPLICIT ``deny_columns`` entry does. This
  keeps allow-lists usable while the mask stays honest and overridable.

Row filters — canonical form, validated strictly:

A policy ``row_filters`` entry for InfluxDB is a JSON object
``{"tag": "<tag key>", "equals": "<value>"}``; the value may be the
``":subject"`` placeholder, bound per request from the verified caller
identity (never from model-generated input) via the shared
:func:`~datalic_db_core.resolve_subject` gate. The driver composes the Flux
predicate itself — ``r["<tag>"] == "<value>"`` — so no policy-supplied text is
ever spliced into Flux. Free-form Flux predicate text is refused
(:class:`~datalic_db_core.AccessDenied`): it would be an injection surface,
and dropping it instead would widen access. Tag keys and literal values must
pass a strict charset that excludes the double quote, the backslash, and
control bytes, so a validated token can never terminate its quoted literal or
start an escape.

Fail-closed: a denied read (or one whose every column is masked) raises
:class:`~datalic_db_core.AccessDenied` from
:func:`~datalic_db_core.resolve_read_scope` — no scope is emitted.
"""

from __future__ import annotations

import json
import re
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
from datalic_db_core.access_policy import Decision


# Stream-mechanics columns, always kept (never policy-addressable — the
# schema surface exposed to policies via describe_table does not list them).
_STRUCTURAL_KEEP = ("_start", "_stop", "_field")

# Carriers of field data in the unpivoted stream. Kept unless EXPLICITLY
# denied (deny_columns); omission from an allow-list is not a denial here,
# because allowing any field implies reading it through these columns.
_CARRIER_COLUMNS = ("_time", "_value", "_measurement")

# Charset for anything this module embeds inside a double-quoted Flux string
# literal. Excludes the double quote, the backslash, and control bytes, so a
# validated token can never terminate the literal or start an escape —
# quoting it is enough.
_FLUX_QUOTABLE_NAME_RE = re.compile(r'[^"\\\x00-\x1f]{1,128}\Z')
_FLUX_QUOTABLE_VALUE_RE = re.compile(r'[^"\\\x00-\x1f]{1,256}\Z')

_CANONICAL_FILTER_FORM = '{"tag": "<tag key>", "equals": "<value>"}'


def _quotable_name(name: Any, label: str) -> str:
    """Return ``name`` if safe to embed in a double-quoted Flux literal.

    Fail-closed (:class:`~datalic_db_core.AccessDenied`): a name that could
    break out of its quoted position is refused, never escaped into
    acceptability.
    """
    if not isinstance(name, str) or _FLUX_QUOTABLE_NAME_RE.match(name) is None:
        raise AccessDenied(
            f"{label} {name!r} cannot be safely embedded in a Flux string "
            f"literal (allowed: 1-128 printable chars without '\"' or '\\') "
            f"— refusing the read rather than composing an unsafe scope "
            f"(fail closed)"
        )
    return name


# This dialect does not render the aggregate-only permission tier.
# The governed read returns points from a series; the driver composes no
# grouping stage in which a threshold could suppress a small group.
# The empty set is the fail-closed answer: `resolve_read_scope` refuses an
# aggregate grant rather than serving the raw rows the grant withholds. A
# dialect gains the tier only by explicitly declaring it can render one.
_SUPPORTED_AGGREGATION: frozenset = frozenset()


# This dialect renders NO mask style.
# The governed read returns points from a series as written; the
# driver composes no projection in which a field value could be transformed.
#
# A masked column is therefore REFUSED by `resolve_read_scope` before anything
# is composed — the driver never returns the raw value in place of a mask it
# cannot render (fail closed). The empty set is an honest answer, and an
# explicit one: silence is what kept masking a Postgres-and-Mongo-only feature
# while every other dialect refused the whole read without saying a mask had
# caused it.
_SUPPORTED_MASKS: frozenset = frozenset()


class InfluxAccessPolicyMixin(AccessPolicyPort):
    """Implements ``SupportsAccessPolicy`` for InfluxDB.

    Overrides :meth:`apply_access_policy` with native Flux scope composition
    (measurement pin + filter predicates + ``keep`` column list); inherits
    the fail-loud ``NotImplementedError`` default only as documentation of
    the seam it fills.
    """

    def apply_access_policy(
        self,
        obj: ObjectRef,
        policy: AccessPolicy,
        available_columns: Sequence[str],
        action: Action = Action.READ,
        subject: str | None = None,
    ) -> dict[str, Any]:
        """Return the native scope for one measurement, shaped as documented above.

        ``subject`` is the per-request tenant value bound into
        ``":subject"``-templated row filters. Raises
        :class:`~datalic_db_core.AccessDenied` when the policy forbids the
        read, masks every column, a row filter is not the canonical
        ``{"tag": ..., "equals": ...}`` form, or a templated filter has no
        (safe) subject to bind — no scope is produced.
        """
        # Shared, dialect-agnostic gate: evaluates the policy, materializes
        # the visible columns, and raises AccessDenied (fail-closed) on a
        # denied action or a fully-masked object. The masking logic is
        # defined once in db-core so all dialect families agree on it.
        decision, visible = resolve_read_scope(
            policy, obj, available_columns, action,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="influxdb",
        )

        # Shared subject gate: raises AccessDenied when a filter is templated
        # but no subject was provided, or the subject fails the strict value
        # allow-list. Returns None when no filter needs a subject (a
        # provided-but-unused subject is ignored — binding only on demand).
        bound_subject = resolve_subject(decision.row_filters, subject)

        measurement = _quotable_name(obj.name, "measurement name")
        for column in visible:
            _quotable_name(column, "column name")

        filters = self._row_filter_predicates(decision.row_filters, bound_subject)
        filters.append(self._field_gate(visible))

        return {
            "measurement": measurement,
            "filters": filters,
            "keep": self._keep_columns(decision, visible),
        }

    # ------------------------------------------------------------------
    # Native composition helpers (Flux dialect — predicates + keep list)
    # ------------------------------------------------------------------

    @classmethod
    def _row_filter_predicates(
        cls, row_filters: tuple[str, ...], subject: str | None = None
    ) -> list[str]:
        """Compose the policy's row filters into Flux boolean predicates.

        Each filter must be the canonical JSON form
        ``{"tag": "<tag key>", "equals": "<value>"}`` — the predicate
        ``r["<tag>"] == "<value>"`` is composed HERE, from validated parts,
        so no policy-supplied text is ever spliced into Flux verbatim.
        The returned predicates are AND-ed by the consumer, so one filter
        can never widen another.

        When the value is exactly the ``":subject"`` placeholder, the
        validated per-request ``subject`` (from
        :func:`~datalic_db_core.resolve_subject`) is bound in its place —
        only in the VALUE position, never the tag key.

        Fail-closed (:class:`~datalic_db_core.AccessDenied`): free-form Flux
        text, invalid JSON, wrong keys, a non-string tag or value, or a
        token outside the quotable charset all refuse the read — silently
        dropping (or splicing) a filter would widen access.
        """
        predicates: list[str] = []
        for raw in row_filters:
            if not raw or not raw.strip():
                continue
            try:
                doc = json.loads(raw)
            except (json.JSONDecodeError, TypeError) as e:
                raise AccessDenied(
                    f"row filter is not the canonical InfluxDB form "
                    f"{_CANONICAL_FILTER_FORM} — free-form Flux text is "
                    f"never spliced into a query (injection surface), and "
                    f"dropping the filter would widen access, so the read "
                    f"is refused (fail closed): {raw!r}"
                ) from e
            if not isinstance(doc, dict) or set(doc) != {"tag", "equals"}:
                raise AccessDenied(
                    f"row filter must be exactly {_CANONICAL_FILTER_FORM} "
                    f"(no other keys) — refusing the read (fail closed): "
                    f"{raw!r}"
                )
            tag = doc["tag"]
            if not isinstance(tag, str) or _FLUX_QUOTABLE_NAME_RE.match(tag) is None:
                raise AccessDenied(
                    f"row filter tag key {tag!r} is not a safely quotable "
                    f"name (1-128 printable chars without '\"' or '\\') — "
                    f"refusing the read (fail closed)"
                )
            value = doc["equals"]
            if not isinstance(value, str):
                raise AccessDenied(
                    f"row filter 'equals' must be a string (tag values are "
                    f"strings in InfluxDB), got {type(value).__name__} — "
                    f"refusing the read (fail closed): {raw!r}"
                )
            if value == SUBJECT_PLACEHOLDER:
                if subject is None:
                    # resolve_subject already gates this; defensive so a
                    # future caller can never compose an unbound template.
                    raise AccessDenied(
                        "row filter is subject-templated (:subject) but no "
                        "validated subject is available to bind — refusing "
                        "the read (fail closed)"
                    )
                value = subject
            elif _FLUX_QUOTABLE_VALUE_RE.match(value) is None:
                raise AccessDenied(
                    f"row filter value {value!r} is not safely quotable "
                    f"(1-256 printable chars without '\"' or '\\') — "
                    f"refusing the read (fail closed)"
                )
            predicates.append(f'r["{tag}"] == "{value}"')
        return predicates

    @staticmethod
    def _field_gate(visible: Sequence[str]) -> str:
        """Compose the field arm of the column mask.

        Drops every stream row whose ``_field`` is not a policy-visible
        name, so a denied field's values (which ride in ``_value``, not in
        a column ``keep`` could mask) never leave the driver. The set lists
        ALL visible names — tag names in it are inert (a tag key never
        appears as a ``_field`` value), and building it from one list keeps
        the two mask arms in lockstep.
        """
        listed = ", ".join(f'"{c}"' for c in visible)
        return f"contains(value: r._field, set: [{listed}])"

    @staticmethod
    def _keep_columns(decision: Decision, visible: Sequence[str]) -> list[str]:
        """Compose the ``keep`` list: structural + carriers + visible columns.

        Order is deterministic: the always-kept structural columns, then any
        carrier column that is not already visible and not explicitly denied,
        then the visible columns in their ``available_columns`` order.
        """
        keep = list(_STRUCTURAL_KEEP)
        for column in _CARRIER_COLUMNS:
            if column not in decision.deny_columns and column not in visible:
                keep.append(column)
        for column in visible:
            if column not in keep:
                keep.append(column)
        return keep
