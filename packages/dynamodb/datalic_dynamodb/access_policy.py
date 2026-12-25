"""DynamoDB access-policy enforcement — the ``SupportsAccessPolicy`` impl.

Folds an :class:`~datalic_db_core.AccessPolicy` into DynamoDB's native access
model. DynamoDB has no ``WHERE`` clause to AND a predicate into — tenancy
lives in the PARTITION KEY. The scope this driver composes therefore pins the
partition key of every read, and any read shape that cannot be partition-key
bounded is refused (fail closed) rather than approximated with a
post-read filter.

Canonical row-filter forms (structured JSON — this repo owns the shape)
=======================================================================
A policy row filter for a DynamoDB table must be a JSON object in exactly one
of two forms:

- ``{"partition_key_equals": ":subject"}`` — the tenant IS the partition key
  value. The value may also be a literal string (a fixed tenant). Every read
  must pin the partition key to exactly that value.
- ``{"partition_key_prefix": ["TENANT", ":subject"]}`` — single-table designs
  where the partition key value embeds the tenant, e.g. ``TENANT#42#USER#7``.
  The segments are joined with ``"#"`` and a trailing ``"#"`` is appended, so
  ``["TENANT", ":subject"]`` with subject ``42`` binds the prefix
  ``TENANT#42#``. The list form avoids delimiter ambiguity, and the trailing
  delimiter stops tenant ``42`` from matching ``TENANT#421#...``. Every read
  must pin the partition key to a value starting with that prefix.

The exact segment / value ``":subject"`` is replaced by the per-request
subject after :func:`~datalic_db_core.resolve_subject` validates it — never
by text substitution, and never from model-generated input. Any other filter
shape (non-JSON, non-object, unknown keys, both forms at once, non-string
segments, more than one filter) raises
:class:`~datalic_db_core.AccessDenied`: a filter this driver cannot enforce
as a partition-key bound must refuse the read, not silently drop.

The partition key ATTRIBUTE comes from the table's described key schema
(``DescribeTable`` → ``KeySchema``) at execution time — never guessed from
the filter or the column list.

Column masks
============
The policy's column mask becomes an inclusion ``ProjectionExpression``
listing only the visible attributes, every one aliased through
``ExpressionAttributeNames`` (``#dlc_c0`` …) so reserved words like ``name``
or ``status`` can never break the projection. A denied attribute is never
named, so it is never returned. When the policy does not constrain columns,
no projection is forced — DynamoDB's schema is sparse and an unconstrained
read must not drop attributes the sampled schema missed.

What execute_scoped refuses (all fail-closed)
=============================================
- **Scan on a scoped table.** A Scan cannot be tenant-bounded: a
  ``FilterExpression`` filters AFTER the read, so other tenants' items are
  still read (and billed) before being dropped, and one mistake leaks them.
- **PartiQL touching a scoped table.** The partition condition cannot be
  bound structurally into an opaque statement string.
- **A key condition pinned to another tenant's value/prefix.**
- **A prefix-form Query with no partition-key condition.** DynamoDB only
  allows equality on the partition key in a ``KeyConditionExpression``
  (``begins_with`` applies to the sort key), so a prefix bound cannot be
  injected — the caller must supply the full partition key value and it is
  checked against the prefix.
- **A GSI whose partition key differs from the table's bound key** (an LSI
  always shares the table partition key and is allowed).
- **Non-string partition key values** in a scoped comparison — the subject
  binds as a string; a numeric partition key cannot be verified against it.

The native alternative — and the gold standard — is per-tenant IAM roles
with a ``dynamodb:LeadingKeys`` condition, which makes DynamoDB itself
refuse cross-tenant reads. This seam is the driver-level equivalent for a
single shared credential; delegating per-request via STS assume-role is a
possible follow-up, not built here.
"""

from __future__ import annotations

import json
import re
from typing import Any, Mapping, Sequence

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

# Row-filter canonical form keys (defined once — tests and README cite these).
FILTER_KEY_EQUALS = "partition_key_equals"
FILTER_KEY_PREFIX = "partition_key_prefix"

# Delimiter used to join prefix segments in single-table designs.
PREFIX_DELIMITER = "#"

# Placeholder namespace for injected expression fragments. ``:subject`` is the
# policy template token, so injected values use a distinct ``dlc_`` prefix and
# are suffixed on collision — the bound value is always carried as an
# ExpressionAttributeValue, never string-spliced into the expression.
_INJECTED_NAME = "#dlc_pk"
_INJECTED_VALUE = ":dlc_tenant"


# This dialect does not render the aggregate-only permission tier.
# DynamoDB's Query/Scan returns items, never groups; there is no
# server-side aggregation stage to threshold.
# The empty set is the fail-closed answer: `resolve_read_scope` refuses an
# aggregate grant rather than serving the raw rows the grant withholds. A
# dialect gains the tier only by explicitly declaring it can render one.
_SUPPORTED_AGGREGATION: frozenset = frozenset()


# This dialect renders NO mask style.
# DynamoDB's Query/Scan returns stored items verbatim; a
# ProjectionExpression can DROP an attribute but cannot transform its value.
# (`_apply_column_projection` below drops attributes — it renders no mask.)
#
# A masked column is therefore REFUSED by `resolve_read_scope` before anything
# is composed — the driver never returns the raw value in place of a mask it
# cannot render (fail closed). The empty set is an honest answer, and an
# explicit one: silence is what kept masking a Postgres-and-Mongo-only feature
# while every other dialect refused the whole read without saying a mask had
# caused it.
_SUPPORTED_MASKS: frozenset = frozenset()


class DynamoDbAccessPolicyMixin(AccessPolicyPort):
    """Implements ``SupportsAccessPolicy`` + ``execute_scoped`` for DynamoDB.

    ``apply_access_policy`` composes the scope descriptor (pure — no I/O);
    ``execute_scoped`` enforces it against the live key schema.
    """

    # ------------------------------------------------------------------
    # apply_access_policy — compose the scope descriptor (pure)
    # ------------------------------------------------------------------

    def apply_access_policy(
        self,
        obj: ObjectRef,
        policy: AccessPolicy,
        available_columns: Sequence[str],
        action: Action = Action.READ,
        subject: str | None = None,
    ) -> dict[str, Any]:
        """Return the policy scope descriptor for ``obj``.

        The descriptor is the one shape ``execute_scoped`` consumes::

            {
              "table":        str,          # the object's leaf name
              "key_scope":    None
                              | {"form": "equals", "value": str}
                              | {"form": "prefix", "value": str},
              "visible":      [str, ...],   # ordered policy-visible columns
              "mask_columns": bool,         # True -> force inclusion projection
            }

        ``key_scope`` carries the tenancy bound derived from the canonical
        row-filter forms (module docstring); the partition key ATTRIBUTE is
        deliberately absent — it is resolved from the table's described key
        schema at execution time, never guessed here. Raises
        :class:`~datalic_db_core.AccessDenied` when the policy forbids the
        read, masks every column, carries a filter outside the canonical
        forms, or a ``:subject`` template has no (safe) subject to bind.
        """
        # Shared, dialect-agnostic gate: evaluates the policy, materializes
        # the visible columns, raises AccessDenied (fail-closed) on a denied
        # action or a fully-masked object.
        decision, visible = resolve_read_scope(
            policy, obj, available_columns, action,
            supported_masks=_SUPPORTED_MASKS,
            supported_aggregation=_SUPPORTED_AGGREGATION,
            dialect="dynamodb",
        )

        # Shared subject gate: raises AccessDenied when a filter is templated
        # but no subject was provided, or the subject fails the strict value
        # allow-list. Returns None when no filter needs a subject.
        bound_subject = resolve_subject(decision.row_filters, subject)

        key_scope = _key_scope_from_filters(decision.row_filters, bound_subject)

        # Only force a projection when the policy actually constrains
        # columns. DynamoDB's schema is sparse (available_columns comes from
        # key schema + a sample), so an unconstrained read must not silently
        # drop attributes the sample missed.
        mask_columns = list(visible) != list(available_columns)

        return {
            "table": obj.name,
            "key_scope": key_scope,
            "visible": list(visible),
            "mask_columns": mask_columns,
        }

    # ------------------------------------------------------------------
    # execute_scoped — run a payload with scoped tables enforced
    # ------------------------------------------------------------------

    async def execute_scoped(
        self,
        query: str | dict | list,
        scopes: Mapping[str, dict[str, Any]],
        *,
        max_rows: int = 1000,
    ):
        """Execute ``query`` with every read of a scoped table pinned to its
        policy partition-key bound and column mask.

        ``scopes`` maps a table's listed name (``list_tables`` returns the
        bare table name for DynamoDB) to the descriptor composed by
        :meth:`apply_access_policy`. Payload shapes, classified by keys:

        - ``{"TableName": ..., "KeyConditionExpression": ...}`` — a native
          Query. On a scoped table the partition-key condition is verified
          against the bound value/prefix, or injected (equals form) when
          absent; the column mask becomes / intersects the
          ``ProjectionExpression``.
        - ``{"TableName": ..., "Key": {...}}`` — GetItem. The key's
          partition value must match the bound value/prefix.
        - ``{"RequestItems": {...}}`` — BatchGetItem. Every key of every
          scoped table must match its bound value/prefix.
        - any other ``TableName`` dict — a Scan. REFUSED on a scoped table
          (a Scan cannot be tenant-bounded — see module docstring); an
          unscoped Scan delegates to :meth:`execute` unchanged.
        - a PartiQL string — REFUSED when it references a scoped table;
          otherwise delegates to :meth:`execute` unchanged.

        ``max_rows`` becomes the operation ``Limit`` (Query/Scan), matching
        :meth:`execute`. Write payloads are rejected by the same read-only
        guard as the plain path. Raises
        :class:`~datalic_db_core.AccessDenied` on any tenant-boundary
        violation and ``ValueError`` on unusable payload shapes.
        """
        # Same read-only guard as the plain path: destructive PartiQL and
        # dict {"method": "PutItem", ...} shapes are rejected before any
        # scope logic runs.
        self.enforce_read_only(query)

        if isinstance(query, str):
            scoped_ref = _partiql_scoped_reference(query, scopes)
            if scoped_ref is not None:
                raise AccessDenied(
                    f"PartiQL statement references {scoped_ref!r}, a table the "
                    f"access policy constrains. The partition-key bound cannot "
                    f"be composed into an opaque statement string, so the read "
                    f"is refused (fail closed) — use a native Query dict with "
                    f"a KeyConditionExpression instead."
                )
            return await self.execute(query, max_rows=max_rows)

        if not isinstance(query, dict):
            raise ValueError(
                "DynamoDB requires a PartiQL string or an operation dict "
                "(Query / GetItem / BatchGetItem / Scan)"
            )

        if "RequestItems" in query:
            return await self._scoped_batch_get(query, scopes)

        table = query.get("TableName") or query.get("table")
        if not table or not str(table).strip():
            raise ValueError(
                "DynamoDB queries must specify a table. Pass it as "
                "`TableName` in the query dict."
            )
        table = str(table)
        scope = _scope_for(table, scopes)

        if "Key" in query:
            return await self._scoped_get_item(table, query, scope)
        if "KeyConditionExpression" in query:
            return await self._scoped_query(table, query, scope, max_rows)

        # No key shape at all -> a Scan.
        if scope is not None:
            raise AccessDenied(
                f"Scan on {table!r} is refused: the access policy binds this "
                f"table to a tenant partition key, and a Scan cannot be "
                f"tenant-bounded — a FilterExpression filters AFTER the read, "
                f"so other tenants' items would still be read (and billed) "
                f"before being dropped. Use a Query with a "
                f"KeyConditionExpression on the partition key instead."
            )
        return await self.execute(query, max_rows=max_rows)

    # ------------------------------------------------------------------
    # Native scoped operations
    # ------------------------------------------------------------------

    async def _scoped_query(
        self,
        table: str,
        query: dict[str, Any],
        scope: dict[str, Any] | None,
        max_rows: int,
    ):
        """Run a native Query with the scope's key bound and column mask."""
        kwargs = {
            k: v
            for k, v in query.items()
            if k not in ("table",)
        }
        kwargs["TableName"] = table
        kwargs["Limit"] = max_rows

        if scope is not None:
            key_schema = await self._policy_key_schema(table)
            pk = key_schema["partition_key"]
            self._check_index_shares_partition_key(table, kwargs, key_schema)

            key_scope = scope.get("key_scope")
            if key_scope is not None:
                names = dict(kwargs.get("ExpressionAttributeNames") or {})
                values = dict(kwargs.get("ExpressionAttributeValues") or {})
                expr = str(kwargs["KeyConditionExpression"])
                expr, names, values = _bind_key_condition(
                    table, expr, names, values, pk, key_scope
                )
                kwargs["KeyConditionExpression"] = expr
                if names:
                    kwargs["ExpressionAttributeNames"] = names
                if values:
                    kwargs["ExpressionAttributeValues"] = values

            self._apply_column_projection(kwargs, scope)

        resp = await self._client.query(**kwargs)
        return self._rows_response(resp.get("Items", []), str(query))

    async def _scoped_get_item(
        self, table: str, query: dict[str, Any], scope: dict[str, Any] | None
    ):
        """Run a GetItem; on a scoped table the key must be in scope."""
        key = query.get("Key")
        if not isinstance(key, dict) or not key:
            raise ValueError("GetItem requires a non-empty `Key` dict")

        kwargs: dict[str, Any] = {"TableName": table, "Key": key}
        if scope is not None:
            key_schema = await self._policy_key_schema(table)
            pk = key_schema["partition_key"]
            key_scope = scope.get("key_scope")
            if key_scope is not None:
                _check_key_in_scope(table, key, pk, key_scope)
            self._apply_column_projection(kwargs, scope)

        resp = await self._client.get_item(**kwargs)
        item = resp.get("Item")
        return self._rows_response([item] if item else [], str(query))

    async def _scoped_batch_get(
        self, query: dict[str, Any], scopes: Mapping[str, dict[str, Any]]
    ):
        """Run a BatchGetItem; every key of every scoped table must be in scope."""
        request_items = query.get("RequestItems")
        if not isinstance(request_items, dict) or not request_items:
            raise ValueError("BatchGetItem requires a non-empty `RequestItems` dict")

        composed: dict[str, Any] = {}
        for table, spec in request_items.items():
            if not isinstance(spec, dict) or not isinstance(spec.get("Keys"), list):
                raise ValueError(
                    f"BatchGetItem entry for {table!r} must carry a `Keys` list"
                )
            entry = dict(spec)
            scope = _scope_for(str(table), scopes)
            if scope is not None:
                key_schema = await self._policy_key_schema(str(table))
                pk = key_schema["partition_key"]
                key_scope = scope.get("key_scope")
                if key_scope is not None:
                    for key in entry["Keys"]:
                        _check_key_in_scope(str(table), key, pk, key_scope)
                self._apply_column_projection(entry, scope)
            composed[str(table)] = entry

        resp = await self._client.batch_get_item(RequestItems=composed)
        items: list[dict[str, Any]] = []
        for table_items in (resp.get("Responses") or {}).values():
            items.extend(table_items)
        return self._rows_response(items, str(query))

    # ------------------------------------------------------------------
    # Helpers on the connector (need self._client / execute)
    # ------------------------------------------------------------------

    async def _policy_key_schema(self, table: str) -> dict[str, Any]:
        """The table's key schema, from DescribeTable (cached per connector).

        Returns ``{"partition_key": str, "index_partition_keys":
        {index_name: str}}`` where the index map covers both GSIs and LSIs.
        The partition key attribute is read from the DESCRIBED key schema —
        never guessed from the policy or the column list (fail closed on a
        table without a HASH key, which DynamoDB does not allow anyway).
        """
        cache: dict[str, dict[str, Any]] = getattr(self, "_policy_key_schemas", None)
        if cache is None:
            cache = {}
            self._policy_key_schemas = cache
        if table in cache:
            return cache[table]

        resp = await self._client.describe_table(TableName=table)
        info = resp["Table"]
        pk = _hash_key(info.get("KeySchema", []))
        if pk is None:
            raise AccessDenied(
                f"could not determine the partition key of {table!r} from its "
                f"described key schema — refusing the scoped read (fail closed)"
            )
        index_pks: dict[str, str] = {}
        for idx in list(info.get("GlobalSecondaryIndexes", [])) + list(
            info.get("LocalSecondaryIndexes", [])
        ):
            idx_pk = _hash_key(idx.get("KeySchema", []))
            if idx_pk is not None:
                index_pks[idx["IndexName"]] = idx_pk

        schema = {"partition_key": pk, "index_partition_keys": index_pks}
        cache[table] = schema
        return schema

    @staticmethod
    def _check_index_shares_partition_key(
        table: str, kwargs: dict[str, Any], key_schema: dict[str, Any]
    ) -> None:
        """Refuse an index read unless the index's partition key IS the
        table's bound partition key.

        An LSI always shares the table partition key, so it passes. A GSI
        re-partitions the data on another attribute — the tenant bound on
        the table key does not bound it, so it is refused. An index the
        described schema does not list is refused too (fail closed).
        """
        index = kwargs.get("IndexName")
        if not index:
            return
        index_pks = key_schema["index_partition_keys"]
        if index not in index_pks:
            raise AccessDenied(
                f"index {index!r} of {table!r} is not in the table's described "
                f"key schema — refusing the scoped read (fail closed)"
            )
        if index_pks[index] != key_schema["partition_key"]:
            raise AccessDenied(
                f"index {index!r} of {table!r} is partitioned on "
                f"{index_pks[index]!r}, not the tenant-bound partition key "
                f"{key_schema['partition_key']!r} — the policy's tenant bound "
                f"cannot constrain reads on it, so the read is refused "
                f"(fail closed)"
            )

    @staticmethod
    def _apply_column_projection(kwargs: dict[str, Any], scope: dict[str, Any]) -> None:
        """Fold the scope's visible-column list into ``kwargs`` in place.

        This DROPS attributes the policy hides. It renders no `MaskStyle`: a
        DynamoDB read returns stored items verbatim, so there is no stage in
        which an attribute's VALUE could be transformed. `_SUPPORTED_MASKS` is
        empty for exactly that reason, and a value-masked policy never reaches
        here — `resolve_read_scope` refuses it first.

        With no mask (``mask_columns`` False) a caller ProjectionExpression
        passes through untouched. With a mask, the emitted projection is an
        inclusion list of visible attributes — intersected with the caller's
        requested attributes when they sent a projection — every attribute
        aliased via ExpressionAttributeNames (``#dlc_cN``) so reserved words
        (``name``, ``status``, …) can never break it and a denied attribute
        is never named.
        """
        if not scope.get("mask_columns"):
            return
        visible = list(scope.get("visible") or [])

        requested = kwargs.pop("ProjectionExpression", None)
        if requested is not None:
            caller_names = kwargs.get("ExpressionAttributeNames") or {}
            wanted = _projection_attributes(str(requested), caller_names)
            projected = [c for c in visible if c in wanted]
            if not projected:
                raise AccessDenied(
                    "the requested projection names only attributes the "
                    "access policy masks — no readable attribute survives, "
                    "refusing the read (fail closed)"
                )
        else:
            projected = visible

        names = dict(kwargs.get("ExpressionAttributeNames") or {})
        parts: list[str] = []
        for i, col in enumerate(projected):
            alias = f"#dlc_c{i}"
            while alias in names:
                alias = f"{alias}_"
            names[alias] = col
            parts.append(alias)
        kwargs["ProjectionExpression"] = ", ".join(parts)
        kwargs["ExpressionAttributeNames"] = names

    def _rows_response(self, raw_items: list[dict[str, Any]], query_text: str):
        """Wrap raw typed items in the standard QueryResponse."""
        from datalic_db_core import QueryResponse

        from datalic_dynamodb.connector import _deserialize_item

        data = [_deserialize_item(r) for r in raw_items]
        columns = list(data[0].keys()) if data else []
        return QueryResponse(
            columns=columns,
            rows=data,
            row_count=len(data),
            database_type="dynamodb",
            query=query_text,
        )


# ── Pure helpers (no connector state) ────────────────────────────────


def _scope_for(
    table: str, scopes: Mapping[str, dict[str, Any]]
) -> dict[str, Any] | None:
    """The scope descriptor for ``table``, or None when unscoped.

    DynamoDB's ``list_tables`` returns bare names (``fully_qualified`` equals
    ``name``), so an exact match is the norm; the leaf match tolerates a
    caller that keyed the scope with a qualified ``region.table`` form.
    """
    if table in scopes:
        return scopes[table]
    leaf = table.split(".")[-1]
    for name, scope in scopes.items():
        if name.split(".")[-1] == leaf:
            return scope
    return None


def _key_scope_from_filters(
    row_filters: Sequence[str], subject: str | None
) -> dict[str, Any] | None:
    """Translate the policy's row filters into the tenancy key bound.

    Accepts exactly the two canonical forms (module docstring). Anything
    else — non-JSON, non-object, unknown keys, both forms at once, more than
    one effective filter, wrong value types — raises AccessDenied: a filter
    this driver cannot enforce as a partition-key bound must refuse the
    read, never be dropped.
    """
    effective = [f for f in row_filters if f and f.strip()]
    if not effective:
        return None
    if len(effective) > 1:
        raise AccessDenied(
            "DynamoDB tenancy binds the partition key, and a read can pin it "
            "to only one value/prefix — multiple row filters cannot be "
            "combined, refusing the read (fail closed)"
        )
    raw = effective[0]
    try:
        doc = json.loads(raw)
    except (json.JSONDecodeError, TypeError) as e:
        raise AccessDenied(
            f"row filter is not valid JSON and cannot be enforced as a "
            f"DynamoDB partition-key bound — refusing the read rather than "
            f"dropping the filter (fail closed): {raw!r}"
        ) from e
    if not isinstance(doc, dict) or len(doc) != 1:
        raise AccessDenied(
            f"row filter must be a JSON object with exactly one of "
            f"{FILTER_KEY_EQUALS!r} or {FILTER_KEY_PREFIX!r} — refusing the "
            f"read (fail closed): {raw!r}"
        )

    if FILTER_KEY_EQUALS in doc:
        value = doc[FILTER_KEY_EQUALS]
        if not isinstance(value, str) or not value:
            raise AccessDenied(
                f"{FILTER_KEY_EQUALS} must be a non-empty string — refusing "
                f"the read (fail closed): {raw!r}"
            )
        if value == SUBJECT_PLACEHOLDER:
            # resolve_subject already guaranteed a validated subject exists
            # whenever the raw filter text carries the placeholder.
            value = subject
        return {"form": "equals", "value": value}

    if FILTER_KEY_PREFIX in doc:
        segments = doc[FILTER_KEY_PREFIX]
        if (
            not isinstance(segments, list)
            or not segments
            or not all(isinstance(s, str) and s for s in segments)
        ):
            raise AccessDenied(
                f"{FILTER_KEY_PREFIX} must be a non-empty list of non-empty "
                f"string segments — refusing the read (fail closed): {raw!r}"
            )
        bound = [
            subject if s == SUBJECT_PLACEHOLDER else s for s in segments
        ]
        # Trailing delimiter, so prefix TENANT#42# never matches TENANT#421#.
        prefix = PREFIX_DELIMITER.join(bound) + PREFIX_DELIMITER
        return {"form": "prefix", "value": prefix}

    raise AccessDenied(
        f"row filter has no recognized key (expected {FILTER_KEY_EQUALS!r} "
        f"or {FILTER_KEY_PREFIX!r}) — refusing the read (fail closed): {raw!r}"
    )


def _hash_key(key_schema: list[dict[str, Any]]) -> str | None:
    """The HASH (partition) attribute name of a KeySchema list, or None."""
    for entry in key_schema:
        if entry.get("KeyType") == "HASH":
            return entry.get("AttributeName")
    return None


def _string_value(value: Any) -> str | None:
    """The comparable string of an AttributeValue (typed or plain).

    Only string partition keys are comparable to the subject bound (the
    subject is a validated string token). Returns None for anything else —
    the caller refuses (fail closed) rather than coercing.
    """
    if isinstance(value, str):
        return value
    if isinstance(value, dict) and set(value.keys()) == {"S"}:
        inner = value["S"]
        return inner if isinstance(inner, str) else None
    return None


def _value_in_scope(value: str, key_scope: dict[str, Any]) -> bool:
    """True when a concrete partition key value satisfies the bound."""
    if key_scope["form"] == "equals":
        return value == key_scope["value"]
    if key_scope["form"] == "prefix":
        return value.startswith(key_scope["value"])
    raise ValueError(f"unknown key scope form: {key_scope['form']!r}")


def _check_key_in_scope(
    table: str, key: dict[str, Any], pk: str, key_scope: dict[str, Any]
) -> None:
    """Refuse a GetItem/BatchGet key outside the tenant bound."""
    if not isinstance(key, dict) or pk not in key:
        raise AccessDenied(
            f"GetItem key for {table!r} does not carry the partition key "
            f"{pk!r} — refusing the scoped read (fail closed)"
        )
    value = _string_value(key[pk])
    if value is None:
        raise AccessDenied(
            f"partition key {pk!r} of {table!r} is not a string value — the "
            f"tenant bound is a string and cannot be verified against it, "
            f"refusing the read (fail closed)"
        )
    if not _value_in_scope(value, key_scope):
        raise AccessDenied(
            f"key {pk!r}={value!r} of {table!r} is outside the tenant "
            f"partition-key bound — refusing the read (fail closed)"
        )


# Attribute-name or alias token followed by ``=`` and a value placeholder —
# the only partition-key comparison DynamoDB's KeyConditionExpression allows.
_EQ_CONDITION_RE = re.compile(
    r"(#?[A-Za-z_][A-Za-z0-9_.]*)\s*=\s*(:[A-Za-z0-9_]+)"
)
# Any non-equality operator applied to a name: begins_with(name, …),
# BETWEEN, <, <=, >, >= — none of these can pin a partition key.
_BEGINS_WITH_RE = re.compile(
    r"begins_with\s*\(\s*(#?[A-Za-z_][A-Za-z0-9_.]*)", re.IGNORECASE
)
_RANGE_RE = re.compile(
    r"(#?[A-Za-z_][A-Za-z0-9_.]*)\s*(?:<=|>=|<|>|\bBETWEEN\b)", re.IGNORECASE
)


def _bind_key_condition(
    table: str,
    expr: str,
    names: dict[str, str],
    values: dict[str, Any],
    pk: str,
    key_scope: dict[str, Any],
) -> tuple[str, dict[str, str], dict[str, Any]]:
    """Verify (or inject) the partition-key condition of a Query.

    Returns the possibly-rewritten ``(expression, names, values)``. The
    caller's condition is analyzed structurally — aliases resolved through
    ExpressionAttributeNames, values read from ExpressionAttributeValues,
    never a string comparison on the subject spliced into the expression.

    - The partition key compared with ``=`` to a value placeholder: the
      referenced value must satisfy the bound (equal for the equals form,
      start with the prefix for the prefix form) — else refuse.
    - The partition key under any other operator (``begins_with``, range,
      ``BETWEEN``): refuse — DynamoDB only allows equality on the partition
      key, and none of those pins a single tenant value.
    - No partition-key condition at all: the equals form injects
      ``#dlc_pk = :dlc_tenant`` (AND-ed with the caller's expression); the
      prefix form refuses — a prefix is not expressible as a partition-key
      condition, so the caller must supply the exact key value.
    """

    def _resolve(token: str) -> str:
        return names.get(token, token) if token.startswith("#") else token

    # Any non-equality operator on the partition key can't pin the tenant.
    for regex in (_BEGINS_WITH_RE, _RANGE_RE):
        for match in regex.finditer(expr):
            if _resolve(match.group(1)) == pk:
                raise AccessDenied(
                    f"the key condition applies a non-equality operator to "
                    f"the tenant-bound partition key {pk!r} of {table!r} — "
                    f"only an equality pin to the tenant's value is allowed, "
                    f"refusing the read (fail closed)"
                )

    pk_value_refs = [
        match.group(2)
        for match in _EQ_CONDITION_RE.finditer(expr)
        if _resolve(match.group(1)) == pk
    ]

    if pk_value_refs:
        for ref in pk_value_refs:
            if ref not in values:
                raise AccessDenied(
                    f"the key condition pins {pk!r} to {ref} but "
                    f"ExpressionAttributeValues does not carry it — the "
                    f"tenant bound cannot be verified, refusing the read "
                    f"(fail closed)"
                )
            value = _string_value(values[ref])
            if value is None:
                raise AccessDenied(
                    f"the key condition pins {pk!r} of {table!r} to a "
                    f"non-string value — the tenant bound is a string and "
                    f"cannot be verified against it, refusing the read "
                    f"(fail closed)"
                )
            if not _value_in_scope(value, key_scope):
                raise AccessDenied(
                    f"the key condition pins {pk!r} of {table!r} to "
                    f"{value!r}, outside the tenant partition-key bound — "
                    f"refusing the read (fail closed)"
                )
        return expr, names, values

    # No partition-key condition in the caller's expression.
    if key_scope["form"] == "prefix":
        raise AccessDenied(
            f"the key condition does not pin the partition key {pk!r} of "
            f"{table!r}, and the tenant bound is a PREFIX — DynamoDB only "
            f"allows equality on the partition key in a "
            f"KeyConditionExpression, so the prefix cannot be injected. "
            f"Supply the exact partition key value (it must start with the "
            f"tenant prefix)."
        )

    # Equals form: inject the bound pin, composed as expression fragments
    # with attribute-name/value placeholders — the subject is carried as an
    # ExpressionAttributeValue, never spliced into the expression text.
    name_alias = _INJECTED_NAME
    while name_alias in names:
        name_alias = f"{name_alias}_"
    value_alias = _INJECTED_VALUE
    while value_alias in values:
        value_alias = f"{value_alias}_"

    new_names = dict(names)
    new_values = dict(values)
    new_names[name_alias] = pk
    new_values[value_alias] = {"S": key_scope["value"]}
    pinned = f"{name_alias} = {value_alias}"
    new_expr = f"{pinned} AND ({expr})" if expr.strip() else pinned
    return new_expr, new_names, new_values


def _projection_attributes(expression: str, names: Mapping[str, str]) -> set[str]:
    """The attribute names a caller ProjectionExpression requests.

    Comma-separated top-level attribute names / aliases; aliases resolve
    through the caller's ExpressionAttributeNames. Document paths keep their
    top-level segment (masking is per top-level attribute).
    """
    wanted: set[str] = set()
    for part in expression.split(","):
        token = part.strip()
        if not token:
            continue
        top = token.split(".", 1)[0].strip()
        if top.startswith("#"):
            top = names.get(top, top)
        wanted.add(top)
    return wanted


def _partiql_scoped_reference(
    statement: str, scopes: Mapping[str, dict[str, Any]]
) -> str | None:
    """The first scoped table the PartiQL statement references, or None.

    Conservative word-boundary match on each scoped table name (quoted or
    bare, case-insensitive): over-matching refuses a legal statement (safe),
    under-matching is prevented by matching the bare name anywhere it
    appears as a standalone token.
    """
    for name in scopes:
        leaf = name.split(".")[-1]
        pattern = re.compile(
            r"(?<![A-Za-z0-9_])" + re.escape(leaf) + r"(?![A-Za-z0-9_])",
            re.IGNORECASE,
        )
        if pattern.search(statement):
            return leaf
    return None
