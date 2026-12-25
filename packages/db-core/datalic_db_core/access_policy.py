"""AccessPolicy — the per-object permission object every front door checks.

Where ``TableFilter`` answers a coarse "is this table in the allowed set at
all?", ``AccessPolicy`` answers the finer question every read/write path
needs at the moment it runs:

  - Can this action (read / write) touch this object *right now*?
  - Which columns of that object are readable / writable?
  - What row filter must be AND-ed into any access?

Two invariants make this object safe to put in front of a database:

FAIL-CLOSED (deny by default)
=============================
An object the policy never names is denied. There is no "allow the rest"
fallback — ``default_permission`` is ``Permission.NONE`` unless a caller
explicitly opts into something looser. Any ambiguity resolves to deny.

SCOPE CAN ONLY NARROW
=====================
A token, session, or derived scope is itself an ``AccessPolicy``. Applying
it with :meth:`AccessPolicy.narrow` produces the *intersection* of the two:

  - permissions drop to the lower of the two (``min``),
  - column allow-lists intersect, column deny-lists union,
  - a k-anonymity threshold rises to the larger of the two (hiding more),
  - row filters concatenate (every filter still applies — AND, not OR),
  - an object the scope does not name falls back to the scope's
    ``default_permission`` (so a tight scope silently locks down objects
    the base granted).

A scope can therefore only ever *remove* access. An attempt to widen —
grant WRITE where the base grants READ, allow a column the base denies,
drop a row filter — is ignored: the intersection keeps the stricter side.

This module is pure: no I/O, no import-time side effects. Every type is a
frozen dataclass so a policy can be shared without defensive copying.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from enum import Enum
from typing import Mapping


class Permission(str, Enum):
    """What a subject may do to an object. WRITE implies READ; NONE denies.

    ``AGGREGATE`` sits between ``NONE`` and ``READ``: the object may be read,
    but only through an *aggregating* projection the driver composes. A raw
    row of an aggregate-only object never leaves the driver. :func:`evaluate`
    therefore refuses :attr:`Action.READ` on an aggregate grant — the only way
    to reach the object is the driver's own scoped composition, which
    :func:`~datalic_db_core.access_policy_port.resolve_read_scope` routes to.
    A dialect that cannot compose that projection declares so and refuses the
    grant outright (fail closed), rather than serving raw rows.
    """

    NONE = "none"
    AGGREGATE = "aggregate"
    READ = "read"
    WRITE = "write"


class Action(str, Enum):
    """The operation being checked against a policy at a front door.

    ``AGGREGATE`` is the weakest read: "read this object through an
    aggregating projection". A ``READ`` or ``WRITE`` grant satisfies it; an
    ``AGGREGATE`` grant satisfies only it.
    """

    AGGREGATE = "aggregate"
    READ = "read"
    WRITE = "write"


class MaskStyle(str, Enum):
    """How a masked column's value is transformed before it leaves the driver.

    A masked column stays QUERYABLE — it appears in the projection so joins,
    grouping, and counts still work — but only its transformed form is ever
    returned:

    - ``HASH`` — a deterministic hash (same input → same output), so equality
      joins and ``COUNT(DISTINCT ...)`` still work while the raw value is
      hidden. Determinism leaks equality by design; pick ``REDACT`` when even
      equality is sensitive.
    - ``REDACT`` — a fixed placeholder; every value looks identical.
    - ``LAST4`` — the last four characters, the rest redacted (card tails,
      phone numbers).
    - ``NULL`` — a typed null; the column exists but carries no value.
    """

    HASH = "hash"
    REDACT = "redact"
    LAST4 = "last4"
    NULL = "null"


# Mask-style strictness ordering: higher hides more. When two policies mask
# the same column with different styles, ``narrow`` keeps the stricter one, so
# an intersection can only ever hide more — never less. NULL reveals nothing;
# LAST4 reveals the most (four characters).
_MASK_STRICTNESS: dict[MaskStyle, int] = {
    MaskStyle.LAST4: 0,
    MaskStyle.HASH: 1,
    MaskStyle.REDACT: 2,
    MaskStyle.NULL: 3,
}


def _stricter_mask(a: MaskStyle, b: MaskStyle) -> MaskStyle:
    """Return the mask that hides more (the higher strictness rank)."""
    return a if _MASK_STRICTNESS[a] >= _MASK_STRICTNESS[b] else b


# Permission strength ordering. Higher wins; ``min`` narrows. Defined once so
# both the evaluator and the narrowing logic rank permissions identically.
# AGGREGATE grants strictly less than READ: it cannot answer a raw-row read.
_PERMISSION_RANK: dict[Permission, int] = {
    Permission.NONE: 0,
    Permission.AGGREGATE: 1,
    Permission.READ: 2,
    Permission.WRITE: 3,
}

# The permission an action requires to be allowed.
_ACTION_REQUIRES: dict[Action, Permission] = {
    Action.AGGREGATE: Permission.AGGREGATE,
    Action.READ: Permission.READ,
    Action.WRITE: Permission.WRITE,
}


@dataclass(frozen=True)
class ObjectRef:
    """Identity of a database object: (database, schema, leaf name).

    ``schema`` is ``None`` for single-level stores (Redis, DynamoDB) or when
    the object is not schema-scoped. ``name`` is the leaf — table, view,
    collection, or index. Frozen so it is hashable and usable as a dict key.
    """

    database: str
    name: str
    schema: str | None = None


@dataclass(frozen=True)
class SchemaRef:
    """Identity of a whole schema (namespace): (database, schema).

    Keys :attr:`AccessPolicy.schemas`, granting or denying every object in
    the schema without listing each one. Frozen so it is hashable.
    """

    database: str
    schema: str


# ── Subject templating ─────────────────────────────────────────────────
#
# A registered row filter may be a TEMPLATE — ``tenant_id = :subject`` in
# SQL, ``{"tenant_id": ":subject"}`` as a Mongo $match — and the tenant
# VALUE (the "subject") arrives per request from the verified token, never
# from model-generated input. db-core owns the placeholder token and the
# validation; each driver owns the dialect-safe binding (SQL quoting, JSON
# value substitution). The value can only ever ADD a constraint: there is
# no value that removes a filter or names a different column.

SUBJECT_PLACEHOLDER = ":subject"

# Strict allow-list for subject values, shared by every binder. Excludes
# quotes, whitespace, backslashes, and statement punctuation so a validated
# subject is safe to bind as a quoted literal in any dialect.
_SUBJECT_VALUE_RE = re.compile(r"[A-Za-z0-9_.@:-]{1,128}\Z")

# Whole-token match for the placeholder inside a filter's text form, so a
# column named ``subject_kind`` or a literal ``':subject_x'`` never counts.
_PLACEHOLDER_RE = re.compile(r"(?<![A-Za-z0-9_]):subject(?![A-Za-z0-9_])")


def validate_subject(subject: str) -> str:
    """Return ``subject`` if it is safe to bind; raise ``ValueError`` otherwise.

    Fail-closed: anything outside the strict allow-list (1–128 chars of
    letters, digits, ``_ . @ : -``) is refused — never trimmed or escaped
    into acceptability.
    """
    if not isinstance(subject, str) or _SUBJECT_VALUE_RE.match(subject) is None:
        raise ValueError(
            "subject value is not safe to bind into a row filter "
            "(allowed: 1-128 chars of letters, digits, '_', '.', '@', ':', '-')"
        )
    return subject


def filter_requires_subject(filter_text: str) -> bool:
    """True when a row filter's text form contains the ``:subject`` placeholder."""
    return _PLACEHOLDER_RE.search(filter_text) is not None


def policy_requires_subject(policy: "AccessPolicy") -> bool:
    """True when any row filter anywhere in ``policy`` is subject-templated."""
    grants = list(policy.objects.values()) + list(policy.schemas.values())
    return any(
        filter_requires_subject(f) for grant in grants for f in grant.row_filters
    )


@dataclass(frozen=True)
class ObjectPolicy:
    """The access grant for one object.

    ``allow_columns is None`` means "all columns" (subject to ``deny_columns``);
    a non-None set is an allow-list — only those columns are visible.
    ``row_filters`` are opaque predicate strings that all apply (AND).

    ``mask_columns`` maps a column to the :class:`MaskStyle` its value is
    transformed with. A masked column still APPEARS in the projection (it is
    queryable), but only its transformed form leaves the driver.

    Column precedence, strictest first: ``deny_columns`` > ``mask_columns`` >
    ``allow_columns``. A column that is both denied and masked is denied (deny
    wins). A masked column appears even if an allow-list does not name it
    (mask is an explicit "show this, but transformed" instruction).

    ``min_group_size`` is the k-anonymity threshold: the driver's aggregating
    projection keeps only groups at least this many rows share. It is
    meaningful ONLY on an :attr:`Permission.AGGREGATE` grant — a raw-row read
    has no groups to threshold — so pairing it with any other permission
    raises rather than being silently ignored, which is how it came to be an
    inert field in the first place.
    """

    permission: Permission = Permission.NONE
    allow_columns: frozenset[str] | None = None
    deny_columns: frozenset[str] = field(default_factory=frozenset)
    row_filters: tuple[str, ...] = ()
    mask_columns: Mapping[str, MaskStyle] = field(default_factory=dict)
    min_group_size: int | None = None

    def __post_init__(self) -> None:
        """Reject a threshold that could never be applied (fail loud)."""
        if self.min_group_size is None:
            return
        if self.permission is not Permission.AGGREGATE:
            raise ValueError(
                f"min_group_size={self.min_group_size} was set on a grant whose "
                f"permission is {self.permission.value!r}; the threshold "
                f"suppresses small GROUPS, and only an "
                f"{Permission.AGGREGATE.value!r} grant is read through an "
                f"aggregating projection. Set the permission to "
                f"{Permission.AGGREGATE.value!r}, or drop the threshold."
            )
        if not isinstance(self.min_group_size, int) or isinstance(
            self.min_group_size, bool
        ):
            raise ValueError(
                f"min_group_size must be an int, got "
                f"{type(self.min_group_size).__name__}"
            )
        if self.min_group_size < 1:
            raise ValueError(
                f"min_group_size must be >= 1, got {self.min_group_size}; a "
                f"threshold below one group member suppresses nothing"
            )

    def column_allowed(self, column: str) -> bool:
        """Return True iff ``column`` appears in the projection at all.

        Includes masked columns: a masked column IS returned (transformed),
        so it survives here. Only a denied column, or a column absent from a
        non-empty allow-list (and not masked), is excluded.
        """
        if column in self.deny_columns:
            return False
        if column in self.mask_columns:
            return True  # mask > allow: a masked column always appears
        if self.allow_columns is None:
            return True
        return column in self.allow_columns

    def column_mask(self, column: str) -> MaskStyle | None:
        """Return the mask style for ``column``, or ``None`` if unmasked.

        A denied column has no mask (it never appears); deny wins over mask.
        """
        if column in self.deny_columns:
            return None
        return self.mask_columns.get(column)


@dataclass(frozen=True)
class AccessPolicy:
    """A deny-by-default map of object -> grant, plus a floor for everything else.

    ``objects`` names the explicitly-scoped objects. ``schemas`` grants or
    denies a whole schema at once (every object in it) without listing each
    object. Resolution order is most-specific-wins: an object entry beats its
    schema's entry, which beats ``default_permission`` (``NONE`` = denied).
    Because the map keys are :class:`ObjectRef` / :class:`SchemaRef`,
    schema-qualified and unqualified objects are distinct entries — no
    accidental collapse.
    """

    objects: Mapping[ObjectRef, ObjectPolicy] = field(default_factory=dict)
    default_permission: Permission = Permission.NONE
    schemas: Mapping[SchemaRef, ObjectPolicy] = field(default_factory=dict)

    def policy_for(self, obj: ObjectRef) -> ObjectPolicy:
        """Return the object's grant: object rule > schema rule > default floor."""
        listed = self.objects.get(obj)
        if listed is not None:
            return listed
        if obj.schema is not None:
            schema_grant = self.schemas.get(
                SchemaRef(database=obj.database, schema=obj.schema)
            )
            if schema_grant is not None:
                return schema_grant
        return ObjectPolicy(permission=self.default_permission)

    def schema_policy_for(self, ref: SchemaRef) -> ObjectPolicy:
        """Return the schema's grant, or the deny-by-default floor if unlisted."""
        listed = self.schemas.get(ref)
        if listed is not None:
            return listed
        return ObjectPolicy(permission=self.default_permission)

    def narrow(self, scope: "AccessPolicy") -> "AccessPolicy":
        """Return the intersection of this policy and ``scope`` (never widens).

        The result grants, for every object and schema, the *stricter* of the
        two sides: the lower permission, the intersected column allow-list,
        the unioned deny-list, and both row filters concatenated. An entry
        named by only one side still falls back to the other side's
        resolution (schema rule, then ``default_permission``), so a scope
        silently locks down anything it does not mention.
        """
        default_permission = _min_permission(
            self.default_permission, scope.default_permission
        )
        # policy_for on each side already resolves object > schema > default,
        # so intersecting per key stays correct with schema rules in play.
        keys = set(self.objects) | set(scope.objects)
        narrowed: dict[ObjectRef, ObjectPolicy] = {}
        for key in keys:
            narrowed[key] = _intersect(self.policy_for(key), scope.policy_for(key))
        schema_keys = set(self.schemas) | set(scope.schemas)
        narrowed_schemas: dict[SchemaRef, ObjectPolicy] = {}
        for skey in schema_keys:
            narrowed_schemas[skey] = _intersect(
                self.schema_policy_for(skey), scope.schema_policy_for(skey)
            )
        return replace(
            self,
            objects=narrowed,
            default_permission=default_permission,
            schemas=narrowed_schemas,
        )


@dataclass(frozen=True)
class Decision:
    """The result of :func:`evaluate` — allow/deny plus the surviving grant.

    ``allowed`` is the read/write verdict for the requested action. The column
    and row-filter fields describe *how* access is constrained when allowed;
    they are still populated on a deny so a caller can log what was blocked.

    ``permission is Permission.AGGREGATE`` tells the driver the object may be
    read only through an aggregating projection, and ``min_group_size`` is the
    threshold that projection must apply.
    """

    allowed: bool
    action: Action
    permission: Permission
    allow_columns: frozenset[str] | None
    deny_columns: frozenset[str]
    row_filters: tuple[str, ...]
    reason: str
    mask_columns: Mapping[str, MaskStyle] = field(default_factory=dict)
    min_group_size: int | None = None

    def column_allowed(self, column: str) -> bool:
        """Return True iff ``column`` appears in the projection (visible OR masked)."""
        if column in self.deny_columns:
            return False
        if column in self.mask_columns:
            return True
        if self.allow_columns is None:
            return True
        return column in self.allow_columns

    def column_mask(self, column: str) -> MaskStyle | None:
        """Return the mask style for ``column``, or ``None`` if unmasked/denied."""
        if column in self.deny_columns:
            return None
        return self.mask_columns.get(column)


def evaluate(policy: AccessPolicy, obj: ObjectRef, action: Action) -> Decision:
    """Evaluate ``action`` against ``policy`` for ``obj`` — pure, fail-closed."""
    action = _coerce_action(action)
    required = _required_permission(action)
    grant = policy.policy_for(obj)
    allowed = _PERMISSION_RANK[grant.permission] >= _PERMISSION_RANK[required]
    if allowed:
        reason = f"{action.value} allowed: object grants {grant.permission.value}"
    elif grant.permission is Permission.AGGREGATE and action is Action.READ:
        # The single most confusing deny in the system, spelled out: the object
        # IS granted, but only through an aggregating projection. A caller that
        # wants it must go through the driver's scoped composition.
        reason = (
            "read denied: the object is aggregate-only — it can be read only "
            "through an aggregating projection, never as raw rows"
        )
    else:
        reason = (
            f"{action.value} denied: object grants {grant.permission.value}, "
            f"needs {required.value}"
        )
    return Decision(
        allowed=allowed,
        action=action,
        permission=grant.permission,
        allow_columns=grant.allow_columns,
        deny_columns=grant.deny_columns,
        row_filters=grant.row_filters,
        reason=reason,
        mask_columns=dict(grant.mask_columns),
        min_group_size=grant.min_group_size,
    )


def _coerce_action(action: Action) -> Action:
    """Normalize an ``Action`` or its string value; unknown values raise."""
    if isinstance(action, Action):
        return action
    try:
        return Action(action)
    except (ValueError, KeyError, TypeError):
        # Fail-closed: an unrecognized action is never treated as permissive.
        raise ValueError(f"unknown action: {action}") from None


def _required_permission(action: Action) -> Permission:
    """Map an action to the permission it requires; unknown actions raise."""
    # Exhaustive dispatch: an action outside the known set raises rather than
    # silently returning a permissive default (fail-closed).
    required = _ACTION_REQUIRES.get(action)
    if required is None:
        raise ValueError(f"unknown action: {action}")
    return required


def _min_permission(a: Permission, b: Permission) -> Permission:
    """Return the weaker of two permissions (the one that grants less)."""
    return a if _PERMISSION_RANK[a] <= _PERMISSION_RANK[b] else b


def _intersect(base: ObjectPolicy, scope: ObjectPolicy) -> ObjectPolicy:
    """Combine two object grants into the stricter one (never widens)."""
    permission = _min_permission(base.permission, scope.permission)

    if base.allow_columns is None:
        allow_columns = scope.allow_columns
    elif scope.allow_columns is None:
        allow_columns = base.allow_columns
    else:
        allow_columns = base.allow_columns & scope.allow_columns

    deny_columns = base.deny_columns | scope.deny_columns
    row_filters = base.row_filters + scope.row_filters

    # Masks union; where both sides mask a column, keep the stricter style. A
    # column denied by either side is not masked (deny wins), so it is dropped
    # from the merged mask map — the intersection can only ever hide more.
    mask_columns: dict[str, MaskStyle] = {}
    for source in (base.mask_columns, scope.mask_columns):
        for column, style in source.items():
            if column in deny_columns:
                continue
            existing = mask_columns.get(column)
            mask_columns[column] = (
                style if existing is None else _stricter_mask(existing, style)
            )

    # The threshold hides more as it grows, so the intersection keeps the
    # LARGER of the two — the same "stricter side wins" rule the rest of this
    # function follows. It is dropped when the intersected permission is no
    # longer AGGREGATE: a READ result has no groups to threshold, and a NONE
    # result denies the object outright. Keeping it would violate
    # ObjectPolicy's invariant, so the drop is required, not cosmetic.
    if permission is Permission.AGGREGATE:
        thresholds = [
            n for n in (base.min_group_size, scope.min_group_size) if n is not None
        ]
        min_group_size = max(thresholds) if thresholds else None
    else:
        min_group_size = None

    return ObjectPolicy(
        permission=permission,
        allow_columns=allow_columns,
        deny_columns=deny_columns,
        row_filters=row_filters,
        mask_columns=mask_columns,
        min_group_size=min_group_size,
    )
