"""Redis access-policy enforcement — the ``SupportsAccessPolicy`` impl.

Folds an :class:`~datalic_db_core.AccessPolicy` into Redis's native access
shape. Redis has no rows or columns to filter — tenancy is KEY-PREFIX
tenancy: a tenant's data lives under ``tenant:<id>:...`` keys, and the
scope pins every command to that prefix. So the "native fragment" this
driver composes is not a query at all; it is a *scope descriptor*::

    {"key_prefix": "tenant:42:orders:"}

that :meth:`RedisAccessPolicyMixin.execute_scoped` enforces against every
key argument of the command before anything reaches the server. Dialect-
native enforcement lives here, not in datalic-db-core.

The canonical row-filter form (what the policy's ``row_filters`` entries
must contain for a Redis object) is a JSON object with exactly one key::

    {"key_prefix_template": ["tenant", ":subject", "orders"]}

a LIST of key segments joined with ``:``. Segments are lists — never a
single pre-joined string — because the subject placeholder ``":subject"``
itself contains a colon: embedding it in a colon-delimited string would be
ambiguous. The segment that is exactly ``":subject"`` is replaced by the
per-request tenant subject (validated by the shared db-core gate); every
other segment must be a plain literal — no colons, no glob metacharacters.
The bound prefix always ends with the ``:`` separator, so a prefix
``tenant:42:orders:`` can never match a sibling key like
``tenant:42:orders_secret``.

Fail-closed refusals (all :class:`~datalic_db_core.AccessDenied`):

- the policy denies the action for the object;
- the policy carries a column mask (``allow_columns`` / ``deny_columns``)
  for a Redis object — column masking does not map to a key-value store,
  and silently ignoring a mask would leak whatever the mask meant to hide;
- a row filter is not the canonical ``key_prefix_template`` JSON form;
- a template needs a subject but none was provided, or the subject fails
  the shared strict allow-list, or the subject contains ``:`` (a colon in
  the subject would splice extra key segments into the prefix);
- multiple row filters AND-compose to an unsatisfiable prefix set;
- the policy constrains the object with no row filter at all (a Redis
  scope without a prefix has nothing to enforce).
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
    Permission,
    QueryResponse,
    SUBJECT_PLACEHOLDER,
    evaluate,
    resolve_subject,
)

# Redis renders no aggregating projection — see the refusal in
# `apply_access_policy`. The empty set is the fail-closed answer, declared
# here so the driver-coverage gate can read it from source.
_SUPPORTED_AGGREGATION: frozenset = frozenset()

# The one key the canonical Redis row-filter JSON object carries.
KEY_PREFIX_TEMPLATE = "key_prefix_template"

# A literal template segment: no ':' (the segment separator), no Redis glob
# metacharacters (* ? [ ] ^ \), no whitespace, no quotes. Fail-closed: a
# segment outside this allow-list is refused, never escaped into shape.
_SEGMENT_RE = re.compile(r"[A-Za-z0-9_.@-]{1,128}\Z")

# ── Scoped command coverage ───────────────────────────────────────────
#
# Key positions per read command, so execute_scoped can check EVERY key a
# command touches against the bound prefix. A command absent from both
# tables (and not SCAN) is refused: if we cannot positionally determine
# its keys — FT.SEARCH reads an index spanning arbitrary keys, DBSIZE /
# INFO read the whole keyspace — we fail closed rather than guess.

# Commands whose single key argument is the first argument after the name.
_SINGLE_KEY_COMMANDS = frozenset({
    "GET", "STRLEN", "GETRANGE", "TYPE", "TTL", "PTTL",
    "HGET", "HGETALL", "HMGET", "HKEYS", "HVALS", "HLEN", "HEXISTS",
    "LRANGE", "LLEN", "LINDEX",
    "SMEMBERS", "SISMEMBER", "SCARD",
    "ZRANGE", "ZRANGEBYSCORE", "ZSCORE", "ZCARD", "ZCOUNT", "ZRANK",
    "XRANGE", "XREVRANGE", "XLEN",
    "JSON.GET", "JSON.TYPE", "JSON.ARRLEN", "JSON.OBJKEYS", "JSON.OBJLEN",
})

# Commands where every argument is a key.
_ALL_KEYS_COMMANDS = frozenset({
    "MGET", "EXISTS", "SINTER", "SUNION", "SDIFF",
})

# JSON.MGET key [key ...] path — every argument but the trailing JSONPath.
_ALL_BUT_LAST_COMMANDS = frozenset({"JSON.MGET"})


def _parse_prefix_template(raw: str) -> list[str]:
    """Parse one row filter into its template segments — fail-closed.

    Accepts only the canonical form: a JSON object with exactly the
    ``key_prefix_template`` key holding a non-empty list of segments, each
    either the ``":subject"`` placeholder or a plain literal matching the
    strict segment allow-list. Anything else raises
    :class:`~datalic_db_core.AccessDenied` — silently dropping or loosely
    interpreting a filter would widen access.
    """
    try:
        doc = json.loads(raw)
    except (json.JSONDecodeError, TypeError) as e:
        raise AccessDenied(
            f"row filter is not valid JSON and cannot be enforced as a "
            f"Redis key-prefix scope — refusing the read rather than "
            f"dropping the filter (fail closed): {raw!r}"
        ) from e
    if not isinstance(doc, dict) or set(doc) != {KEY_PREFIX_TEMPLATE}:
        raise AccessDenied(
            f"Redis row filters must be the canonical form "
            f'{{"{KEY_PREFIX_TEMPLATE}": ["seg", ...]}} — refusing a '
            f"non-conforming filter (fail closed): {raw!r}"
        )
    segments = doc[KEY_PREFIX_TEMPLATE]
    if not isinstance(segments, list) or not segments:
        raise AccessDenied(
            f"{KEY_PREFIX_TEMPLATE} must be a non-empty list of key "
            f"segments — refusing (fail closed): {raw!r}"
        )
    for seg in segments:
        if seg == SUBJECT_PLACEHOLDER:
            continue
        if not isinstance(seg, str) or _SEGMENT_RE.match(seg) is None:
            raise AccessDenied(
                f"key-prefix template segment {seg!r} is not a plain "
                f"literal (letters, digits, '_', '.', '@', '-'; no ':' or "
                f"glob characters) and not the {SUBJECT_PLACEHOLDER!r} "
                f"placeholder — refusing (fail closed)"
            )
    return segments


def _bind_prefix(segments: Sequence[str], subject: str | None) -> str:
    """Join template segments into the bound key prefix (trailing ``:``).

    The exact ``":subject"`` segment is replaced by the validated subject;
    a template that needs a subject when none survived the shared gate is
    already refused upstream, so ``subject is None`` here means no segment
    is the placeholder.
    """
    bound = [subject if seg == SUBJECT_PLACEHOLDER else seg for seg in segments]
    return ":".join(bound) + ":"


def bound_key_prefix(row_filters: Sequence[str], subject: str | None) -> str:
    """Return the one key prefix a policy's row filters pin, or refuse.

    Every read this driver governs — a plain key command, a scoped scan, a
    search by meaning — has to arrive at the same prefix from the same
    filters, so the parsing, the subject binding and the conjunction rule
    live here once. A second implementation of any of them is a second
    chance to bind a tenant's prefix slightly differently.

    Raises :class:`~datalic_db_core.AccessDenied` on every non-conforming or
    unbindable input (see the module docstring).
    """
    # Validate every template BEFORE the subject gate, so a malformed
    # filter is refused with the malformed-filter message even when it
    # happens to contain the placeholder text somewhere.
    templates = [_parse_prefix_template(f) for f in row_filters]

    # Shared subject gate: raises when a filter is templated but no
    # subject was provided, or the subject fails the strict allow-list.
    bound_subject = resolve_subject(tuple(row_filters), subject)
    if bound_subject is not None and ":" in bound_subject:
        # Stricter than the shared gate: the subject becomes exactly ONE
        # key segment, and a ':' inside it would splice extra segments
        # into the prefix (e.g. subject "42:admin" turning
        # tenant:<subject>:orders into tenant:42:admin:orders).
        raise AccessDenied(
            "subject value contains ':' — it would splice extra key "
            "segments into the Redis key prefix, so it is refused "
            "(fail closed)"
        )

    prefixes = [_bind_prefix(t, bound_subject) for t in templates]

    # Row filters AND-compose. For prefix constraints the conjunction
    # is the LONGEST prefix, valid only when it extends every other;
    # otherwise no key can satisfy all filters and the read is refused
    # loudly instead of silently returning nothing.
    effective = max(prefixes, key=len)
    for p in prefixes:
        if not effective.startswith(p):
            raise AccessDenied(
                f"the policy's key-prefix filters cannot all hold at "
                f"once ({p!r} vs {effective!r}) — no key satisfies "
                f"their conjunction, refusing (fail closed)"
            )
    return effective


# This dialect renders NO mask style.
# Redis returns the stored value for a key. There is no projection
# stage in which a value could be transformed on read.
#
# A masked column is therefore REFUSED by `resolve_read_scope` before anything
# is composed — the driver never returns the raw value in place of a mask it
# cannot render (fail closed). The empty set is an honest answer, and an
# explicit one: silence is what kept masking a Postgres-and-Mongo-only feature
# while every other dialect refused the whole read without saying a mask had
# caused it.
_SUPPORTED_MASKS: frozenset = frozenset()


class RedisAccessPolicyMixin(AccessPolicyPort):
    """Implements ``SupportsAccessPolicy`` for Redis (key-prefix tenancy).

    Overrides :meth:`apply_access_policy` with the Redis-native scope
    composition (a key-prefix descriptor) and adds :meth:`execute_scoped`,
    which enforces that descriptor against every key a command touches.
    """

    def apply_access_policy(
        self,
        obj: ObjectRef,
        policy: AccessPolicy,
        available_columns: Sequence[str],
        action: Action = Action.READ,
        subject: str | None = None,
    ) -> dict[str, str]:
        """Return the key-prefix scope descriptor ``policy`` pins on ``obj``.

        The descriptor is ``{"key_prefix": "<seg>:<seg>:...:"}`` — the
        policy's ``key_prefix_template`` row filter(s) with the
        ``":subject"`` segment bound to the per-request tenant subject.
        ``available_columns`` is accepted for port parity but plays no
        role: Redis has no columns, so a policy that carries a column mask
        for a Redis object is refused outright rather than silently
        ignored. Raises :class:`~datalic_db_core.AccessDenied` on every
        non-conforming or unbindable input (see module docstring).
        """
        # Redis composes a key-prefix scope, not a query, so it never calls
        # `resolve_read_scope` — the aggregate-tier gate that lives there does
        # not run. Refuse the tier here instead, before `evaluate`, so the
        # message names the store rather than reporting a bare permission
        # mismatch. Declaring nothing and staying silent is what made
        # `min_group_size` inert in the first place.
        if policy.policy_for(obj).permission is Permission.AGGREGATE:
            raise AccessDenied(
                "the access policy grants this Redis object the 'aggregate' "
                "tier, but a Redis scope pins a key prefix rather than "
                "composing an aggregating projection — there is no grouping "
                "stage in which a k-anonymity threshold could suppress a small "
                "group, so the grant is refused (fail closed)"
            )

        decision = evaluate(policy, obj, action)
        if not decision.allowed:
            raise AccessDenied(decision.reason)

        if decision.allow_columns is not None or decision.deny_columns:
            raise AccessDenied(
                "column masking does not apply to redis; use key design — "
                "Redis values have no columns to project, so an "
                "allow_columns / deny_columns mask cannot be enforced and "
                "is refused rather than silently ignored (fail closed)"
            )

        if not decision.row_filters:
            raise AccessDenied(
                "the access policy constrains this Redis object without a "
                "key_prefix_template row filter — a Redis scope has nothing "
                "to enforce without a key prefix, so the read is refused "
                "(fail closed); grant the object unconstrained or add a "
                "key-prefix filter"
            )

        return {"key_prefix": bound_key_prefix(decision.row_filters, subject)}

    # ------------------------------------------------------------------
    # Policy-scoped execution (SupportsScopedExecute seam)
    # ------------------------------------------------------------------

    async def execute_scoped(
        self,
        query: str | dict | list,
        scopes: Mapping[str, Any],
        *,
        max_rows: int = 1000,
    ) -> QueryResponse:
        """Execute a Redis command with every key pinned to a scope prefix.

        ``scopes`` maps an object's listed name (a key-prefix group from
        ``list_tables``) to the descriptor composed by
        :meth:`apply_access_policy` (``{"key_prefix": ...}``). Enforcement,
        all before anything reaches the server:

        1. The repo's read-only guard runs first: write commands, Lua
           scripts, and anything not on the read allow-list raise
           ``ReadOnlyViolationError`` (default-deny, unchanged from
           ``enforce_read_only``).
        2. Every key argument of the command — resolved positionally from
           the read-command tables above — must start with at least one
           bound prefix. A key outside every prefix refuses the whole
           command (:class:`~datalic_db_core.AccessDenied`).
        3. ``SCAN`` must carry a ``MATCH`` pattern that is itself anchored
           inside a bound prefix (the pattern string starts with the
           prefix). A bare ``*``, a missing ``MATCH``, or a pattern not
           anchored in any prefix is refused.
        4. A read command whose keys cannot be positionally determined
           (``FT.SEARCH``, ``DBSIZE``, ``INFO``, ``XINFO``, ...) is
           refused — fail closed, never guessed.

        A command that passes delegates verbatim to :meth:`execute`, so
        result normalization, SCAN paging, and the ``max_rows`` page size
        behave exactly like an unscoped read — no new truncation is
        invented here.
        """
        if not isinstance(query, str):
            raise ValueError("Redis requires command string")

        prefixes = _validate_scope_prefixes(scopes)

        # Read-only guard first (kept in the path): write commands, Lua,
        # and unknown commands are blocked default-deny.
        self.enforce_read_only(query)

        parts = query.strip().split()
        if not parts:
            raise ValueError("Empty command")

        cmd = parts[0].upper()

        if cmd == "SCAN":
            match, _type_filter = self._parse_scan_opts(parts)
            if match is None:
                raise AccessDenied(
                    "SCAN without MATCH walks the whole keyspace — a scoped "
                    "read must anchor its pattern inside the tenant key "
                    "prefix (fail closed)"
                )
            if not any(match.startswith(p) for p in prefixes):
                raise AccessDenied(
                    f"SCAN MATCH pattern {match!r} is not anchored inside "
                    f"any policy key prefix — refusing (fail closed)"
                )
        else:
            keys = _keys_of(cmd, parts)
            for key in keys:
                if not any(key.startswith(p) for p in prefixes):
                    raise AccessDenied(
                        f"key {key!r} is outside every policy key prefix — "
                        f"refusing the whole command (fail closed)"
                    )

        return await self.execute(query, max_rows=max_rows)


def _validate_scope_prefixes(scopes: Mapping[str, Any]) -> list[str]:
    """Extract the bound prefixes from ``scopes`` — fail-closed on shape.

    Every scope value must be the descriptor :meth:`apply_access_policy`
    composes: a dict whose ``key_prefix`` is a non-empty string. An empty
    scope map, or any other shape, is refused — executing against an
    unrecognized scope would mean guessing what it constrains.
    """
    if not scopes:
        raise AccessDenied(
            "execute_scoped was called with no scopes — nothing pins the "
            "command to a key prefix, refusing (fail closed)"
        )
    prefixes: list[str] = []
    for name, descriptor in scopes.items():
        if (
            not isinstance(descriptor, dict)
            or not isinstance(descriptor.get("key_prefix"), str)
            or not descriptor["key_prefix"]
        ):
            raise AccessDenied(
                f"scope for {name!r} is not a Redis key-prefix descriptor "
                f"({{'key_prefix': ...}}) — refusing (fail closed): "
                f"{descriptor!r}"
            )
        prefixes.append(descriptor["key_prefix"])
    return prefixes


def _keys_of(cmd: str, parts: list[str]) -> list[str]:
    """Return every key argument of ``cmd`` — or refuse when undeterminable.

    Positional key extraction from the read-command tables. Fail-closed on
    both axes: a command missing from the tables (keys unknown, or the
    command reads beyond individual keys) and a command with too few
    arguments to carry its keys both raise
    :class:`~datalic_db_core.AccessDenied`.
    """
    if cmd in _SINGLE_KEY_COMMANDS:
        if len(parts) < 2:
            raise AccessDenied(
                f"{cmd} carries no key argument — refusing (fail closed)"
            )
        return [parts[1]]
    if cmd in _ALL_KEYS_COMMANDS:
        if len(parts) < 2:
            raise AccessDenied(
                f"{cmd} carries no key argument — refusing (fail closed)"
            )
        return parts[1:]
    if cmd in _ALL_BUT_LAST_COMMANDS:
        if len(parts) < 3:
            raise AccessDenied(
                f"{cmd} needs at least one key and a path — refusing "
                f"(fail closed)"
            )
        return parts[1:-1]
    raise AccessDenied(
        f"cannot determine which keys {cmd} touches (it may read an index "
        f"or the whole keyspace) — a scoped read only runs commands whose "
        f"key arguments are positionally checkable (fail closed)"
    )
