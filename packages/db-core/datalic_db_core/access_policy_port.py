"""The port a connector implements to enforce an :class:`AccessPolicy`
*inside* the native query — per dialect.

Where :mod:`datalic_db_core.access_policy` answers the pure question "may this
action touch this object, and which columns / row filters constrain it?", this
module is the seam that turns that answer into a native query fragment: a
``WHERE`` predicate + column projection for the SQL family, a ``$match`` +
``$project`` for MongoDB, and so on for every other dialect.

Two rules shape the split:

DIALECT-NATIVE CODE LIVES IN THE DRIVER
=================================================================
This repo is cross-dialect. It never composes a ``SELECT``, a ``$match``, a
Cypher ``WHERE``, or any other native fragment — identifier quoting alone
differs per dialect (``"col"`` on Postgres, `` `col` `` on MySQL, ``[col]`` on
SQL Server), and non-SQL stores don't speak SQL at all. So the port method's
default implementation *raises* :class:`NotImplementedError`, pointing the
reader at the per-DB driver. Each driver overrides it in its own repo and owns
its dialect.

THE DENY LOGIC IS DEFINED ONCE
========================================================
The allow/deny bookkeeping — evaluate the policy, drop denied columns, honor an
allow-list, fail closed when nothing survives — is dialect-agnostic and must not
be re-derived in nineteen driver repos. :func:`resolve_read_scope` is that one
implementation; a driver calls it, then quotes the surviving column names and
composes the native fragment. If a driver re-implemented the masking itself, a
future edit to the deny semantics would silently skip that driver.

This module is pure: no I/O, no import-time side effects.
"""

from __future__ import annotations

from typing import Any, Iterable, Protocol, Sequence, runtime_checkable

from datalic_db_core.access_policy import (
    AccessPolicy,
    Action,
    Decision,
    MaskStyle,
    ObjectRef,
    Permission,
    evaluate,
    filter_requires_subject,
    validate_subject,
)


class AccessDenied(Exception):
    """Raised when a policy forbids the requested access to an object.

    A driver raises this *instead of* emitting a native query, so a denied
    read never reaches the database. Fail-closed: the caller sees a loud
    refusal, not an empty or silently-narrowed result that could be mistaken
    for "no matching rows".
    """


def select_columns(decision: Decision, available_columns: Iterable[str]) -> list[str]:
    """Return the columns of ``available_columns`` that survive ``decision``'s mask.

    Pure and order-preserving: the result keeps ``available_columns``' order so
    the emitted projection is stable. Fail-closed on two axes — a denied
    decision yields ``[]`` (the caller must refuse, never emit an unmasked
    query), and any column named in the deny-list or absent from a non-empty
    allow-list is dropped. This is the single place the per-column verdict is
    computed, so SQL and non-SQL drivers mask identically.
    """
    if not decision.allowed:
        return []
    return [c for c in available_columns if decision.column_allowed(c)]


def resolve_read_scope(
    policy: AccessPolicy,
    obj: ObjectRef,
    available_columns: Sequence[str],
    action: Action = Action.READ,
    *,
    supported_masks: Iterable[MaskStyle] = (),
    supported_aggregation: Iterable[Permission] = (),
    dialect: str | None = None,
) -> tuple[Decision, list[str]]:
    """Evaluate ``policy`` for ``obj`` and return ``(decision, visible_columns)``.

    The dialect-agnostic core every driver's ``apply_access_policy`` calls
    before it composes a native fragment. It evaluates the policy, then
    materializes the surviving column list against the object's actual columns
    (``allow_columns is None`` means "all of them", which can only be resolved
    once you know what "all" is — hence ``available_columns``). The returned
    column list INCLUDES masked columns — they appear in the projection, and
    the driver reads each one's :meth:`Decision.column_mask` to render the
    transformed value.

    Fail-closed, four ways:

    - If the action is denied (permission too low for the object), raise
      :class:`AccessDenied` — do not fall through to an empty projection.
    - If the mask leaves *no* column at all, raise :class:`AccessDenied`
      too: an object the caller may "read" but whose every column is denied
      is, in practice, denied, and a zero-column projection is not a valid
      query in any dialect.
    - If the policy masks a visible column with a style NOT in
      ``supported_masks``, raise :class:`AccessDenied`, naming the column, the
      style, and (when ``dialect`` is given) the driver that cannot render it.
      The default is the empty set, so a driver that does not pass its
      supported styles refuses any masked policy rather than silently emitting
      the raw column — a dialect gains masking only by explicitly declaring
      what it can render.
    - If the object is granted :attr:`Permission.AGGREGATE` and the driver
      does not declare :attr:`Permission.AGGREGATE` in
      ``supported_aggregation``, raise :class:`AccessDenied`. Same shape, same
      reason as ``supported_masks``: the default is the empty set, so a driver
      that cannot compose an aggregating projection refuses the grant instead
      of serving the raw rows the grant exists to withhold.

    THE AGGREGATE PROMOTION
    =======================
    :func:`~datalic_db_core.access_policy.evaluate` refuses :attr:`Action.READ`
    on an aggregate-only object — that is the correct, fail-closed answer for
    any caller that has not opted into composing an aggregating projection. A
    driver that HAS declared it can compose one is asking a different question,
    so an ``Action.READ`` request against an aggregate grant is promoted here
    to :attr:`Action.AGGREGATE`, and the returned :class:`Decision` carries
    ``permission is Permission.AGGREGATE`` plus the ``min_group_size``
    threshold. The driver MUST read those two fields and emit a grouped,
    thresholded projection — exactly as it must read ``column_mask`` to render
    a mask. Ignoring either leaks the raw value.

    Returns the :class:`Decision` (so the driver can read ``row_filters``,
    each column's mask, and the aggregation threshold) and the ordered list of
    column names to project (unquoted — the driver applies its own dialect
    quoting).
    """
    grant = policy.policy_for(obj)
    if grant.permission is Permission.AGGREGATE:
        if Permission.AGGREGATE not in set(supported_aggregation):
            raise AccessDenied(
                f"the access policy grants "
                f"{obj.database}.{obj.schema or ''}.{obj.name} the "
                f"{Permission.AGGREGATE.value!r} tier, which this dialect "
                f"cannot render as an aggregating projection — refusing "
                f"rather than returning the raw rows the grant withholds "
                f"(fail closed). Grant {Permission.READ.value!r} on a "
                f"connection of this dialect, or move the object to one "
                f"whose driver declares aggregation support."
            )
        if action is Action.READ:
            # The driver declared it composes the aggregating projection, so
            # its raw-row READ request is really an aggregate read.
            action = Action.AGGREGATE

    decision = evaluate(policy, obj, action)
    if not decision.allowed:
        raise AccessDenied(decision.reason)
    visible = select_columns(decision, available_columns)
    if not visible:
        raise AccessDenied(
            f"{action.value} denied: every column of "
            f"{obj.database}.{obj.schema or ''}.{obj.name} is masked by the "
            f"access policy — no readable column survives the allow/deny lists"
        )
    supported = set(supported_masks)
    unrenderable = sorted(
        (
            (column, decision.column_mask(column).value)  # type: ignore[union-attr]
            for column in visible
            if decision.column_mask(column) is not None
            and decision.column_mask(column) not in supported
        )
    )
    if unrenderable:
        raise AccessDenied(_unrenderable_mask_message(obj, unrenderable, dialect))
    return decision, visible


def _unrenderable_mask_message(
    obj: ObjectRef, unrenderable: list[tuple[str, str]], dialect: str | None
) -> str:
    """Name the column, the style, and the driver that cannot render it.

    The old message said only "this dialect cannot render" a "style(s) [...]"
    of "a column of" the object. An author reading it in a log could not tell
    WHICH column carried the mask, and nothing pointed at the mask as the
    cause — so a published mask read as a permissions bug. Naming all three
    turns it into an instruction: change this style, on this column, or move
    the object to a dialect that renders it.
    """
    driver = f"{dialect} driver" if dialect else "driver for this dialect"
    columns = ", ".join(
        f"`{column}` with style {style!r}" for column, style in unrenderable
    )
    qualified = ".".join(
        part for part in (obj.database, obj.schema, obj.name) if part
    )
    return (
        f"the access policy masks {qualified}.{columns}, which the {driver} "
        f"cannot render — refusing the read rather than returning the raw "
        f"value (fail closed). Change the mask style in the policy, or move "
        f"the object to a connection whose dialect renders it."
    )


def resolve_subject(
    row_filters: Iterable[str], subject: str | None
) -> str | None:
    """Validate the tenant subject against the filters that need it.

    The shared gate every driver calls before binding ``:subject`` into a
    row-filter template. Fail-closed on both axes:

    - A filter carries the ``:subject`` placeholder but no subject was
      provided → :class:`AccessDenied`. Running the template unbound (or
      dropping the filter) would widen access.
    - A subject was provided but fails the strict value allow-list →
      :class:`AccessDenied`. It is never trimmed or escaped into
      acceptability.

    Returns the validated subject when at least one filter needs it, and
    ``None`` when none does (a provided-but-unused subject is ignored —
    binding happens only where a template asks for it).
    """
    needed = any(filter_requires_subject(f) for f in row_filters)
    if not needed:
        return None
    if subject is None:
        raise AccessDenied(
            "row filter is subject-templated (:subject) but no subject was "
            "provided for this request — refusing rather than running the "
            "filter unbound (fail closed)"
        )
    try:
        return validate_subject(subject)
    except ValueError as e:
        raise AccessDenied(str(e)) from e


@runtime_checkable
class SupportsAccessPolicy(Protocol):
    """Connector can fold an :class:`AccessPolicy` into its native query.

    Optional capability, gated by ``isinstance`` like the other ``Supports*``
    interfaces. A connector "implements" it structurally by defining
    ``apply_access_policy`` — typically by inheriting :class:`AccessPolicyPort`
    and overriding the method with dialect-native composition.
    """

    def apply_access_policy(
        self,
        obj: ObjectRef,
        policy: AccessPolicy,
        available_columns: Sequence[str],
        action: Action = Action.READ,
        subject: str | None = None,
    ) -> Any:
        """Return a native, policy-scoped read of ``obj``.

        The return type is dialect-native — a SQL string for the SQL family, an
        aggregation pipeline (``list[dict]``) for MongoDB, and so on — so the
        signature types it as ``Any``. The one cross-dialect guarantee: a column
        the policy denies never appears in the emitted form, and every row
        filter is AND-ed in. ``subject`` is the per-request tenant value bound
        into ``:subject`` filter templates (see :func:`resolve_subject`).
        Raises :class:`AccessDenied` when the policy forbids the read, or when
        a templated filter has no subject to bind (fail-closed).
        """
        ...


class AccessPolicyPort:
    """Default (dialect-agnostic) base for :class:`SupportsAccessPolicy`.

    A driver inherits this and overrides :meth:`apply_access_policy` with its own
    dialect-native composition. The default *raises* rather than doing nothing,
    so a driver that forgets to override it fails loudly at integration time
    instead of silently returning an unenforced query.
    """

    def apply_access_policy(
        self,
        obj: ObjectRef,
        policy: AccessPolicy,
        available_columns: Sequence[str],
        action: Action = Action.READ,
        subject: str | None = None,
    ) -> Any:
        """Raise — dialect-native enforcement belongs in the per-DB driver.

        datalic-db-core is cross-dialect and never composes a native query
        fragment. Each driver (``datalic-postgresql``,
        ``datalic-mongodb``, …) overrides this in its own repo, using
        :func:`resolve_read_scope` for the shared masking logic and its own
        quoting / query builder for the native form.
        """
        raise NotImplementedError(
            "apply_access_policy is dialect-specific — implement it in the "
            "per-DB driver (e.g. datalic-postgresql, datalic-mongodb) so the "
            "row predicate and column projection are composed in the native "
            "dialect. Use datalic_db_core.access_policy_port.resolve_read_scope "
            "for the shared, dialect-agnostic masking logic; datalic-db-core "
            "never builds a native query fragment."
        )


# Dialects whose driver deliberately does NOT enforce an access policy inside
# the native query. A dialect listed here is refused at registration by
# `enforces_access_policy` rather than allowed to run unprotected — enforcement
# is never granted by omission. Adding one is a governance decision, not a
# convenience: it takes that dialect out of the governed product.
#
# The connectors below shipped read-only (each runs its own read guard on every
# execute path) but without a native `apply_access_policy` yet, so a governed
# (policy-bearing) connection on them is refused fail-closed. Ungoverned
# read-only connections work. Removing a key from this set requires the driver
# to implement the override first — the coverage test enforces that.
ENFORCEMENT_UNSUPPORTED: frozenset[str] = frozenset({
    # Enterprise / engine SQL
    "saphana", "db2", "teradata", "vertica", "exasol", "firebird", "informix",
    "druid", "pinot", "dremio", "hive", "spark", "impala", "firebolt",
    # Managed SQL services
    "spanner", "timestream",
    # Log analytics (KQL) and event streams (ksqlDB)
    "kusto", "ksqldb",
    # (Files and lakes — files / objectstore / s3 / gcs / azureblob / iceberg /
    # delta / googlesheets — enforce through the DuckDB driver's composition
    # since 2026-11-20 and are no longer listed.)
    # Time series / metrics
    "questdb", "tdengine", "prometheus", "victoriametrics", "kdb",
    # Document / wide-column / key-value
    "cassandra", "scylladb", "cosmosdb", "couchbase", "couchdb", "ravendb",
    "firestore", "bigtable", "hbase", "aerospike", "azuretable",
    # Graph
    "neptune", "arangodb",
    # Search / vector
    "solr", "meilisearch", "typesense", "algolia", "vespa", "lancedb",
    "turbopuffer",
})


class EnforcementUnsupported(RuntimeError):
    """A dialect was asked to run governed, but its driver cannot enforce.

    Raised instead of registering the connection: a governed connection whose
    driver falls through to :meth:`AccessPolicyPort.apply_access_policy` would
    run every query unprotected, and the policy would be a comforting lie.
    """

    def __init__(self, database_type: str) -> None:
        super().__init__(
            f"the {database_type!r} driver does not implement apply_access_policy, "
            f"so an access policy cannot be enforced inside its native queries. "
            f"Refusing to register a governed {database_type!r} connection "
            f"(fail closed). Implement the override in the per-DB driver."
        )
        self.database_type = database_type


def driver_enforces_access_policy(connector_class: type) -> bool:
    """True when ``connector_class`` really implements ``apply_access_policy``.

    Resolves through the MRO, so a wire-compatible wrapper that subclasses its
    family driver (CockroachDB over PostgreSQL, MariaDB over MySQL, Valkey over
    Redis) inherits its enforcement and reports True. False means the class
    would fall through to :meth:`AccessPolicyPort.apply_access_policy`, which
    raises — i.e. it enforces nothing.
    """
    method = getattr(connector_class, "apply_access_policy", None)
    return method is not None and method is not AccessPolicyPort.apply_access_policy
