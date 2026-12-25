"""Which dialects can render the aggregate-only permission tier.

An object granted :attr:`~datalic_db_core.Permission.AGGREGATE` is readable
only through an aggregating projection the driver composes — a ``GROUP BY``
over the whole masked projection, thresholded by ``min_group_size``. A dialect
whose driver cannot compose one refuses the grant outright (fail closed),
rather than serving the raw rows the grant exists to withhold.

That refusal happens at QUERY time, inside the customer's process, and the
author who wrote the grant is not there to see it. So the capability has to be
readable at PUBLISH time too, by a control plane that carries db-core and — by
design, so it can never open a customer database — installs no driver package.

Hence the same three-step shape as :mod:`datalic_db_core.ref_levels`:

1. **The driver is normative.** ``_SUPPORTED_AGGREGATION`` in the connector's
   own ``access_policy`` module decides what that dialect really does.
2. :data:`DECLARED_AGGREGATION_SUPPORT` mirrors it as data, for the process
   that has no drivers to ask. A test asserts the two never disagree.
3. The fallback is **no support** — the fail-closed answer. An unknown dialect
   is assumed unable to render the tier, never assumed able.

This module is pure: no I/O, no import-time side effects.
"""

from __future__ import annotations

from datalic_db_core.access_policy import Permission

# The dialects whose driver composes an aggregating projection, mirrored from
# each connector's own `_SUPPORTED_AGGREGATION`. Every other dialect declares
# `frozenset()` and refuses the tier.
#
# A connector's declaration remains normative: when its package is installed
# this table is never consulted. It exists so a control plane — which carries
# db-core but no driver, on purpose — can warn an author at publish time
# instead of leaving them to discover an opaque refusal at query time.
DECLARED_AGGREGATION_SUPPORT: frozenset[str] = frozenset({
    "postgresql",
    "mysql",
    "mariadb",      # wire-compatible with MySQL, served by the MySQL driver
    "mongodb",
    "documentdb",   # served by the MongoDB driver
    # DuckDB, and every connector built on its engine (MotherDuck and the
    # scoped file family), composes the same GROUP BY / HAVING projection.
    "duckdb",
    "motherduck",
    "files",
    "objectstore",
    "s3",
    "gcs",
    "azureblob",
    "iceberg",
    "delta",
    "googlesheets",
    # Wrappers over the PostgreSQL driver inherit its composition.
    "cockroachdb",
    "neon",
    "supabase",
    "timescaledb",
})


def aggregation_support(db_type: str) -> bool:
    """True when ``db_type``'s driver can render the aggregate-only tier.

    Resolution order, most authoritative first:

    1. ``_SUPPORTED_AGGREGATION`` on the installed connector's access-policy
       module — the dialect owns the answer.
    2. :data:`DECLARED_AGGREGATION_SUPPORT`, for a process that carries db-core
       without the driver packages.
    3. ``False`` — the fail-closed answer. Never assume a dialect can hide a
       small group.
    """
    # Lazy import so importing this module triggers no entry-point discovery.
    from datalic_db_core.registry import ConnectorRegistry

    connector_cls = ConnectorRegistry.get(db_type)
    if connector_cls is None:
        return db_type in DECLARED_AGGREGATION_SUPPORT

    declared = _connector_aggregation_support(connector_cls)
    if declared is None:
        return db_type in DECLARED_AGGREGATION_SUPPORT
    return Permission.AGGREGATE in declared


def _connector_aggregation_support(connector_cls: type) -> frozenset | None:
    """Read ``_SUPPORTED_AGGREGATION`` off the module that defines the mixin.

    The constant is module-level, not a class attribute, because it is passed
    straight to ``resolve_read_scope`` inside ``apply_access_policy``. Walking
    the MRO finds it for a wire-compatible wrapper too (CockroachDB over
    PostgreSQL), which inherits its family's composition and therefore its
    capability.

    Returns ``None`` when no class in the MRO comes from a module declaring the
    constant, so the caller falls back to the declared table rather than
    reading silence as "unsupported" for a driver that simply lives elsewhere.
    """
    import sys

    for klass in connector_cls.__mro__:
        module = sys.modules.get(klass.__module__)
        declared = getattr(module, "_SUPPORTED_AGGREGATION", None)
        if declared is not None:
            return frozenset(declared)
        # A connector class usually lives in `connector.py` and mixes in the
        # policy code from `access_policy.py` beside it; look there too.
        policy_module = sys.modules.get(
            klass.__module__.rsplit(".", 1)[0] + ".access_policy"
        )
        declared = getattr(policy_module, "_SUPPORTED_AGGREGATION", None)
        if declared is not None:
            return frozenset(declared)
    return None


__all__ = ["DECLARED_AGGREGATION_SUPPORT", "aggregation_support"]
