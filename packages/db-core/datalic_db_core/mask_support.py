"""Which mask styles each dialect's driver can actually render.

A masked column stays queryable — it appears in the projection — but only its
transformed value ever leaves the driver. Rendering that transformation is
dialect work: ``sha256`` on Postgres, ``SHA2`` on MySQL, ``HASHBYTES`` on SQL
Server, ``$substrCP`` in a Mongo pipeline. A driver that cannot render a style
refuses the whole read rather than emitting the raw column (fail closed).

That refusal happens at QUERY time, inside the customer's process, and the
author who published the mask is not there to see it. So the capability has to
be readable at PUBLISH time too, by a control plane that carries db-core and —
by design, so it can never open a customer database — installs no driver.

Hence the same three-step shape as :mod:`datalic_db_core.ref_levels` and
:mod:`datalic_db_core.aggregation_support`:

1. **The driver is normative.** ``_SUPPORTED_MASKS`` in the connector's own
   ``access_policy`` module decides what that dialect really renders.
2. :data:`DECLARED_MASK_SUPPORT` mirrors it as data, for the process that has
   no drivers to ask. A test asserts the two never disagree.
3. The fallback is **the empty set** — the fail-closed answer. An unknown
   dialect is assumed to render nothing, never assumed to render everything.

This module is pure: no I/O, no import-time side effects.
"""

from __future__ import annotations

from datalic_db_core.access_policy import MaskStyle

# Every mask style, for the dialects that render all four.
_ALL = frozenset(MaskStyle)

# What each dialect's driver declares, mirrored from its own `_SUPPORTED_MASKS`.
#
# The connector remains normative: when its package is installed this table is
# never consulted. It exists because a CONTROL-PLANE process carries db-core
# WITHOUT any driver package, and still has to tell an author that the mask
# they just published cannot be rendered on the dialect they published it for.
#
# A dialect absent from this table renders nothing. That is deliberate: silence
# is the fail-closed answer, and it is what kept masking a Postgres-and-Mongo-
# only feature while every other dialect refused the whole read without ever
# saying a mask had caused it.
DECLARED_MASK_SUPPORT: dict[str, frozenset[MaskStyle]] = {
    # ── SQL family, all four styles ────────────────────────────────────
    "postgresql": _ALL,
    "cockroachdb": _ALL,   # wire-compatible with PostgreSQL, same driver
    "neon": _ALL,
    "supabase": _ALL,
    "timescaledb": _ALL,
    "duckdb": _ALL,
    # Served by the DuckDB driver's composition (same engine, same SQL).
    "motherduck": _ALL,
    "files": _ALL,
    "objectstore": _ALL,
    "s3": _ALL,
    "gcs": _ALL,
    "azureblob": _ALL,
    "iceberg": _ALL,
    "delta": _ALL,
    "googlesheets": _ALL,
    "mysql": _ALL,
    "mariadb": _ALL,       # served by the MySQL driver
    "sqlserver": _ALL,
    "oracle": _ALL,
    "snowflake": _ALL,
    "bigquery": _ALL,
    "redshift": _ALL,
    "clickhouse": _ALL,
    "trino": _ALL,
    "athena": _ALL,        # Trino/Presto SQL
    "databricks": _ALL,
    # ── SQL family, no cryptographic hash function ─────────────────────
    # SQLite ships no `sha256` (verified: `SELECT sha256('x')` → "no such
    # function"). The hash extension is optional and absent from the stdlib
    # build every deployment uses, so declaring HASH would emit SQL that fails.
    "sqlite": frozenset({MaskStyle.REDACT, MaskStyle.NULL, MaskStyle.LAST4}),
    # ── Document store ─────────────────────────────────────────────────
    # MongoDB's aggregation language has no cryptographic hash operator, so a
    # deterministic HASH mask cannot be rendered in a pipeline.
    "mongodb": frozenset({MaskStyle.REDACT, MaskStyle.NULL, MaskStyle.LAST4}),
    "documentdb": frozenset({MaskStyle.REDACT, MaskStyle.NULL, MaskStyle.LAST4}),
    # ── Key/value, search, graph, vector, timeseries ───────────────────
    # Every store below composes a scope descriptor, a document filter, or a
    # vector search — not a projection it can transform a value inside. Each
    # declares the empty set on its own driver; the absence here mirrors that.
}


def mask_support(db_type: str) -> frozenset[MaskStyle]:
    """Return the mask styles ``db_type``'s driver can render.

    Resolution order, most authoritative first:

    1. ``_SUPPORTED_MASKS`` on the installed connector's access-policy module —
       the dialect owns the answer.
    2. :data:`DECLARED_MASK_SUPPORT`, for a process that carries db-core
       without the driver packages.
    3. The empty set — the fail-closed answer. Never assume a dialect can hide
       a value.
    """
    # Lazy import so importing this module triggers no entry-point discovery.
    from datalic_db_core.registry import ConnectorRegistry

    connector_cls = ConnectorRegistry.get(db_type)
    if connector_cls is None:
        return DECLARED_MASK_SUPPORT.get(db_type, frozenset())

    declared = _connector_mask_support(connector_cls)
    if declared is None:
        return DECLARED_MASK_SUPPORT.get(db_type, frozenset())
    return declared


def unsupported_mask_styles(
    db_type: str, styles: frozenset[MaskStyle]
) -> list[MaskStyle]:
    """The subset of ``styles`` that ``db_type`` cannot render, sorted.

    What a control plane calls at publish time, so an author learns which style
    to change while they can still change it — instead of meeting an opaque
    refusal at query time, inside a process they cannot see.
    """
    supported = mask_support(db_type)
    return sorted(styles - supported, key=lambda s: s.value)


def _connector_mask_support(connector_cls: type) -> frozenset | None:
    """Read ``_SUPPORTED_MASKS`` off the module that defines the mixin.

    The constant is module-level, not a class attribute, because it is passed
    straight to ``resolve_read_scope`` inside ``apply_access_policy``. Walking
    the MRO finds it for a wire-compatible wrapper too (CockroachDB over
    PostgreSQL), which inherits its family's composition and its capability.

    Returns ``None`` when no class in the MRO comes from a module declaring the
    constant, so the caller falls back to the declared table rather than reading
    silence as "renders nothing" for a driver whose constant lives elsewhere.
    """
    import sys

    for klass in connector_cls.__mro__:
        module = sys.modules.get(klass.__module__)
        declared = getattr(module, "_SUPPORTED_MASKS", None)
        if declared is not None:
            return frozenset(declared)
        # A connector class usually lives in `connector.py` and mixes in the
        # policy code from `access_policy.py` beside it; look there too.
        policy_module = sys.modules.get(
            klass.__module__.rsplit(".", 1)[0] + ".access_policy"
        )
        declared = getattr(policy_module, "_SUPPORTED_MASKS", None)
        if declared is not None:
            return frozenset(declared)
    return None


__all__ = [
    "DECLARED_MASK_SUPPORT",
    "mask_support",
    "unsupported_mask_styles",
]
