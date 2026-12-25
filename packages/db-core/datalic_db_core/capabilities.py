"""
Feature capability declarations.

Each datalic-* library declares what it supports via a FeatureCapability instance.
The MCP server uses this to decide which tools to expose for a given database.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class FeatureCapability:
    """Declares what a database connector supports."""

    # Query features
    explain: bool = False
    explain_analyze: bool = False
    validate_query: bool = False

    # Schema features
    indexes: bool = False
    ddl: bool = False
    constraints: bool = False

    # Stats & monitoring
    table_stats: bool = False
    database_stats: bool = True  # Most databases support this
    slow_queries: bool = False
    running_queries: bool = False
    locks: bool = False  # enumerate held/awaited locks (Monitor Locks panel)
    kill_query: bool = False  # cancel/terminate a running session (Monitor Kill)

    # Data access
    sample: bool = True
    streaming: bool = False
    write: bool = False  # Disabled by default for safety
    paging: bool = False  # server-side result paging in execute() — by offset
    # (SQL LIMIT/OFFSET, Mongo $skip, Neo4j SKIP) or by an opaque cursor token
    # (Redis SCAN, DynamoDB LastEvaluatedKey). Drives the result grid's "Next":
    # a connection that can't page server-side shows a single page instead of a
    # Next button that would error.

    # Special capabilities
    aggregation: bool = False  # MongoDB-style pipelines
    full_text_search: bool = False  # ES, OpenSearch, PG FTS
    vector_search: bool = False  # pgvector, ES knn
    spatial: bool = False  # PostGIS, MongoDB 2dsphere
    data_structures: bool = False  # Redis: strings, hashes, lists, sets


def capabilities_for(database_type: str) -> FeatureCapability:
    """Resolve the declared capabilities for a database type.

    Resolution order, most specific first:

    1. ``CAPABILITIES`` on the registered connector class itself;
    2. ``<KEY>_CAPABILITIES`` in the connector's top-level package or its
       ``capabilities`` module, where ``KEY`` is the database type upper-cased
       with ``-`` → ``_`` (``SYNAPSE_CAPABILITIES``, ``AURORA_POSTGRES_CAPABILITIES``).
       A wire-compatible wrapper key (Synapse / Fabric on the SQL Server
       driver, MotherDuck on DuckDB, TiDB on MySQL) lives in its family
       package, so reading only the package-wide ``CAPABILITIES`` handed it
       the family's capabilities — e.g. SQL Server's slow-query panel on
       Fabric, which has no plan-cache DMVs;
    3. the package-wide ``CAPABILITIES``.

    An unknown database type, an uninstalled connector, or one that declares
    no capabilities all yield the conservative defaults — so a UI gating on
    the result hides every optional feature rather than offering one the
    connector can't serve.

    Imports are kept inside the function so this module stays side-effect-free
    at import time.
    """
    import importlib
    import logging

    from datalic_db_core.registry import ConnectorRegistry

    logger = logging.getLogger(__name__)

    connector_cls = ConnectorRegistry.get(database_type)
    if connector_cls is None:
        return FeatureCapability()

    own = getattr(connector_cls, "CAPABILITIES", None)
    if isinstance(own, FeatureCapability):
        return own

    package = connector_cls.__module__.split(".")[0]
    try:
        module = importlib.import_module(package)
    except Exception as e:  # noqa: BLE001 — a broken package declares nothing
        logger.warning(
            "[capabilities] could not import %s for %r: %s", package, database_type, e,
            exc_info=True,
        )
        return FeatureCapability()

    keyed = f"{(database_type or '').upper().replace('-', '_')}_CAPABILITIES"
    holders = [module]
    try:
        holders.append(importlib.import_module(f"{package}.capabilities"))
    except ImportError:
        pass  # the package keeps its declarations at top level only
    for holder in holders:
        caps = getattr(holder, keyed, None)
        if isinstance(caps, FeatureCapability):
            return caps

    caps = getattr(module, "CAPABILITIES", None)
    return caps if isinstance(caps, FeatureCapability) else FeatureCapability()
