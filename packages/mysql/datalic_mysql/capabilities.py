"""MySQL feature capabilities.

The ``mariadb`` connector key reuses this same CAPABILITIES object — no
flag differs. In particular ``explain_analyze`` stays True for MariaDB:
the server has no ``EXPLAIN ANALYZE`` statement, but the connector
delivers the same runtime-stats capability through MariaDB's own
``ANALYZE FORMAT=JSON`` (flavor-gated in ``connector.compose_explain_sql``).
"""

from dataclasses import replace

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,
    explain_analyze=True,
    validate_query=True,
    indexes=True,
    ddl=True,
    table_stats=True,
    database_stats=True,
    slow_queries=True,
    running_queries=True,
    sample=True,
    write=False,
)


# ---------------------------------------------------------------------------
# MySQL-wire engines. Each flag that is off here is mirrored by the matching
# method being set to None on the engine's connector class, so the capability
# gate and the isinstance(conn, Supports…) gate always agree.
# ---------------------------------------------------------------------------

# TiDB: no performance_schema statement digests.
TIDB_CAPABILITIES = replace(CAPABILITIES, slow_queries=False)

# SingleStore: no performance_schema digests; no EXPLAIN ANALYZE statement.
SINGLESTORE_CAPABILITIES = replace(
    CAPABILITIES, slow_queries=False, explain_analyze=False,
)

# PlanetScale: performance_schema is not exposed to tenants.
PLANETSCALE_CAPABILITIES = replace(CAPABILITIES, slow_queries=False)

# StarRocks: no performance_schema digests, no PROCESSLIST table.
STARROCKS_CAPABILITIES = replace(
    CAPABILITIES, slow_queries=False, running_queries=False,
)

# Doris: no performance_schema digests, no PROCESSLIST table, no EXPLAIN ANALYZE.
DORIS_CAPABILITIES = replace(
    CAPABILITIES, slow_queries=False, running_queries=False, explain_analyze=False,
)

# Aurora MySQL: MySQL 8 at the catalog level.
AURORA_MYSQL_CAPABILITIES = CAPABILITIES
