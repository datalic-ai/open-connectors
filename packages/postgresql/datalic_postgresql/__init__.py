"""
Datalic PostgreSQL — full-featured PostgreSQL connector.


Features:
- Connection pooling (asyncpg)
- Schema discovery via information_schema
- EXPLAIN / EXPLAIN ANALYZE
- pg_stat_statements slow query analysis
- pg_stat_activity running query monitoring
- Index info and usage stats
- Table stats (size, dead tuples, vacuum times)
- Database stats (size, connections, version)
- DDL generation
"""

__version__ = "0.1.0"

from datalic_postgresql.connector import (
    AlloyDBConnector,
    AuroraPostgresConnector,
    CockroachDBConnector,
    GreenplumConnector,
    YugabyteDBConnector,
    NeonConnector,
    PostgreSQLConnector,
    SupabaseConnector,
    TimescaleDBConnector,
    parse_vector_dimension,
)
from datalic_postgresql.capabilities import (
    ALLOYDB_CAPABILITIES,
    AURORA_POSTGRES_CAPABILITIES,
    CAPABILITIES,
    GREENPLUM_CAPABILITIES,
    YUGABYTEDB_CAPABILITIES,
    COCKROACHDB_CAPABILITIES,
    NEON_CAPABILITIES,
    SUPABASE_CAPABILITIES,
    TIMESCALEDB_CAPABILITIES,
)

__all__ = [
    "PostgreSQLConnector",
    "TimescaleDBConnector",
    "CockroachDBConnector",
    "SupabaseConnector",
    "NeonConnector",
    "YugabyteDBConnector",
    "GreenplumConnector",
    "AlloyDBConnector",
    "AuroraPostgresConnector",
    "parse_vector_dimension",
    "CAPABILITIES",
    "TIMESCALEDB_CAPABILITIES",
    "COCKROACHDB_CAPABILITIES",
    "SUPABASE_CAPABILITIES",
    "NEON_CAPABILITIES",
    "YUGABYTEDB_CAPABILITIES",
    "GREENPLUM_CAPABILITIES",
    "ALLOYDB_CAPABILITIES",
    "AURORA_POSTGRES_CAPABILITIES",
]
