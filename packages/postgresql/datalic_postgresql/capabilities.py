"""PostgreSQL-family feature capabilities.

One export per connector key served by this repo. Flavors that are fully
catalog-compatible with plain Postgres reuse ``CAPABILITIES``; flavors
whose server lacks a Postgres catalog feature get their own instance with
the flag off — the matching method is also absent on the connector class,
so both the capability gate and the ``isinstance`` protocol gate agree.
"""

from dataclasses import replace

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,
    explain_analyze=True,
    validate_query=True,
    indexes=True,
    ddl=True,
    constraints=True,
    table_stats=True,
    database_stats=True,
    slow_queries=True,
    running_queries=True,
    locks=True,
    kill_query=True,
    sample=True,
    streaming=True,
    write=True,
    full_text_search=True,
    # pgvector. Capabilities are static per package, but the extension is a
    # per-connection reality — so True means "may support", and the actual
    # gate is runtime: connect() detects the extension and only then does
    # isinstance(conn, SupportsVectorSearch) pass. A plain-Postgres
    # connection never exposes vector_search despite this flag.
    vector_search=True,
)

# TimescaleDB, Supabase and Neon are plain Postgres at the catalog level —
# every feature above works identically, so they share CAPABILITIES.
TIMESCALEDB_CAPABILITIES = CAPABILITIES
SUPABASE_CAPABILITIES = CAPABILITIES
NEON_CAPABILITIES = CAPABILITIES

COCKROACHDB_CAPABILITIES = replace(
    CAPABILITIES,
    # No pg_stat_statements on CockroachDB — slow-query listing is off and
    # CockroachDBConnector.get_slow_queries is absent.
    slow_queries=False,
    # pg_locks is an always-empty compatibility stub on CockroachDB — lock
    # listing is off and CockroachDBConnector.get_locks is absent.
    locks=False,
    # pg_stat_user_tables / pg_total_relation_size are missing on
    # CockroachDB — table stats are off and get_table_stats is absent.
    table_stats=False,
)

# YugabyteDB keeps the whole Postgres catalog surface; table stats are
# reported without sizes (DocDB storage), so the flag stays on.
YUGABYTEDB_CAPABILITIES = CAPABILITIES

GREENPLUM_CAPABILITIES = replace(
    CAPABILITIES,
    # No pg_stat_statements on Greenplum — slow-query listing is off and
    # GreenplumConnector.get_slow_queries is absent.
    slow_queries=False,
)

# AlloyDB and Aurora PostgreSQL are Postgres at the catalog level.
ALLOYDB_CAPABILITIES = CAPABILITIES
AURORA_POSTGRES_CAPABILITIES = CAPABILITIES
