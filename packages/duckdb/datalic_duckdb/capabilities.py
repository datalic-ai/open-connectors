"""DuckDB feature capabilities."""

from dataclasses import replace

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,
    indexes=True,
    ddl=True,
    table_stats=True,
    database_stats=True,
    sample=True,
    aggregation=False,
    write=False,
)

# MotherDuck (``datalic_duckdb.motherduck``) is always read-only: the guard
# runs on every query, so DDL and writeback are not offered.
MOTHERDUCK_CAPABILITIES = replace(CAPABILITIES, ddl=False, write=False)
