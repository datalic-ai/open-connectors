"""Db2 feature capabilities."""

from datalic_db_core import FeatureCapability

# EXPLAIN is off on purpose: Db2's EXPLAIN writes rows into the explain
# tables, which a read-only connection must not do.
CAPABILITIES = FeatureCapability(
    explain=False,
    indexes=True,
    constraints=True,
    table_stats=True,
    database_stats=True,
    slow_queries=True,
    running_queries=True,
    sample=True,
    paging=True,
    write=False,
)
