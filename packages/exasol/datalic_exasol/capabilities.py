"""Exasol feature capabilities."""

from datalic_db_core import FeatureCapability

# No EXPLAIN (Exasol profiles executed statements instead of planning them)
# and no index listing (Exasol creates and drops its indexes itself).
CAPABILITIES = FeatureCapability(
    explain=False,
    indexes=False,
    constraints=True,
    table_stats=True,
    database_stats=True,
    slow_queries=True,
    running_queries=True,
    sample=True,
    paging=True,
    write=False,
)
