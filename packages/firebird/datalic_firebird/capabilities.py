"""Firebird feature capabilities."""

from datalic_db_core import FeatureCapability

# Slow queries are off: Firebird keeps no statement history (only the trace
# API, which needs a separate service session and server-side config).
CAPABILITIES = FeatureCapability(
    explain=True,
    indexes=True,
    constraints=True,
    table_stats=True,
    database_stats=True,
    slow_queries=False,
    running_queries=True,
    sample=True,
    paging=True,
    write=False,
)
