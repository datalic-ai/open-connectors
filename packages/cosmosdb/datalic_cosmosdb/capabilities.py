"""Cosmos DB feature capabilities (read-only connector)."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=False,
    indexes=False,
    table_stats=True,
    database_stats=True,
    running_queries=False,
    sample=True,
    paging=True,  # OFFSET/LIMIT paging in execute()
    aggregation=True,  # COUNT/SUM/AVG/MIN/MAX + GROUP BY in Cosmos SQL
    write=False,
)
