"""Couchbase feature capabilities."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,
    indexes=True,
    table_stats=True,
    database_stats=True,
    sample=True,
    paging=True,  # LIMIT/OFFSET applied around the statement in execute()
    aggregation=True,
    write=False,  # read-only connector
)
