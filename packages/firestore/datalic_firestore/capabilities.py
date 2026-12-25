"""Firestore feature capabilities (read-only connector)."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=False,
    indexes=False,
    table_stats=True,
    database_stats=True,
    running_queries=False,
    sample=True,
    paging=True,  # offset paging in execute()
    aggregation=True,  # server-side count / sum / avg
    write=False,
)
