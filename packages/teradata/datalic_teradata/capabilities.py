"""Teradata feature capabilities."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,
    indexes=True,
    constraints=True,
    ddl=True,
    table_stats=True,
    database_stats=True,
    slow_queries=True,
    running_queries=True,
    sample=True,
    paging=True,
    write=False,
)
