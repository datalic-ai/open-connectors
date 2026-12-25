"""Vertica feature capabilities."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,
    indexes=True,  # projections — Vertica has no indexes
    constraints=True,
    table_stats=True,
    database_stats=True,
    slow_queries=True,
    running_queries=True,
    sample=True,
    paging=True,
    write=False,
)
