"""QuestDB feature capabilities."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,
    table_stats=True,
    database_stats=True,
    sample=True,
    paging=True,  # offset paging via the /exec ``limit=lo,hi`` parameter
    aggregation=True,
    write=False,  # read-only connector
)
