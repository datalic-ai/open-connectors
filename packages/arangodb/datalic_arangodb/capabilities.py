"""ArangoDB feature capabilities (read-only connector)."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,
    indexes=True,
    table_stats=True,
    database_stats=True,
    sample=True,
    paging=True,  # ORDER BY / offset composed natively in execute()
    aggregation=True,  # COLLECT / AGGREGATE
    write=False,
)
