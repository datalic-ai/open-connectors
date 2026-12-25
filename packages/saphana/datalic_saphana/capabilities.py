"""SAP HANA feature capabilities."""

from datalic_db_core import FeatureCapability

# EXPLAIN is off on purpose: EXPLAIN PLAN writes rows into EXPLAIN_PLAN_TABLE.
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
