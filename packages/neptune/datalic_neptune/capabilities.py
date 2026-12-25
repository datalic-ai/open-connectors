"""Neptune feature capabilities (read-only connector)."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    table_stats=True,
    database_stats=True,
    sample=True,
    paging=True,  # ORDER BY / SKIP (openCypher) and order().range() (Gremlin)
    aggregation=True,
    write=False,
)
