"""RavenDB feature capabilities."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    table_stats=True,  # per-collection document counts
    database_stats=True,
    sample=True,
    paging=True,  # RQL limit/offset composed by the connector
    aggregation=True,  # RQL group by with count()/sum()
    full_text_search=True,  # RQL search()
    write=False,  # read-only connector
)
