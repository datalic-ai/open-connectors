"""Vespa feature capabilities."""

from datalic_db_core import FeatureCapability

# full_text_search: weakAnd / userQuery ranking; aggregation: YQL grouping;
# vector_search: nearestNeighbor over tensor fields; paging: offset / hits.
# Read-only: no /document/v1, no deploys.
CAPABILITIES = FeatureCapability(
    sample=True,
    aggregation=True,
    full_text_search=True,
    vector_search=True,
    paging=True,
    database_stats=True,
)
