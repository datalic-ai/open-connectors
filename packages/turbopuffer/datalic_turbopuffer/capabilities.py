"""turbopuffer feature capabilities."""

from datalic_db_core import FeatureCapability

# vector_search: ANN over the namespace's vector; full_text_search: BM25 rank_by;
# aggregation: aggregate_by (Count / Sum) with group_by. Read-only.
CAPABILITIES = FeatureCapability(
    sample=True,
    aggregation=True,
    full_text_search=True,
    vector_search=True,
    database_stats=True,
    table_stats=True,
)
