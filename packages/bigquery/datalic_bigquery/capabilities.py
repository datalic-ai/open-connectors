"""BigQuery feature capabilities."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    table_stats=True,
    database_stats=True,
    sample=True,
    validate_query=True,
    write=False,
)
