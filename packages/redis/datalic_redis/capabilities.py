"""Redis feature capabilities."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    sample=False,  # Redis is command-based, not table-based
    database_stats=True,
    data_structures=True,
    full_text_search=True,  # RediSearch
    paging=True,  # SCAN cursor paging in execute() (other commands are single-page)
)
