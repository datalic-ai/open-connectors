"""Google Sheets feature capabilities."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,
    table_stats=True,
    database_stats=True,
    sample=True,
    paging=True,
    write=False,
)
