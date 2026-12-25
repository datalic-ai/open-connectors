"""Hive / Spark SQL feature capabilities (shared by the hive and spark keys)."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,
    table_stats=True,
    database_stats=True,
    sample=True,
    paging=True,
    write=False,
)
