"""SQLite feature capabilities."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,
    indexes=True,
    ddl=True,
    table_stats=True,
    database_stats=True,
    sample=True,
    write=False,
)
