"""Snowflake feature capabilities."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,
    indexes=True,
    table_stats=True,
    database_stats=True,
    ddl=True,
    sample=True,
    write=False,
)
