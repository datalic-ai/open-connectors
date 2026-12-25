"""Trino feature capabilities."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,
    table_stats=True,
    sample=True,
    write=False,
)
