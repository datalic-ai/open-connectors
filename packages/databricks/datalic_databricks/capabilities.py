from datalic_db_core import FeatureCapability
CAPABILITIES = FeatureCapability(
    explain=True, table_stats=True, ddl=True, database_stats=True, sample=True,
    write=False,
)
