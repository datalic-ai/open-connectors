from datalic_db_core import FeatureCapability
CAPABILITIES = FeatureCapability(
    explain=True, indexes=True, table_stats=True, ddl=True,
    database_stats=True, slow_queries=True, running_queries=True, sample=True,
    write=False,
)
