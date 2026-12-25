from datalic_db_core import FeatureCapability
CAPABILITIES = FeatureCapability(
    explain=True, indexes=True, table_stats=True, ddl=True,
    database_stats=True, sample=True, validate_query=True,
    write=False,
)
