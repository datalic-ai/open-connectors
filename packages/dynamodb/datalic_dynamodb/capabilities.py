from datalic_db_core import FeatureCapability
CAPABILITIES = FeatureCapability(
    table_stats=True, database_stats=True, indexes=True, sample=True,
    paging=True,  # LastEvaluatedKey/NextToken cursor paging in execute()
    write=False,
)
