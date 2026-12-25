"""SQL Server feature capabilities."""

from dataclasses import replace

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,
    indexes=True,
    table_stats=True,
    database_stats=True,
    ddl=True,
    slow_queries=True,
    running_queries=True,
    sample=True,
    write=False,
)

# Azure Synapse SQL / Microsoft Fabric ride this driver (``datalic_sqlserver.azure``)
# but the services lack what SQL Server's monitoring and writeback use: no
# plan-cache DMVs (slow queries), and the keys are offered read-only. Fabric
# warehouses have no user indexes and no sys.dm_pdw_exec_requests.
SYNAPSE_CAPABILITIES = replace(CAPABILITIES, slow_queries=False, ddl=False, write=False)
FABRIC_CAPABILITIES = replace(
    CAPABILITIES, slow_queries=False, running_queries=False, indexes=False,
    ddl=False, write=False,
)
