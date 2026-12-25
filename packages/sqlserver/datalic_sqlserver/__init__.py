"""
Datalic SQL Server — full-featured SQL Server connector.

Features:
- Async ODBC via aioodbc
- Schema discovery via INFORMATION_SCHEMA
- EXPLAIN via SET SHOWPLAN_TEXT
- DMV-based slow and running query monitoring
- Index info from sys.indexes
- Table stats from sys.dm_db_partition_stats
- DDL reconstruction
"""

__version__ = "0.1.0"

from datalic_sqlserver.connector import SQLServerConnector
from datalic_sqlserver.capabilities import CAPABILITIES
# Wire-compatible Azure keys (thin subclasses; wrapper packages
# datalic-synapse / datalic-fabric own their entry points).
from datalic_sqlserver.azure import FabricConnector, SynapseConnector

__all__ = ["SQLServerConnector", "CAPABILITIES", "SynapseConnector", "FabricConnector"]
