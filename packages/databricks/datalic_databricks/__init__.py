"""Datalic Databricks — Unity Catalog-aware SQL connector."""
__version__ = "0.1.0"
from datalic_databricks.connector import DatabricksConnector
from datalic_databricks.capabilities import CAPABILITIES
__all__ = ["DatabricksConnector", "CAPABILITIES"]
