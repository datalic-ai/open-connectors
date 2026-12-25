"""
Datalic Athena — Amazon Athena connector on the native AWS API.

Submits queries with StartQueryExecution, polls GetQueryExecution, and
reads staged results with GetQueryResults. SQL dialect is Presto/Trino
(Athena engine v3); schema metadata comes from the Glue Data Catalog.
"""

__version__ = "0.1.0"

from datalic_athena.connector import AthenaConnector
from datalic_athena.capabilities import CAPABILITIES

__all__ = ["AthenaConnector", "CAPABILITIES"]
