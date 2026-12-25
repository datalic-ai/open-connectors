"""Datalic Apache Iceberg — read-only DuckDB SQL over catalog tables.

Connection key ``iceberg``. pyiceberg resolves the catalog (REST, Glue,
Hive, SQL); DuckDB's ``iceberg`` extension scans each table's current
metadata, sandboxed to the tables' own locations.
"""

__version__ = "0.1.0"

from datalic_iceberg.capabilities import CAPABILITIES
from datalic_iceberg.connector import IcebergConnector

__all__ = ["CAPABILITIES", "IcebergConnector"]
