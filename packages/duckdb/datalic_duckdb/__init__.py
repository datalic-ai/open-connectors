"""Datalic DuckDB — embedded-analytics connector.

Used for uploaded-file data sources (each upload becomes a table in the
configured DuckDB), and for any local-SQL workflow that needs
columnar/analytic performance without a database server.
"""

__version__ = "0.1.0"

from datalic_duckdb.connector import DuckDBConnector
from datalic_duckdb.capabilities import CAPABILITIES
# Wire-compatible MotherDuck key (thin subclass; wrapper package
# datalic-motherduck owns its entry point).
from datalic_duckdb.motherduck import MotherDuckConnector
from datalic_duckdb.ingest import (
    ensure_schema,
    drop_table,
    describe_table,
    ingest_csv,
    ingest_parquet,
)

__all__ = [
    "DuckDBConnector",
    "MotherDuckConnector",
    "CAPABILITIES",
    "ensure_schema",
    "drop_table",
    "describe_table",
    "ingest_csv",
    "ingest_parquet",
]
