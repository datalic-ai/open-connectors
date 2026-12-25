"""
Datalic BigQuery — full-featured Google BigQuery connector.

Features:
- ThreadPoolExecutor-wrapped sync Google Cloud client
- Schema discovery via INFORMATION_SCHEMA
- Cost estimation via dry_run
- Table stats via client.get_table()
- Job listing and monitoring
"""

__version__ = "0.1.0"

from datalic_bigquery.connector import BigQueryConnector
from datalic_bigquery.capabilities import CAPABILITIES

__all__ = ["BigQueryConnector", "CAPABILITIES"]
