"""
Datalic Snowflake — full-featured Snowflake connector.

Features:
- ThreadPoolExecutor-wrapped sync driver
- Schema discovery via information_schema
- EXPLAIN USING TABULAR
- Warehouse info and monitoring
- Table stats via SHOW TABLES
- DDL via GET_DDL
"""

__version__ = "0.1.0"

from datalic_snowflake.connector import SnowflakeConnector
from datalic_snowflake.capabilities import CAPABILITIES

__all__ = ["SnowflakeConnector", "CAPABILITIES"]
