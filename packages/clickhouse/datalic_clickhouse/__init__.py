"""
Datalic ClickHouse — analytics database connector.


"""
__version__ = "0.1.0"
from datalic_clickhouse.connector import ClickHouseConnector
from datalic_clickhouse.capabilities import CAPABILITIES
__all__ = ["ClickHouseConnector", "CAPABILITIES"]
