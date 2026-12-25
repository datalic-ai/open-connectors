"""
Datalic MySQL — full-featured MySQL / MariaDB connector, and the shared
driver for the MySQL-wire engines (TiDB, SingleStore, PlanetScale,
StarRocks, Apache Doris, Aurora MySQL).


"""

__version__ = "0.1.0"

from datalic_mysql.connector import (
    AuroraMySQLConnector,
    DorisConnector,
    MariaDBConnector,
    MySQLConnector,
    PlanetScaleConnector,
    SingleStoreConnector,
    StarRocksConnector,
    TiDBConnector,
)
from datalic_mysql.capabilities import (
    AURORA_MYSQL_CAPABILITIES,
    CAPABILITIES,
    DORIS_CAPABILITIES,
    PLANETSCALE_CAPABILITIES,
    SINGLESTORE_CAPABILITIES,
    STARROCKS_CAPABILITIES,
    TIDB_CAPABILITIES,
)

__all__ = [
    "MySQLConnector",
    "MariaDBConnector",
    "TiDBConnector",
    "SingleStoreConnector",
    "PlanetScaleConnector",
    "StarRocksConnector",
    "DorisConnector",
    "AuroraMySQLConnector",
    "CAPABILITIES",
    "TIDB_CAPABILITIES",
    "SINGLESTORE_CAPABILITIES",
    "PLANETSCALE_CAPABILITIES",
    "STARROCKS_CAPABILITIES",
    "DORIS_CAPABILITIES",
    "AURORA_MYSQL_CAPABILITIES",
]
