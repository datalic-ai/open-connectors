"""Datalic Apache Hive / Spark SQL — read-only HiveServer2 family connector.

One package, three keys: ``hive`` (registered here), ``spark`` (the Spark
Thrift Server speaks the same HiveServer2 protocol) and ``impala`` (Impala's
HiveServer2 port); the last two keys are registered by the thin
``datalic-spark`` and ``datalic-impala`` wrapper packages.
"""

__version__ = "0.1.0"

from datalic_hive.capabilities import CAPABILITIES
from datalic_hive.connector import HiveConnector, HiveQueryError, ImpalaConnector, SparkConnector

__all__ = ["CAPABILITIES", "HiveConnector", "HiveQueryError", "ImpalaConnector", "SparkConnector"]
