"""Datalic Apache Spark SQL connector — a thin wrapper package.

The Spark Thrift Server speaks the HiveServer2 protocol, so the driver lives
in the family package ``datalic-hive``. This package only re-exports the
already implemented :class:`SparkConnector` (which also offers the optional
Spark Connect transport) and registers the ``spark`` connector key, so Spark
is installable on its own:

    pip install datalic-spark            # Spark Thrift Server
    pip install 'datalic-spark[connect]' # + Spark Connect (pyspark)

Never add driver logic here — one shared driver means no behavior drift
between the HiveServer2-family engines.
"""

from datalic_hive import SparkConnector

__all__ = ["SparkConnector"]
