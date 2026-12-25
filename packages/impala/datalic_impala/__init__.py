"""Datalic Apache Impala connector — a thin wrapper package.

Impala's HiveServer2 port (21050) speaks the same protocol as Apache Hive, so
the driver lives in the family package ``datalic-hive``. This package only
re-exports the already implemented :class:`ImpalaConnector` and registers the
``impala`` connector key, so Impala is installable on its own:

    pip install datalic-impala

Never add driver logic here — one shared driver means no behavior drift
between the HiveServer2-family engines.
"""

from datalic_hive import ImpalaConnector

__all__ = ["ImpalaConnector"]
