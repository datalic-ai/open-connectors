"""Datalic StarRocks connector — a thin wrapper package.

StarRocks speaks the MySQL wire protocol, so the driver lives in the family
package ``datalic-mysql``. This package only re-exports
:class:`StarRocksConnector` and registers the ``starrocks`` connector key, so StarRocks is
installable on its own:

    pip install datalic-starrocks

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_mysql import StarRocksConnector

__all__ = ["StarRocksConnector"]
