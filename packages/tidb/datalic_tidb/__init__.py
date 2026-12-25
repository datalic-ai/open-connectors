"""Datalic TiDB connector — a thin wrapper package.

TiDB speaks the MySQL wire protocol, so the driver lives in the family
package ``datalic-mysql``. This package only re-exports
:class:`TiDBConnector` and registers the ``tidb`` connector key, so TiDB is
installable on its own:

    pip install datalic-tidb

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_mysql import TiDBConnector

__all__ = ["TiDBConnector"]
