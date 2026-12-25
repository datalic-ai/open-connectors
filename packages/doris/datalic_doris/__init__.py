"""Datalic Apache Doris connector — a thin wrapper package.

Apache Doris speaks the MySQL wire protocol, so the driver lives in the family
package ``datalic-mysql``. This package only re-exports
:class:`DorisConnector` and registers the ``doris`` connector key, so Apache Doris is
installable on its own:

    pip install datalic-doris

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_mysql import DorisConnector

__all__ = ["DorisConnector"]
