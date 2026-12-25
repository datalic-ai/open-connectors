"""Datalic Amazon Aurora MySQL connector — a thin wrapper package.

Amazon Aurora MySQL speaks the MySQL wire protocol, so the driver lives in the family
package ``datalic-mysql``. This package only re-exports
:class:`AuroraMySQLConnector` and registers the ``aurora-mysql`` connector key, so Amazon Aurora MySQL is
installable on its own:

    pip install datalic-aurora-mysql

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_mysql import AuroraMySQLConnector

__all__ = ["AuroraMySQLConnector"]
