"""Datalic SingleStore connector — a thin wrapper package.

SingleStore speaks the MySQL wire protocol, so the driver lives in the family
package ``datalic-mysql``. This package only re-exports
:class:`SingleStoreConnector` and registers the ``singlestore`` connector key, so SingleStore is
installable on its own:

    pip install datalic-singlestore

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_mysql import SingleStoreConnector

__all__ = ["SingleStoreConnector"]
