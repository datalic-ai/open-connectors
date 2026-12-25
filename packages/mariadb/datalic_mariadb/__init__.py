"""Datalic MariaDB connector — a thin wrapper package.

MariaDB speaks the MySQL wire protocol, so the driver lives in the family package ``datalic-mysql``.
This package only re-exports the already implemented
:class:`MariaDBConnector` and registers the ``mariadb`` connector key, so
MariaDB is installable on its own:

    pip install datalic-mariadb

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_mysql import MariaDBConnector

__all__ = ["MariaDBConnector"]
