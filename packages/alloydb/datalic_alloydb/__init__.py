"""Datalic AlloyDB connector — a thin wrapper package.

AlloyDB for PostgreSQL speaks the PostgreSQL wire protocol, so the driver lives in the family package ``datalic-postgresql``.
This package only re-exports the already implemented
:class:`AlloyDBConnector` and registers the ``alloydb`` connector key, so
AlloyDB is installable on its own:

    pip install datalic-alloydb

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_postgresql import AlloyDBConnector

__all__ = ["AlloyDBConnector"]
