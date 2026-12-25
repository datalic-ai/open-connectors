"""Datalic Aurora PostgreSQL connector — a thin wrapper package.

Aurora PostgreSQL speaks the PostgreSQL wire protocol, so the driver lives in the family package ``datalic-postgresql``.
This package only re-exports the already implemented
:class:`AuroraPostgresConnector` and registers the ``aurora-postgres`` connector key, so
Aurora PostgreSQL is installable on its own:

    pip install datalic-aurora-postgres

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_postgresql import AuroraPostgresConnector

__all__ = ["AuroraPostgresConnector"]
