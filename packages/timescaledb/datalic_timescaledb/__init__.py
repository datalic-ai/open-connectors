"""Datalic TimescaleDB connector — a thin wrapper package.

TimescaleDB is PostgreSQL plus the timescaledb extension, so the driver lives in the family package ``datalic-postgresql``.
This package only re-exports the already implemented
:class:`TimescaleDBConnector` and registers the ``timescaledb`` connector key, so
TimescaleDB is installable on its own:

    pip install datalic-timescaledb

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_postgresql import TimescaleDBConnector

__all__ = ["TimescaleDBConnector"]
