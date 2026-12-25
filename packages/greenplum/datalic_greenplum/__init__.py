"""Datalic Greenplum connector — a thin wrapper package.

Greenplum speaks the PostgreSQL wire protocol, so the driver lives in the family package ``datalic-postgresql``.
This package only re-exports the already implemented
:class:`GreenplumConnector` and registers the ``greenplum`` connector key, so
Greenplum is installable on its own:

    pip install datalic-greenplum

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_postgresql import GreenplumConnector

__all__ = ["GreenplumConnector"]
