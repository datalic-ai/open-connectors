"""Datalic Neon connector — a thin wrapper package.

Neon is serverless PostgreSQL, so the driver lives in the family package ``datalic-postgresql``.
This package only re-exports the already implemented
:class:`NeonConnector` and registers the ``neon`` connector key, so
Neon is installable on its own:

    pip install datalic-neon

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_postgresql import NeonConnector

__all__ = ["NeonConnector"]
