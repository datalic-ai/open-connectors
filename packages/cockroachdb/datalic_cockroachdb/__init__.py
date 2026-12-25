"""Datalic CockroachDB connector — a thin wrapper package.

CockroachDB speaks the PostgreSQL wire protocol, so the driver lives in the family package ``datalic-postgresql``.
This package only re-exports the already implemented
:class:`CockroachDBConnector` and registers the ``cockroachdb`` connector key, so
CockroachDB is installable on its own:

    pip install datalic-cockroachdb

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_postgresql import CockroachDBConnector

__all__ = ["CockroachDBConnector"]
