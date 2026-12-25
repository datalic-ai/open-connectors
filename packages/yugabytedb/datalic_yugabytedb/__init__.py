"""Datalic YugabyteDB connector — a thin wrapper package.

YugabyteDB's YSQL API speaks the PostgreSQL wire protocol, so the driver lives in the family package ``datalic-postgresql``.
This package only re-exports the already implemented
:class:`YugabyteDBConnector` and registers the ``yugabytedb`` connector key, so
YugabyteDB is installable on its own:

    pip install datalic-yugabytedb

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_postgresql import YugabyteDBConnector

__all__ = ["YugabyteDBConnector"]
