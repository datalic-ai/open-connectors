"""Datalic ScyllaDB connector — a thin wrapper package.

ScyllaDB speaks CQL, the Cassandra query language and wire protocol, so the
driver lives in the family package ``datalic-cassandra``. This package only
re-exports the already implemented :class:`ScyllaDBConnector` and registers
the ``scylladb`` connector key, so ScyllaDB is installable on its own:

    pip install datalic-scylladb

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_cassandra import ScyllaDBConnector

__all__ = ["ScyllaDBConnector"]
