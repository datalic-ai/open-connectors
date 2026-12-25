"""Datalic Amazon DocumentDB connector — a thin wrapper package.

Amazon DocumentDB speaks the MongoDB wire protocol, so the driver lives in the family package ``datalic-mongodb``.
This package only re-exports the already implemented
:class:`DocumentDBConnector` and registers the ``documentdb`` connector key, so
Amazon DocumentDB is installable on its own:

    pip install datalic-documentdb

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_mongodb import DocumentDBConnector

__all__ = ["DocumentDBConnector"]
