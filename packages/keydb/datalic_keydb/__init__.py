"""Datalic KeyDB connector — a thin wrapper package.

KeyDB (a multi-threaded Redis fork) speaks RESP, the Redis protocol, so the driver lives in the family package ``datalic-redis``.
This package only re-exports the already implemented
:class:`KeyDBConnector` and registers the ``keydb`` connector key, so
KeyDB is installable on its own:

    pip install datalic-keydb

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_redis import KeyDBConnector

__all__ = ["KeyDBConnector"]
