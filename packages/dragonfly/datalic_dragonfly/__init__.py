"""Datalic Dragonfly connector — a thin wrapper package.

Dragonfly (a multi-threaded in-memory store) speaks RESP, the Redis protocol, so the driver lives in the family package ``datalic-redis``.
This package only re-exports the already implemented
:class:`DragonflyConnector` and registers the ``dragonfly`` connector key, so
Dragonfly is installable on its own:

    pip install datalic-dragonfly

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_redis import DragonflyConnector

__all__ = ["DragonflyConnector"]
