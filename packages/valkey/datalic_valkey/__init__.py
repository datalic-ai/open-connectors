"""Datalic Valkey connector — a thin wrapper package.

Valkey (the open-source Redis fork) speaks RESP, the Redis protocol, so the driver lives in the family package ``datalic-redis``.
This package only re-exports the already implemented
:class:`ValkeyConnector` and registers the ``valkey`` connector key, so
Valkey is installable on its own:

    pip install datalic-valkey

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_redis import ValkeyConnector

__all__ = ["ValkeyConnector"]
