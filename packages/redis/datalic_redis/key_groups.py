"""Key groups: what a listed Redis "object" (a key prefix) actually holds.

``list_tables`` surfaces each key prefix (the text before the first ``:``) as
one object. Describing a prefix used to return a single empty ``key`` column —
the discovered profile named ten prefixes and no key, so the query author could
not pick the key a question needs and listed keys with ``SCAN`` instead
(verified, wrong: Redis evals 0/8).

A prefix is now described by its keys: one column per key, named by the key
and typed by its Redis type (``{"name": "flags:enabled", "type": "set"}``).
Column names and types are what the query author's schema view keeps, so the
author sees the key a question needs and the command its type takes
(``SMEMBERS flags:enabled``). A family of many keys that differ only in their
last segment (``cart:4400``, ``cart:4403`` …) is shown as a few examples and
one pattern column (``{"name": "cart:*", "type": "hash, 12 keys"}``) so a
large keyspace still fits the author's schema view.
"""

from __future__ import annotations

import logging
import re
from typing import Any

logger = logging.getLogger(__name__)

#: At most this many keys of one prefix are typed when describing it.
MAX_GROUP_KEYS = 1000

#: Module types report vendor names; the column uses the plain one.
_TYPE_ALIASES = {
    "rejson-rl": "json",
    "tsdb-type": "timeseries",
    "mbbloom--": "bloom",
    "mbbloomcf": "cuckoo",
}

#: A key family (same text before the last ':') with more keys than this is
#: shown as examples + one pattern column instead of every key.
MAX_FAMILY_KEYS = 5
#: How many example keys a collapsed family shows.
FAMILY_EXAMPLES = 3


def type_label(redis_type: Any) -> str:
    """The plain name of a Redis type: ``ReJSON-RL`` → ``json``, ``hash`` → ``hash``."""
    raw = redis_type.decode() if isinstance(redis_type, bytes) else str(redis_type)
    name = _TYPE_ALIASES.get(raw.lower(), raw.lower())
    return re.sub(r"[^a-z0-9]+", "_", name).strip("_") or "unknown"


def _text(value: Any) -> str:
    return value.decode("utf-8", errors="replace") if isinstance(value, bytes) else str(value)


def key_columns(groups: dict[str, str]) -> list[tuple[str, str, str]]:
    """``(name, type, native_type)`` columns describing a prefix's keys.

    Pure. Small families list every key (``type`` = its Redis type); a family
    larger than :data:`MAX_FAMILY_KEYS` lists :data:`FAMILY_EXAMPLES` keys and
    a ``<family>:*`` pattern column typed ``"<type>, <n> keys"``.
    """
    families: dict[str, list[str]] = {}
    for key in sorted(groups):
        families.setdefault(key.rsplit(":", 1)[0] if ":" in key else key, []).append(key)
    out: list[tuple[str, str, str]] = []
    for family, keys in families.items():
        if len(keys) <= MAX_FAMILY_KEYS:
            out += [(k, groups[k], groups[k]) for k in keys]
            continue
        out += [(k, groups[k], groups[k]) for k in keys[:FAMILY_EXAMPLES]]
        types = "/".join(sorted({groups[k] for k in keys}))
        out.append((f"{family}:*", f"{types}, {len(keys)} keys", "key_pattern"))
    return out


async def group_key_types(client: Any, prefix: str, limit: int = MAX_GROUP_KEYS) -> dict[str, str]:
    """``{key: type label}`` for the keys under ``prefix:`` (sorted, at most ``limit``).

    Keys come from ``SCAN`` (never ``KEYS``); their types from one pipelined
    ``TYPE`` round trip. A key that vanished between the two reads is left out.
    """
    keys: list[str] = []
    cursor = 0
    while len(keys) < limit:
        cursor, batch = await client.scan(cursor=cursor, match=f"{prefix}:*", count=500)
        keys.extend(_text(k) for k in batch)
        if int(cursor) == 0:
            break
    keys = sorted(set(keys))[:limit]
    if not keys:
        return {}
    types: list[Any]
    try:
        pipe = client.pipeline(transaction=False)
        for k in keys:
            pipe.type(k)
        types = list(await pipe.execute())
    except Exception as e:  # noqa: BLE001 — a client without pipelines: one TYPE per key
        logger.warning(f"[redis.key_groups] pipelined TYPE failed for {prefix!r}; typing keys one by one: {e}", exc_info=True)
        types = [await client.type(k) for k in keys]
    return {k: type_label(t) for k, t in zip(keys, types) if _text(t) != "none"}


__all__ = ["FAMILY_EXAMPLES", "MAX_FAMILY_KEYS", "MAX_GROUP_KEYS", "group_key_types", "key_columns", "type_label"]
