"""Query-writing guidance for Redis (and Valkey / KeyDB / Dragonfly), shown to
the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here
because the command shape belongs to this connector's ``execute()``, which
splits the text on whitespace (no quoting) and runs one allowlisted command.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "ONE plain read command per query, words separated by spaces (no quotes, "
    "no EVAL / Lua, no pipelines). Each listed object is a key prefix (the text "
    "before the first ':'); its columns are its keys, each typed by its Redis "
    "type (string, hash, list, set, zset, stream, json); a <family>:* column "
    "stands for a family of like keys (its type says how many) — fill in the "
    "last part the question names. Read the listed key the question needs "
    "with the command for its type, and pick the command whose reply IS the answer: string GET "
    "(a JSON value comes back as one row of its fields); hash HGET <key> "
    "<field>, HGETALL, HLEN; list LRANGE <key> 0 -1, LLEN; set SMEMBERS, SCARD; "
    "zset ZRANGE <key> 0 -1 WITHSCORES, ZREVRANGE <key> 0 0 WITHSCORES (the "
    "top member), ZSCORE, ZCARD; stream XRANGE, XLEN; also TYPE, TTL. For how "
    "many items a key holds use the count command (HLEN / LLEN / SCARD / ZCARD "
    "/ XLEN), not the listing. SCAN 0 MATCH <pattern> COUNT 1000 lists the "
    "keys of a family (one row per key) and is otherwise only for a key that "
    "is not listed."
)

__all__ = ["AUTHORING_GUIDANCE"]
