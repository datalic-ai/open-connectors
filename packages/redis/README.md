# Datalic connector for Redis

Reads Redis: a fixed list of read commands, key groups and their sizes, and vector search. It also has classes for Valkey, Dragonfly and KeyDB.

**`execute` only reads by default.** Only commands on a fixed list of reads run. Lua scripts are always refused. Also connect with a database user that has read-only rights: that is the protection that
does not depend on this code.

## Example

```python
import asyncio

from datalic_redis import RedisConnector


async def main():
    db = RedisConnector({"host": "127.0.0.1", "port": 26379})
    await db.connect()
    try:
        for group in await db.list_tables():
            print(group["name"])
        result = await db.execute("HGETALL order:1")
        print(result.rows)
    finally:
        await db.disconnect()


asyncio.run(main())
```

`docker compose up -d` and `python tests/live/seed.py` at the root of this repository start and fill the database that
the example uses.

## Settings

| Setting | Meaning |
|---|---|
| `host`, `port`, `username`, `password`, `db` | Where and how to connect |
| `url` | Used instead of the fields above |
| `ssl` | Use TLS |

## Changing data

These run only when you call or set them. They do not ask first:

- `execute` runs a fixed list of write commands when you set `allow_writes` to `True`. The default is `False`.
- `write_new`, `write_replace` and `write_in_place` write a table; the last two keep a backup.

## Valkey

This package also ships the `valkey` connector key. Valkey (the open-source
Redis fork) speaks the same wire protocol, so `ValkeyConnector` is a thin
subclass of `RedisConnector`: every command, guard, and discovery feature
works the same. The differences:

- `database_type` is `"valkey"`, so Valkey shows up as its own connection kind.
- `get_version()` (and database stats) read Valkey's own `valkey_version`
  field from `INFO server` and report `"Valkey <x>"`. If that field is
  missing, it falls back to `redis_version`.

```python
from datalic_redis import ValkeyConnector

conn = ValkeyConnector({"host": "localhost", "port": 6379})
await conn.connect()
print(await conn.get_version())  # "Valkey 8.1.1"
```

To run the Valkey integration tests, start a container and point
`VALKEY_TEST_URL` at it:

```bash
docker run -d --name valkey-test -p 16380:6379 valkey/valkey
VALKEY_TEST_URL="redis://localhost:16380/0" .venv/bin/python -m pytest tests/test_valkey_connector.py -q
```

## Access-Policy Enforcement (keyspace tenancy)

Redis has no rows or columns to filter, so an `AccessPolicy` is enforced
as **key-prefix tenancy**: each tenant's data lives under a key prefix
(`tenant:42:orders:...`), and the policy pins every command to that
prefix. The connector implements the `SupportsAccessPolicy` port from
`datalic-db-core` plus the `execute_scoped` seam.

### The canonical row-filter form

A policy row filter for a Redis object must be this JSON object — nothing
else is accepted:

```json
{"key_prefix_template": ["tenant", ":subject", "orders"]}
```

- The value is a **list of key segments**, joined with `:`. It is a list
  (not a pre-joined string) because the platform-wide subject placeholder
  `":subject"` itself contains a colon — a flat string would be ambiguous.
- The segment that is exactly `":subject"` is replaced per request by the
  verified tenant subject (validated by the shared db-core gate; a subject
  containing `:` is additionally refused here, since it would splice extra
  key segments into the prefix).
- Every other segment must be a plain literal: letters, digits,
  `_ . @ -` only — no colons, no glob characters.
- The bound prefix always ends with `:` (`tenant:42:orders:`), so a
  sibling key like `tenant:42:orders_secret` can never prefix-match.

```python
scope = conn.apply_access_policy(obj, policy, available_columns, subject="42")
# -> {"key_prefix": "tenant:42:orders:"}
result = await conn.execute_scoped("GET tenant:42:orders:1", {"orders": scope})
```

### What execute_scoped enforces

Before anything reaches the server:

1. The read-only guard runs first: write commands, Lua scripts, and
   anything not on the read allow-list are blocked (default-deny).
2. Every key argument of the command — resolved positionally from a table
   of known read commands (`GET`, `MGET`, `HGETALL`, `LRANGE`,
   `SMEMBERS`, `ZRANGE`, `XRANGE`, `JSON.GET`, ...) — must start with a
   bound prefix.
3. `SCAN` must carry a `MATCH` pattern that is itself anchored inside a
   bound prefix (the pattern string starts with the prefix).

### Refusals (all fail-closed)

| Situation | Outcome |
|---|---|
| Policy denies the object, or the object is unlisted | `AccessDenied` |
| Policy carries `allow_columns` / `deny_columns` for a Redis object | `AccessDenied` — column masking does not apply to Redis; use key design |
| Row filter is not the canonical `key_prefix_template` form | `AccessDenied` |
| Template needs a subject but none was provided / subject unsafe / subject contains `:` | `AccessDenied` |
| Multiple prefix filters that cannot all hold at once | `AccessDenied` |
| A key argument outside every bound prefix | `AccessDenied` (whole command refused) |
| `SCAN` without `MATCH`, or with a pattern not anchored in a prefix | `AccessDenied` |
| A read command whose keys cannot be positionally determined (`FT.SEARCH`, `DBSIZE`, `INFO`, `XINFO`, ...) | `AccessDenied` |
| Write command or Lua script | `ReadOnlyViolationError` |

### Native alternative

Driver-side prefix checking is a scope, not a security boundary of the
server itself. When you control the Redis deployment, prefer native
enforcement (engine-side):

- **Redis ACL users with key patterns** — `ACL SETUSER tenant42 on
  ~tenant:42:* +@read ...` gives each tenant a connection whose keyspace
  is enforced by the server.
- **Logical database per tenant** (`SELECT 0..15`) is the weaker option:
  it isolates keyspaces but offers no per-command read/write shaping and
  caps out at 16 databases.

## Licence

Apache-2.0
