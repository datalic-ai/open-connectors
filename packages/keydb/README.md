# datalic-keydb

KeyDB connector, a thin package over the shared datalic-redis driver.

Its code and settings are in [`datalic-redis`](../redis); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_keydb import KeyDBConnector

db = KeyDBConnector({...})  # settings: see datalic-redis
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `keydb`.

## Connection config

Standard Redis-family fields:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `url` | str | unset | Full `redis://` / `rediss://` URL; overrides the discrete fields |
| `host` | str | `localhost` | Server host |
| `port` | int | `6379` | Server port |
| `username` | str | `default` | Only sent when `password` is set |
| `password` | str | unset | Login password (`--requirepass` on the server) |
| `db` | int | `0` | Logical database index |
| `ssl` | bool | `False` | TLS on/off |
| `allow_writes` | bool | `False` | Keep `False` for governed analytics access |

## Read-only setup

With `allow_writes` at its default (`False`) the driver refuses every command
not on its read allowlist before it reaches the server. For defence in depth,
give Datalic its own ACL user that can only read:

```
ACL SETUSER datalic on >secret ~* +@read +ping +info -@write -@dangerous
```

## Example (real, runnable)

```bash
docker compose -p p7wrap-keydb -f examples/docker-compose.yml up -d --wait
python examples/seed.py
python examples/basic_usage.py
docker compose -p p7wrap-keydb -f examples/docker-compose.yml down -v
```

Actual output from a run against `eqalpha/keydb:latest` (KeyDB 6.3.4,
port 26382, 1 server thread, 512 MB memory limit):

```
Seeded 4 keys
---
registry 'keydb' -> datalic_redis.connector.KeyDBConnector
version: KeyDB 6.3.4
key patterns: ['leaderboard', 'queue', 'user']
HGETALL user:1 -> [{'field': 'name', 'value': 'Alice'}, {'field': 'plan', 'value': 'pro'}]
ZRANGE leaderboard -> [{'member': 'Bob', 'score': 2100.0}, {'member': 'Alice', 'score': 3200.0}, {'member': 'Chen', 'score': 4500.0}]
vector search mode: none
```

## Licence

Apache-2.0
