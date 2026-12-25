# datalic-dragonfly

Dragonfly connector, a thin package over the shared datalic-redis driver.

Its code and settings are in [`datalic-redis`](../redis); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_dragonfly import DragonflyConnector

db = DragonflyConnector({...})  # settings: see datalic-redis
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `dragonfly`.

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
ACL SETUSER datalic on >secret ~* +@read +ping +info +ft.search +ft.info +ft._list -@write -@dangerous
```

## Example (real, runnable)

```bash
docker compose -p p7wrap-dragonfly -f examples/docker-compose.yml up -d --wait
python examples/seed.py
python examples/basic_usage.py
docker compose -p p7wrap-dragonfly -f examples/docker-compose.yml down -v
```

Actual output from a run against `docker.dragonflydb.io/dragonflydb/dragonfly:v1.34.2`
(port 26381, 1 thread, 1 GB memory limit):

```
Seeded 6 keys and index reviews_idx
---
registry 'dragonfly' -> datalic_redis.connector.DragonflyConnector
version: Dragonfly 1.34.2
key patterns: ['leaderboard', 'tenant', 'user']
HGETALL user:1 -> [{'field': 'name', 'value': 'Alice'}, {'field': 'plan', 'value': 'pro'}]
ZRANGE leaderboard -> [{'member': 'Bob', 'score': 2100.0}, {'member': 'Alice', 'score': 3200.0}, {'member': 'Chen', 'score': 4500.0}]
vector search mode: native
nearest reviews -> [{'key': 'tenant:acme:reviews:1', 'body': 'fast delivery', '_datalic_score': 0.10000002384185791}, {'key': 'tenant:acme:reviews:3', 'body': 'quick and tidy', '_datalic_score': 0.23000001907348633}]
```

## Licence

Apache-2.0
