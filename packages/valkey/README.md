# datalic-valkey

Valkey connector, a thin package over the shared datalic-redis driver.

Its code and settings are in [`datalic-redis`](../redis); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_valkey import ValkeyConnector

db = ValkeyConnector({...})  # settings: see datalic-redis
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `valkey`.

## Connection config

Standard Redis-family fields:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `url` | str | unset | Full `redis://` / `rediss://` URL; overrides the discrete fields |
| `host` | str | `localhost` | Server host |
| `port` | int | `6379` | Server port |
| `username` | str | `default` | Only sent when `password` is set |
| `password` | str | unset | Login password |
| `db` | int | `0` | Logical database index |
| `ssl` | bool | `False` | TLS on/off |
| `allow_writes` | bool | `False` | Keep `False` for governed analytics access |

## Example (real, runnable)

`examples/` contains a Docker Compose file, a seeder, and a usage script that
imports from **this** package:

```bash
docker compose -p p7wrap-valkey -f examples/docker-compose.yml up -d --wait
python examples/seed.py
python examples/basic_usage.py
docker compose -p p7wrap-valkey -f examples/docker-compose.yml down -v
```

Actual output from a run against `valkey/valkey:latest` (port 26380):

```
Seeded 4 keys
---
registry 'valkey' -> datalic_redis.connector.ValkeyConnector
version: Valkey 9.1.0
key patterns: ['leaderboard', 'queue', 'user']
HGETALL user:1 -> [{'field': 'name', 'value': 'Alice'}, {'field': 'plan', 'value': 'pro'}]
ZRANGE leaderboard -> [{'member': 'Bob', 'score': 2100.0}, {'member': 'Alice', 'score': 3200.0}, {'member': 'Chen', 'score': 4500.0}]
```

## Licence

Apache-2.0
