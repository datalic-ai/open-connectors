# datalic-supabase

Supabase connector, a thin package over the shared datalic-postgresql driver.

Its code and settings are in [`datalic-postgresql`](../postgresql); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_supabase import SupabaseConnector

db = SupabaseConnector({...})  # settings: see datalic-postgresql
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `supabase`.

## Connection config

Standard PostgreSQL-family fields, plus the pooler override:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `host` | str | `localhost` | Endpoint host |
| `port` | int | `5432` | `5432` direct, `6543` pooled |
| `database` | str | `postgres` | Database name |
| `user` (or `username`) | str | `postgres` | Login user |
| `password` | str | `""` | Login password |
| `ssl` | str | `prefer` | asyncpg SSL mode |
| `schema` | str | `public` | Default schema |
| `pooler` | bool | auto-detected | Force pooler handling on/off; overrides host/port detection |
| `min_pool_size` / `max_pool_size` | int | driver defaults | Connection pool bounds |
| `command_timeout` | float | driver default | Per-statement timeout (seconds) |

## Example (real, runnable)

Supabase is a hosted service, so the example runs against a plain Postgres
container — the Supabase preset is purely connection handling, and the script
demonstrates that preset (pooler detection + statement-cache off) separately
on an unconnected instance.

```bash
docker compose -p p7wrap-supabase -f examples/docker-compose.yml up -d --wait
python examples/seed.py
python examples/basic_usage.py
docker compose -p p7wrap-supabase -f examples/docker-compose.yml down -v
```

Actual output from a run against `postgres:16-alpine` (port 25433):

```
Seeded app.events with 5 rows
---
registry 'supabase' -> datalic_postgresql.connector.SupabaseConnector
version: PostgreSQL 16.11 on aarch64-unknown-linux-musl, co ...
tables: ['events']
{'kind': 'purchase', 'n': 2}
{'kind': 'signup', 'n': 2}
{'kind': 'churn', 'n': 1}
direct endpoint treated as pooler: False
pooler endpoint detected: True
statement_cache_size for pooler: 0
```

## Licence

Apache-2.0
