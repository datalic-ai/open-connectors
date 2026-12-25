# datalic-neon

Neon connector, a thin package over the shared datalic-postgresql driver.

Its code and settings are in [`datalic-postgresql`](../postgresql); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_neon import NeonConnector

db = NeonConnector({...})  # settings: see datalic-postgresql
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `neon`.

## Connection config

Standard PostgreSQL-family fields, plus the Neon extras:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `host` | str | `localhost` | Neon endpoint host (`ep-...neon.tech`) |
| `port` | int | `5432` | Server port |
| `database` | str | `postgres` | Database name |
| `user` (or `username`) | str | `postgres` | Login user |
| `password` | str | `""` | Login password |
| `ssl` | str | `prefer` | asyncpg SSL mode |
| `schema` | str | `public` | Default schema |
| `connect_timeout` | float | `120.0` | Connect timeout in seconds (cold-start headroom) |
| `endpoint` | str | unset | Endpoint id for SNI-less routing (`ep-...`); letters/digits/hyphens only |
| `min_pool_size` / `max_pool_size` | int | driver defaults | Connection pool bounds |
| `command_timeout` | float | driver default | Per-statement timeout (seconds) |

## Example (real, runnable)

Neon is a hosted service, so the example runs against a plain Postgres
container — the Neon preset is purely connection handling, and the script
demonstrates that preset (timeout headroom + endpoint DSN option) separately.

```bash
docker compose -p p7wrap-neon -f examples/docker-compose.yml up -d --wait
python examples/seed.py
python examples/basic_usage.py
docker compose -p p7wrap-neon -f examples/docker-compose.yml down -v
```

Actual output from a run against `postgres:16-alpine` (port 25433):

```
Seeded app.job_runs with 5 rows
---
registry 'neon' -> datalic_postgresql.connector.NeonConnector
version: PostgreSQL 16.11 on aarch64-unknown-linux-musl, co ...
tables: ['job_runs']
{'service': 'worker', 'avg_ms': Decimal('195')}
{'service': 'api', 'avg_ms': Decimal('108')}
{'service': 'cron', 'avg_ms': Decimal('30')}
connect timeout (cold-start headroom): 120.0
endpoint option in DSN: ?options=endpoint%3Dep-cool-hall-123456
```

## Licence

Apache-2.0
