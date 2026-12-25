# datalic-timescaledb

TimescaleDB connector, a thin package over the shared datalic-postgresql driver.

Its code and settings are in [`datalic-postgresql`](../postgresql); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_timescaledb import TimescaleDBConnector

db = TimescaleDBConnector({...})  # settings: see datalic-postgresql
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `timescaledb`.

## Connection config

Standard PostgreSQL-family fields:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `host` | str | `localhost` | Server host |
| `port` | int | `5432` | Server port |
| `database` | str | `postgres` | Database name |
| `user` (or `username`) | str | `postgres` | Login user |
| `password` | str | `""` | Login password |
| `ssl` | str | `prefer` | asyncpg SSL mode; `disable` turns SSL off |
| `schema` | str | `public` | Default schema |
| `min_pool_size` / `max_pool_size` | int | driver defaults | Connection pool bounds |
| `command_timeout` | float | driver default | Per-statement timeout (seconds) |

Plus the requirement above: the server must have `CREATE EXTENSION timescaledb`
installed.

## Example (real, runnable)

`examples/` contains a Docker Compose file, a seeder that creates a real
hypertable, and a usage script that imports from **this** package:

```bash
docker compose -p p7wrap-timescaledb -f examples/docker-compose.yml up -d --wait
python examples/seed.py
python examples/basic_usage.py
docker compose -p p7wrap-timescaledb -f examples/docker-compose.yml down -v
```

Actual output from a run against `timescale/timescaledb:latest-pg16`
(port 25432):

```
Seeded hypertable readings with 192 rows
---
registry 'timescaledb' -> datalic_postgresql.connector.TimescaleDBConnector
version: PostgreSQL 16.14 on aarch64-unknown-linux-musl, compiled by gcc (Alpine 15.2.0) 15.2.0, 64-bit
tables: ['readings']
readings table_type: HYPERTABLE
{'bucket': datetime.datetime(2026, 6, 1, 0, 0, tzinfo=datetime.timezone.utc), 'sensor': 's1', 'avg_temp': Decimal('21.38')}
{'bucket': datetime.datetime(2026, 6, 1, 0, 0, tzinfo=datetime.timezone.utc), 'sensor': 's2', 'avg_temp': Decimal('21.32')}
{'bucket': datetime.datetime(2026, 6, 1, 6, 0, tzinfo=datetime.timezone.utc), 'sensor': 's1', 'avg_temp': Decimal('21.65')}
{'bucket': datetime.datetime(2026, 6, 1, 6, 0, tzinfo=datetime.timezone.utc), 'sensor': 's2', 'avg_temp': Decimal('22.53')}
{'bucket': datetime.datetime(2026, 6, 1, 12, 0, tzinfo=datetime.timezone.utc), 'sensor': 's1', 'avg_temp': Decimal('21.31')}
{'bucket': datetime.datetime(2026, 6, 1, 12, 0, tzinfo=datetime.timezone.utc), 'sensor': 's2', 'avg_temp': Decimal('21.42')}
```

## Licence

Apache-2.0
