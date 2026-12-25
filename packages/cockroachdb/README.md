# datalic-cockroachdb

CockroachDB connector, a thin package over the shared datalic-postgresql driver.

Its code and settings are in [`datalic-postgresql`](../postgresql); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_cockroachdb import CockroachDBConnector

db = CockroachDBConnector({...})  # settings: see datalic-postgresql
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `cockroachdb`.

## Connection config

Standard PostgreSQL-family fields:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `host` | str | `localhost` | Node host |
| `port` | int | `5432` | SQL port (CockroachDB default is `26257`) |
| `database` | str | `postgres` | Database name (`defaultdb` on a fresh node) |
| `user` (or `username`) | str | `postgres` | Login user (`root` on an insecure node) |
| `password` | str | `""` | Login password |
| `ssl` | str | `prefer` | asyncpg SSL mode; `disable` for `--insecure` nodes |
| `schema` | str | `public` | Default schema |
| `min_pool_size` / `max_pool_size` | int | driver defaults | Connection pool bounds |
| `command_timeout` | float | driver default | Per-statement timeout (seconds) |

## Example (real, runnable)

`examples/` contains a Docker Compose file, a seeder, and a usage script that
imports from **this** package:

```bash
docker compose -p p7wrap-cockroachdb -f examples/docker-compose.yml up -d --wait
python examples/seed.py
python examples/basic_usage.py
docker compose -p p7wrap-cockroachdb -f examples/docker-compose.yml down -v
```

Actual output from a run against `cockroachdb/cockroach:latest-v24.3`
(single insecure node, port 26260):

```
Seeded defaultdb.subscriptions with 5 rows
---
registry 'cockroachdb' -> datalic_postgresql.connector.CockroachDBConnector
version: CockroachDB CCL v24.3.34 (aarch64-unknown-linux-gnu, built 2 ...
tables: ['subscriptions']
{'zone': 'us-east', 'subs': 2, 'mrr': Decimal('548.00')}
{'zone': 'eu-west', 'subs': 2, 'mrr': Decimal('58.00')}
{'zone': 'ap-south', 'subs': 1, 'mrr': Decimal('9.00')}
supports slow queries: False
supports lock listing: False
running queries (from crdb_internal): 0
```

## Licence

Apache-2.0
