# datalic-yugabytedb

YugabyteDB connector, a thin package over the shared datalic-postgresql driver.

Its code and settings are in [`datalic-postgresql`](../postgresql); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_yugabytedb import YugabyteDBConnector

db = YugabyteDBConnector({...})  # settings: see datalic-postgresql
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `yugabytedb`.

## Differences vs plain PostgreSQL

| Surface | On YugabyteDB |
|---|---|
| Default port | `5433` (YSQL) when the config gives none. |
| Version | `"YugabyteDB <release> (PostgreSQL <base>)"`, read from the `-YB-` marker in `version()`. A server without the marker is reported by its raw `version()` string and a warning is logged. |
| Table stats | Row counts and vacuum/analyze times only. Sizes are left empty: YSQL tables live in DocDB tablets, which `pg_total_relation_size` does not measure. |
| pgvector | Detected per connection, exactly as on Postgres (`CREATE EXTENSION vector`). |

Everything else (schema listing, describe, constraints, `EXPLAIN (FORMAT JSON)`,
slow queries via `pg_stat_statements`, running queries, locks, paging, row
counts) is the family driver unchanged.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `host` | str | `localhost` | Server host |
| `port` | int | `5433` | SQL port (YSQL default; used when `port` is omitted) |
| `database` | str | `postgres` | Database name (`yugabyte` on a fresh node) |
| `user` (or `username`) | str | `postgres` | Login user |
| `password` | str | `""` | Login password |
| `ssl` | str | `prefer` | asyncpg SSL mode (`require` / `verify-full` for production; `disable` only for local nodes) |
| `schema` | str | `public` | Default schema |
| `min_pool_size` / `max_pool_size` | int | driver defaults | Connection pool bounds |
| `command_timeout` | float | driver default | Per-statement timeout (seconds) |

## Read-only setup

Every query passes the family's read-only guard (one parsed statement,
reads only, side-effecting functions refused) and runs inside a
`READ ONLY` transaction. Connect with a role that can only read as well:

```sql
CREATE ROLE datalic_ro LOGIN PASSWORD '<secret>';
GRANT CONNECT ON DATABASE <db> TO datalic_ro;
GRANT USAGE ON SCHEMA public TO datalic_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO datalic_ro;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO datalic_ro;
```

## Example

`examples/` contains a Docker Compose file (one node, `mem_limit` 1.5 GB), a
seeder that also creates the read-only role, and a usage script that imports
from **this** package and connects as that role:

```bash
docker compose -p p7wrap-yugabytedb -f examples/docker-compose.yml up -d --wait
python examples/seed.py
python examples/basic_usage.py
YUGABYTEDB_TEST_PORT=25433 python -m pytest ../postgresql/tests/test_yugabytedb_live.py -q
docker compose -p p7wrap-yugabytedb -f examples/docker-compose.yml down -v
```

Live status: the live suite has not been run yet. The YugabyteDB image is
about 3 GB unpacked, over the shared test machine's per-image budget, so the
connector is currently covered by unit tests with a mocked driver
(`postgresql/tests/test_pg_wire_engines.py`). The live tests skip unless
`YUGABYTEDB_TEST_PORT` is set.

## Licence

Apache-2.0
