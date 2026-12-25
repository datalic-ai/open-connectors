# datalic-tidb

TiDB connector, a thin package over the shared datalic-mysql driver.

Its code and settings are in [`datalic-mysql`](../mysql); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_tidb import TiDBConnector

db = TiDBConnector({...})  # settings: see datalic-mysql
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `tidb`.

## Differences from plain MySQL

| Surface | On TiDB |
|---|---|
| Read-only session | **Not used.** TiDB treats `START TRANSACTION READ ONLY` as a no-op function (an error unless `tidb_enable_noop_functions` is on, and not enforced even then). The parser guard is the only line, so connect with a SELECT-only user (below). |
| `EXPLAIN` | Text plan table (`EXPLAIN` / `EXPLAIN ANALYZE`); every column of a plan row is kept. No JSON plan. |
| Version | Read from `VERSION()` (`8.0.11-TiDB-v8.5.1` → `TiDB 8.5.1`). |
| Slow-query listing | **Not available** — TiDB has no `performance_schema` statement digests (it keeps `statements_summary`, another shape). |
| Running queries | `information_schema.PROCESSLIST`, as on MySQL. |

Everything else (table listing, describe, sampling, query execution, paging,
exact counts, DDL) behaves like the family driver.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `host` | str | `localhost` | Server host |
| `port` | int | `4000` | SQL port |
| `user` (or `username`) | str | `root` | Login user |
| `password` | str | `""` | Login password |
| `database` | str | `""` | Database (logical schema) to work in |
| `ssl` | bool / `"require"` / `"disable"` | `false` | TLS to the server (verifying context) |
| `ssl_ca` | str | system store | CA bundle path for TLS |
| `charset` | str | `utf8mb4` | Connection charset |
| `min_pool_size` / `max_pool_size` | int | `2` / `10` | Connection pool bounds |

## Read-only setup

Every query passes the family's parser guard (exactly one read statement; no
write, lock, `INTO`, or side-effecting function anywhere in the tree).
This engine has no read-only transaction, so the guard is the only line inside the driver.
Always connect with a user that can only read:

```sql
CREATE USER 'datalic_ro'@'%' IDENTIFIED BY '<password>';
GRANT SELECT, SHOW VIEW ON <database>.* TO 'datalic_ro'@'%';
```

## Example (real, runnable)

`examples/` contains a Docker Compose file, a seeder, and a usage script that
imports from **this** package:

```bash
docker compose -p p7wrap-tidb -f examples/docker-compose.yml up -d --wait
python examples/seed.py
python examples/basic_usage.py
docker compose -p p7wrap-tidb -f examples/docker-compose.yml down -v
```

Actual output from a run against `pingcap/tidb:v8.5.1` (unistore, port 24000):

```
Seeded shop.orders with 4 rows
---
registry 'tidb' -> datalic_mysql.connector.TiDBConnector
version: TiDB 8.5.1
tables: ['orders']
orders columns: [('id', 'integer'), ('customer', 'string'), ('amount', 'decimal'), ('created_at', 'date')]
{'customer': 'Chen', 'total': Decimal('210.00')}
{'customer': 'Alice', 'total': Decimal('153.75')}
{'customer': 'Bob', 'total': Decimal('75.00')}
plan (first line): TableReader_7 | 3333.33 | root |  | data:Selection_6
write refused: Read-only mode: statement DELETE is not allowed on a read-only connection (only
```

The same server, asked for a read-only transaction, answers
`(1235, 'function READ ONLY has only noop implementation in tidb now, use
tidb_enable_noop_functions to enable these functions')` — the reason the
driver does not send one. The opt-in live suite in `datalic-mysql`
(`TIDB_TEST_PORT=24000 pytest tests/test_wire_engines_live.py`) passed against
this container.

## Licence

Apache-2.0
