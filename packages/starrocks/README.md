# datalic-starrocks

StarRocks connector, a thin package over the shared datalic-mysql driver.

Its code and settings are in [`datalic-mysql`](../mysql); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_starrocks import StarRocksConnector

db = StarRocksConnector({...})  # settings: see datalic-mysql
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `starrocks`.

## Differences from plain MySQL

| Surface | On StarRocks |
|---|---|
| SQL grammar | Queries are parsed with StarRocks' own grammar by the read guard. |
| Read-only session | **Not used** — StarRocks has no read-only transaction. The parser guard is the only line; connect with a SELECT-only user. |
| `EXPLAIN` | Text plan (`EXPLAIN` / `EXPLAIN ANALYZE`). No JSON plan. |
| Version | Read from `current_version()` (`VERSION()` reports a fake MySQL version). |
| Slow-query and running-query listing | **Not available** — no `performance_schema` digests and no `information_schema.PROCESSLIST`. The capabilities are off and the methods absent. |
| Port | FE query port, `9030` by default. |

Everything else (table listing, describe, sampling, query execution, paging,
exact counts, DDL) behaves like the family driver.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `host` | str | `localhost` | Server host |
| `port` | int | `9030` | SQL port |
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
GRANT SELECT ON ALL TABLES IN DATABASE <database> TO USER 'datalic_ro'@'%';
```

## Example (real, runnable)

`examples/` contains a Docker Compose file, a seeder, and a usage script that
imports from **this** package:

```bash
docker compose -p p7wrap-starrocks -f examples/docker-compose.yml up -d --wait
python examples/seed.py
python examples/basic_usage.py
docker compose -p p7wrap-starrocks -f examples/docker-compose.yml down -v
```

**Not live-tested in this repo yet.** The all-in-one image is about 2 GB or
more (FE + BE in one container), above the size the shared dev machine runs.
The compose file and seeder are written for it, and `datalic-mysql`'s opt-in
live test (`tests/test_wire_engines_live.py`, enabled with
`STARROCKS_TEST_PORT`) runs the full read path against it. Until then, the driver
behaviour for this engine is pinned by fake-cursor tests
(`tests/test_wire_engines.py`).

## Licence

Apache-2.0
