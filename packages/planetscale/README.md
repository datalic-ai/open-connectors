# datalic-planetscale

PlanetScale connector, a thin package over the shared datalic-mysql driver.

Its code and settings are in [`datalic-mysql`](../mysql); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_planetscale import PlanetScaleConnector

db = PlanetScaleConnector({...})  # settings: see datalic-mysql
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `planetscale`.

## Differences from plain MySQL

| Surface | On PlanetScale |
|---|---|
| TLS | **On by default** — PlanetScale refuses plain-text connections. Set `ssl_ca` if your platform's CA bundle is not the system default. |
| Read-only session | `START TRANSACTION READ ONLY` passes through Vitess, as on MySQL. |
| `EXPLAIN` | MySQL syntax (`EXPLAIN FORMAT=JSON`), passed to the shard. |
| Version | `VERSION()` (`8.0.34-Vitess` → `PlanetScale 8.0.34`). |
| Slow-query listing | **Not available** — `performance_schema` is not exposed to tenants. Use PlanetScale Insights. |

Everything else (table listing, describe, sampling, query execution, paging,
exact counts, DDL) behaves like the family driver.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `host` | str | `localhost` | Server host |
| `port` | int | `3306` | SQL port |
| `user` (or `username`) | str | `root` | Login user |
| `password` | str | `""` | Login password |
| `database` | str | `""` | Database (logical schema) to work in |
| `ssl` | bool / `"require"` / `"disable"` | `true` | TLS to the server (verifying context) |
| `ssl_ca` | str | system store | CA bundle path for TLS |
| `charset` | str | `utf8mb4` | Connection charset |
| `min_pool_size` / `max_pool_size` | int | `2` / `10` | Connection pool bounds |

## Read-only setup

Every query passes the family's parser guard (exactly one read statement; no
write, lock, `INTO`, or side-effecting function anywhere in the tree).
The driver also wraps each read in a read-only transaction.
Always connect with a user that can only read:

```sql
-- PlanetScale manages users as "passwords" in the dashboard or CLI:
pscale password create <database> <branch> datalic-ro --role reader
```

## Example

PlanetScale has no lightweight local Docker image this repo can run, so there
is no compose example and no live test here; the driver behaviour is pinned
by fake-cursor tests in `datalic-mysql` (`tests/test_wire_engines.py`).

## Licence

Apache-2.0
