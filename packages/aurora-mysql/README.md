# datalic-aurora-mysql

Amazon Aurora MySQL connector, a thin package over the shared datalic-mysql driver.

Its code and settings are in [`datalic-mysql`](../mysql); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_aurora_mysql import AuroraMySQLConnector

db = AuroraMySQLConnector({...})  # settings: see datalic-mysql
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `aurora-mysql`.

## Differences from plain MySQL

| Surface | On Amazon Aurora MySQL |
|---|---|
| TLS | **On by default** (RDS endpoints). Set `ssl_ca` to the RDS CA bundle (`global-bundle.pem`) if it is not in the system store. |
| Read-only session | `START TRANSACTION READ ONLY`, as on MySQL. |
| `EXPLAIN` | MySQL 8 syntax (`EXPLAIN FORMAT=JSON` / `EXPLAIN ANALYZE`). |
| Version | `AURORA_VERSION()` → `Aurora MySQL 3.05.2`. |
| Slow-query listing | From `performance_schema` when the cluster parameter group enables it. |
| Endpoints | Point `host` at the **reader** endpoint for analytics so reads never land on the writer. |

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
CREATE USER 'datalic_ro'@'%' IDENTIFIED BY '<password>' REQUIRE SSL;
GRANT SELECT, SHOW VIEW ON <database>.* TO 'datalic_ro'@'%';
```

## Example

Amazon Aurora MySQL has no lightweight local Docker image this repo can run, so there
is no compose example and no live test here; the driver behaviour is pinned
by fake-cursor tests in `datalic-mysql` (`tests/test_wire_engines.py`).

## Licence

Apache-2.0
