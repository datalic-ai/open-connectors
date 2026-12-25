# datalic-singlestore

SingleStore connector, a thin package over the shared datalic-mysql driver.

Its code and settings are in [`datalic-mysql`](../mysql); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_singlestore import SingleStoreConnector

db = SingleStoreConnector({...})  # settings: see datalic-mysql
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `singlestore`.

## Differences from plain MySQL

| Surface | On SingleStore |
|---|---|
| SQL grammar | Queries are parsed with SingleStore's own grammar (JSON `::` extraction etc.) by the read guard. |
| Read-only session | **Not used** — SingleStore has no read-only transaction. The parser guard is the only line; connect with a SELECT-only user. |
| `EXPLAIN` | `EXPLAIN JSON`. **No `EXPLAIN ANALYZE`** (runtime figures need SingleStore's PROFILE flow); the capability is off and the call raises `NotImplementedError`. |
| Version | Read from `@@memsql_version` (`VERSION()` is a MySQL compatibility string). |
| Slow-query listing | **Not available** — no `performance_schema` digests. |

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

## Example

SingleStore has no lightweight local Docker image this repo can run, so there
is no compose example and no live test here; the driver behaviour is pinned
by fake-cursor tests in `datalic-mysql` (`tests/test_wire_engines.py`).

## Licence

Apache-2.0
