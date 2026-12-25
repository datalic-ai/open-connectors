# datalic-greenplum

Greenplum connector, a thin package over the shared datalic-postgresql driver.

Its code and settings are in [`datalic-postgresql`](../postgresql); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_greenplum import GreenplumConnector

db = GreenplumConnector({...})  # settings: see datalic-postgresql
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `greenplum`.

## Differences vs plain PostgreSQL

| Surface | On Greenplum |
|---|---|
| Version | `"Greenplum <release> (PostgreSQL <base>)"` from `version()`; an unrecognised server is reported raw with a warning. |
| Slow-query listing | **Not available.** Greenplum has no `pg_stat_statements`; the capability is off and the method is unimplemented, so callers see "unsupported", not a broken query. |
| Running queries / locks | Read from `pg_stat_activity` without the `wait_event` columns, which Greenplum 6 does not have. |
| Distribution | `get_distribution_key(table)` returns the table's policy from `gp_distribution_policy`: `hash` + columns, `random`, `replicated`, or `none`. |
| Scope picker | Greenplum catalog schemas (`gp_toolkit`, `pg_aoseg`, `pg_bitmapindex`) are hidden. |

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `host` | str | `localhost` | Server host |
| `port` | int | `5432` | SQL port (the coordinator's port) |
| `database` | str | `postgres` | Database name |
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

No live example ships: there is no small, maintained Greenplum image (the
community images are multi-GB, multi-segment clusters). The connector is
covered by unit tests with a mocked driver
(`postgresql/tests/test_pg_wire_engines.py`).

## Licence

Apache-2.0
