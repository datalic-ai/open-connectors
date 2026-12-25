# datalic-firebolt

Read-only Firebolt cloud data warehouse connector: databases, schemas, tables, profiling.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_firebolt import FireboltConnector

db = FireboltConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `firebolt`.

## Connection fields

| Field | Required | Meaning |
|---|---|---|
| `client_id` | yes | Service account ID |
| `client_secret` | yes | Service account secret |
| `account_name` | yes | Firebolt account name |
| `database` | yes* | Database to query (*optional for `SELECT 1` only) |
| `engine_name` | yes* | Engine that runs the queries (*system engine is used if omitted, metadata only) |
| `schema` | no | Default schema, `public` |
| `api_endpoint` | no | API host override, default `api.app.firebolt.io` |
| `timeout_seconds` | no | Per-query timeout, default 120 |

```python
from datalic_firebolt import FireboltConnector

conn = FireboltConnector({
    "client_id": "...", "client_secret": "...",
    "account_name": "my-account", "database": "analytics",
    "engine_name": "reader_engine",
})
await conn.connect()
print(await conn.list_tables())
print((await conn.execute("SELECT COUNT(*) AS n FROM events")).rows)
```

## Read-only setup (do this in Firebolt)

Give Datalic its own service account whose role can **use** one database
and one engine and **select** from the schemas it should see — nothing more:

```sql
CREATE ROLE datalic_reader;
GRANT USAGE ON DATABASE analytics TO datalic_reader;
GRANT USAGE ON ENGINE reader_engine TO datalic_reader;
GRANT USAGE ON SCHEMA public TO datalic_reader;      -- per schema
GRANT SELECT ON ALL TABLES IN SCHEMA public TO datalic_reader; -- or per table
CREATE USER datalic_svc WITH SERVICE_ACCOUNT = datalic_sa ROLE = datalic_reader;
```

Never grant `OPERATE` / `MODIFY` on the engine (start/stop/resize costs
money), `CREATE` / `MODIFY` on the database, or any account-level role.
Use a small dedicated engine so Datalic's queries cannot starve production
workloads.

## Licence

Apache-2.0
