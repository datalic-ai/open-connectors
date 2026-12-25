# datalic-motherduck

A thin package over the shared datalic-duckdb driver.

Its code and settings are in [`datalic-duckdb`](../duckdb); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_motherduck import MotherDuckConnector

db = MotherDuckConnector({...})  # settings: see datalic-duckdb
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `motherduck`.

## Connection fields

| Field | Required | Default | Meaning |
|---|---|---|---|
| `token` | yes | — | MotherDuck access token. Prefer a **read-scaling** token (read-only by construction) |
| `database` | no | account default | MotherDuck database to connect to |
| `schema` | no | `main` | Default schema |
| `saas_mode` | no | `true` | Keeps the client-side DuckDB from reading local files or loading extensions |

The token is passed in DuckDB's connection config, never in the `md:` path,
so it does not appear in logs or error messages.

## Differences from local DuckDB (handled in the family package)

- Connects to `md:<database>?saas_mode=true` with the token in config.
- The read-only guard runs on **every** query, whatever `read_only` says.
- Introspection (`list_schemas`, `list_tables`, `list_views`, `describe_table`,
  the column list behind `analyze_column(…, schema=…)`) is filtered to the
  connected database — a MotherDuck connection attaches every database the
  account owns, and same-named schemas would otherwise mix.
- `list_catalogs` / `introspect_scope` list the databases the token can see.

## Licence

Apache-2.0
