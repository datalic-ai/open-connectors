# datalic-synapse

A thin package over the shared datalic-sqlserver driver.

Its code and settings are in [`datalic-sqlserver`](../sqlserver); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_synapse import SynapseConnector

db = SynapseConnector({...})  # settings: see datalic-sqlserver
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `synapse`.

## Connection fields

| Field | Required | Default | Meaning |
|---|---|---|---|
| `host` | yes | — | `<workspace>.sql.azuresynapse.net` (dedicated) or `<workspace>-ondemand.sql.azuresynapse.net` (serverless) |
| `port` | no | `1433` | |
| `database` | yes | — | Dedicated pool name, or a serverless database |
| `auth` | no | `entra_service_principal` | `entra_service_principal`, `entra_password`, `entra_managed_identity`, `entra_interactive`, `entra_integrated`, or `sql` |
| `client_id` / `client_secret` | for service principal | — | App registration (application) ID and secret |
| `user` / `password` | for `entra_password` / `sql` | — | Entra user principal name, or SQL login |
| `schema` | no | `dbo` | Default schema |
| `driver` | no | `ODBC Driver 18 for SQL Server` | ODBC driver name |
| `login_timeout` | no | `30` | Seconds |

`Encrypt=yes; TrustServerCertificate=no` is always set. Values are
brace-quoted in the ODBC string, so a `;` in a secret cannot inject keys.

## Differences from SQL Server (handled in the family package)

- Grid paging uses `ROW_NUMBER() OVER (…)` + `TOP` — dedicated pools reject `OFFSET … FETCH`.
- `explain` runs the `EXPLAIN` statement (dedicated pools; serverless has no plans).
- Table stats are an exact `COUNT_BIG(*)`; running queries come from `sys.dm_pdw_exec_requests`; slow-query (plan cache) stats are not offered.
- Introspection: `list_catalogs` (`sys.databases`), `list_schemas`, `list_tables`, `list_views`, `describe_table`, `analyze_column(…, schema=…)` — all from the family driver.

## Licence

Apache-2.0
