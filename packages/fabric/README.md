# datalic-fabric

A thin package over the shared datalic-sqlserver driver.

Its code and settings are in [`datalic-sqlserver`](../sqlserver); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_fabric import FabricConnector

db = FabricConnector({...})  # settings: see datalic-sqlserver
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `fabric`.

## Connection fields

| Field | Required | Default | Meaning |
|---|---|---|---|
| `host` | yes | — | The SQL connection string host from the workspace settings, e.g. `<id>.datawarehouse.fabric.microsoft.com` |
| `port` | no | `1433` | |
| `database` | yes | — | Warehouse or lakehouse name |
| `auth` | no | `entra_service_principal` | `entra_service_principal`, `entra_password`, `entra_managed_identity`, `entra_interactive`, `entra_integrated` — **Fabric does not accept SQL logins** (`sql` is refused) |
| `client_id` / `client_secret` | for service principal | — | App registration ID and secret (tenant setting "Service principals can use Fabric APIs" must be on) |
| `user` / `password` | for `entra_password` | — | Entra user principal name |
| `schema` | no | `dbo` | Default schema |
| `driver` | no | `ODBC Driver 18 for SQL Server` | |

`Encrypt=yes; TrustServerCertificate=no` is always set.

## Differences from SQL Server (handled in the family package)

- Entra-only authentication (validated before connecting).
- Grid paging uses `ROW_NUMBER() OVER (…)` + `TOP`.
- `explain` returns the estimated plan via `SET SHOWPLAN_XML ON`.
- Table stats are an exact `COUNT_BIG(*)`; slow-query (plan cache) stats are not offered.
- `list_catalogs` lists the warehouses / SQL endpoints visible on the endpoint (`sys.databases`).

## Licence

Apache-2.0
