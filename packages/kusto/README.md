# datalic-kusto

Read-only KQL queries.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_kusto import KustoConnector

db = KustoConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `kusto`.

## Connection fields

| Field | Type | Required | Notes |
|---|---|---|---|
| `cluster` | string | yes | Cluster URL, e.g. `https://mycluster.westeurope.kusto.windows.net` (a Fabric KQL database: its Query URI) |
| `database` | string | yes | Database name |
| `auth` | `azcli` \| `app` \| `token` \| `none` | no | How to sign in. Default `azcli`; `none` for the emulator (default for a localhost cluster) |
| `tenant_id` | string | no | `app`: the Microsoft Entra tenant id |
| `client_id` | string | no | `app`: the application (client) id |
| `client_secret` | string | no | `app`: the application's client secret |
| `access_token` | string | no | `token`: a Microsoft Entra access token for the cluster (expires after about an hour) |
| `timeout` | int | no | Server timeout per query, in seconds (default 60) |

- `azcli` uses this computer's `az login` (Azure CLI). Run `az login` first.
- `app` signs in as an app registration (service principal).
- The signed-in identity needs the **Database Viewer** role on the database.

## Limitations

- Access policies (column masks, row filters) are not enforced by this driver;
  a governed connection on `kusto` is refused (fail closed).
- Stored functions and external tables are not listed as objects (query them by
  name in KQL).
- Paging uses `take` and skips rows on the client; deep pages read more rows.

## Licence

Apache-2.0
