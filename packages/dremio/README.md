# datalic-dremio

Read-only Dremio SQL over Arrow Flight: spaces, sources, views, columns, profiling.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_dremio import DremioConnector

db = DremioConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `dremio`.

## Connection fields

| Field | Required | Default | Notes |
|---|---|---|---|
| `host` | yes | `localhost` | Coordinator host (Dremio Cloud: `data.dremio.cloud`) |
| `port` | no | `32010` | Arrow Flight port (Dremio Cloud: `443`) |
| `tls` | no | `false` | `grpc+tls` when true (required for Dremio Cloud) |
| `verify_ssl` | no | `true` | `false` skips server-certificate checks (TLS only) |
| `user` / `password` | one of | — | Basic auth, exchanged for a bearer token |
| `token` | one of | — | Personal access token (sent as `Bearer <PAT>`) |
| `schema` | no | — | Default dataset path for unqualified names, dotted: `space.folder` |
| `timeout_seconds` | no | `120` | Per-call Flight timeout |
| `routing_queue` | no | — | Workload-management queue for Datalic queries |

## Licence

Apache-2.0
