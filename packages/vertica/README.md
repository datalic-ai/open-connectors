# datalic-vertica

Read-only Vertica connector: v_catalog, v_monitor, read-only sessions.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_vertica import VerticaConnector

db = VerticaConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `vertica`.

## Connection fields

| Field | Required | Default | Notes |
|---|---|---|---|
| `host` | yes | `localhost` |  |
| `port` | no | `5433` |  |
| `database` | yes |  |  |
| `username` / `user` | yes |  |  |
| `password` | yes |  |  |
| `schema` | no | `public` | default schema |
| `search_path` | no |  | comma-separated schemas set on the session |
| `tlsmode` | no |  | `disable` / `require` / `verify-ca` / `verify-full` |
| `workload` | no |  | workload name for routing |
| `connect_timeout` | no | `10` | seconds |

## Licence

Apache-2.0
