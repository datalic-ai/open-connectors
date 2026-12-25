# datalic-exasol

Read-only Exasol connector: EXA_ALL catalog, session and audit views.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_exasol import ExasolConnector

db = ExasolConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `exasol`.

## Connection fields

| Field | Required | Default | Notes |
|---|---|---|---|
| `host` | yes | `localhost` |  |
| `port` | no | `8563` |  |
| `username` / `user` | yes |  |  |
| `password` | yes |  |  |
| `schema` | no | the user name, upper-cased | default schema |
| `database` | no | `EXASOL` | display name only (one database per cluster) |
| `encryption` | no | `true` | TLS |
| `websocket_sslopt` | no |  | passed to `pyexasol` (e.g. certificate checks) |
| `compression` | no | `false` |  |

## Licence

Apache-2.0
