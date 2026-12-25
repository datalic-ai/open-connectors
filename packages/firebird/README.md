# datalic-firebird

Read-only Firebird 3+ connector: RDB$ catalog, MON$ monitoring, read-only transactions.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_firebird import FirebirdConnector

db = FirebirdConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `firebird`.

## Connection fields

| Field | Required | Default | Notes |
|---|---|---|---|
| `host` | no |  | empty = local / embedded |
| `port` | no | `3050` |  |
| `database` | yes |  | path or alias on the server |
| `username` / `user` | yes |  |  |
| `password` | yes |  |  |
| `role` | no |  | SQL role to connect with |
| `charset` | no | `UTF8` |  |
| `client_library` | no |  | path to `libfbclient` if it is not on the loader path |

## Licence

Apache-2.0
