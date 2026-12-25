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

## Settings

The settings the code reads: `host`, `password`, `port`, `routing_queue`, `schema`, `timeout_seconds`, `tls`, `token`, `user`, `username`, `verify_ssl`.

## Licence

Apache-2.0
