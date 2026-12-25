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

## Settings

The settings the code reads: `connect_timeout`, `database`, `host`, `password`, `port`, `schema`, `search_path`, `tlsmode`, `user`, `username`, `workload`.

## Licence

Apache-2.0
