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

## Settings

The settings the code reads: `compression`, `database`, `encryption`, `host`, `password`, `port`, `schema`, `user`, `username`, `websocket_sslopt`.

## Licence

Apache-2.0
