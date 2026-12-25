# datalic-kdb

Read-only q select / exec over IPC (PyKX).

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_kdb import KdbConnector

db = KdbConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `kdb`.

## Settings

The settings the code reads: `host`, `licensed`, `password`, `port`, `timeout`, `tls`, `username`.

## Licence

Apache-2.0
