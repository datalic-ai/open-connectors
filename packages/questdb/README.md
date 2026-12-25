# datalic-questdb

Read-only time-series SQL connector over the QuestDB HTTP API.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_questdb import QuestDBConnector

db = QuestDBConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `questdb`.

## Settings

The settings the code reads: `database`, `host`, `password`, `port`, `timeout_seconds`, `tls`, `token`, `url`, `user`, `username`, `verify_tls`.

## Licence

Apache-2.0
