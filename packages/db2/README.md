# datalic-db2

Read-only IBM Db2 (LUW) connector: SYSCAT catalog, MON_GET monitoring.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_db2 import Db2Connector

db = Db2Connector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `db2`.

## Settings

The settings the code reads: `current_schema`, `database`, `host`, `password`, `port`, `schema`, `ssl`, `ssl_server_certificate`, `user`, `username`.

## Licence

Apache-2.0
