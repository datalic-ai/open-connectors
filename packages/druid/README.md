# datalic-druid

Read-only Druid SQL over the HTTP API: datasources, columns, segments stats, profiling.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_druid import DruidConnector

db = DruidConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `druid`.

## Settings

The settings the code reads: `context`, `host`, `password`, `port`, `schema`, `scheme`, `timeout_seconds`, `user`, `username`, `verify_ssl`.

## Licence

Apache-2.0
