# datalic-tdengine

Read-only TDengine SQL over REST: super tables, tags, time windows.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_tdengine import TDengineConnector

db = TDengineConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `tdengine`.

## Settings

The settings the code reads: `database`, `host`, `password`, `port`, `timeout`, `token`, `url`, `user`, `username`, `verify_tls`.

## Licence

Apache-2.0
