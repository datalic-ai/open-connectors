# datalic-timestream

Read-only SQL over Timestream for LiveAnalytics.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_timestream import TimestreamConnector

db = TimestreamConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `timestream`.

## Settings

The settings the code reads: `access_key_id`, `database`, `profile`, `region`, `secret_access_key`, `session_token`.

## Licence

Apache-2.0
