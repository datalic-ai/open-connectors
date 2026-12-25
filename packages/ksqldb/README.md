# datalic-ksqldb

Read-only pull and bounded push queries over Kafka streams and tables through a ksqlDB server.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_ksqldb import KsqlDBConnector

db = KsqlDBConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `ksqldb`.

## Settings

The settings the code reads: `host`, `password`, `port`, `push_seconds`, `timeout`, `url`, `username`, `verify_tls`.

## Licence

Apache-2.0
