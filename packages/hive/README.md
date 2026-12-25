# datalic-hive

Read-only HiveServer2 family connector (Hive, Spark Thrift Server, optional Spark Connect).

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_hive import HiveConnector

db = HiveConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `hive`.

## Settings

The settings the code reads: `auth`, `configuration`, `database`, `host`, `kerberos_service_name`, `password`, `port`, `schema`, `ssl_cert`, `token`, `transport`, `transport_mode`, `use_ssl`, `user`, `username`.

## Licence

Apache-2.0
