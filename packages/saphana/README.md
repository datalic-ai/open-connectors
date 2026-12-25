# datalic-saphana

Read-only SAP HANA connector: SYS catalog views, M_ monitoring, read-only transactions.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_saphana import SapHanaConnector

db = SapHanaConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `saphana`.

## Settings

The settings the code reads: `database_name`, `encrypt`, `host`, `password`, `port`, `schema`, `ssl_validate_certificate`, `user`, `username`.

## Licence

Apache-2.0
