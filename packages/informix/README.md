# datalic-informix

Read-only IBM Informix connector over DRDA (ibm_db, no Client SDK).

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_informix import InformixConnector

db = InformixConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `informix`.

## Settings

The settings the code reads: `database`, `host`, `page_size`, `password`, `port`, `schema`, `ssl`, `ssl_server_certificate`, `user`, `username`.

## Licence

Apache-2.0
