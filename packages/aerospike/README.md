# datalic-aerospike

Read-only record reads (get, batch get, secondary-index query, scan).

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_aerospike import AerospikeConnector

db = AerospikeConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `aerospike`.

## Settings

The settings the code reads: `database`, `host`, `hosts`, `namespace`, `password`, `port`, `timeout`, `tls`, `tls_name`, `user`, `username`.

## Licence

Apache-2.0
