# datalic-hbase

Read-only row-key reads (get, prefix, range scans) over Apache HBase via its Thrift gateway.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_hbase import HBaseConnector

db = HBaseConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `hbase`.

## Settings

The settings the code reads: `host`, `namespace`, `port`, `protocol`, `timeout`, `transport`.

## Licence

Apache-2.0
