# datalic-milvus

Vector similarity search and scalar reads over Milvus collections (also covers Zilliz Cloud).

**It only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_milvus import MilvusConnector

db = MilvusConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `milvus`.

## Settings

The settings the code reads: `db_name`, `host`, `password`, `port`, `scheme`, `timeout`, `token`, `uri`, `user`, `username`.

## Licence

Apache-2.0
