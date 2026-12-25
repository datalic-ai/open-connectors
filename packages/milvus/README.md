# datalic-milvus

Vector similarity search and scalar reads over Milvus collections (also covers Zilliz Cloud).

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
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

The settings the code reads: `db_name`, `host`, `password`, `port`, `read_only`, `scheme`, `timeout`, `token`, `uri`, `user`, `username`.

## Changing data

These run only when you call or set them. They do not ask first:

- `execute` runs writes too when you set `read_only` to `False`. The default is `True`.

## Licence

Apache-2.0
