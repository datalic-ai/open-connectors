# datalic-qdrant

Vector similarity search, metadata paging, and payload filtering.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_qdrant import QdrantConnector

db = QdrantConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `qdrant`.

## Settings

The settings the code reads: `allow_writes`, `api_key`, `grpc_port`, `host`, `https`, `port`, `prefer_grpc`, `prefix`, `timeout`, `url`.

## Licence

Apache-2.0
