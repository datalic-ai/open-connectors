# datalic-weaviate

Vector, keyword (BM25), and hybrid search over Weaviate collections.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_weaviate import WeaviateConnector

db = WeaviateConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `weaviate`.

## Settings

The settings the code reads: `allow_writes`, `api_key`, `cluster_url`, `grpc_host`, `grpc_port`, `grpc_secure`, `headers`, `host`, `http_host`, `http_port`, `http_secure`, `port`, `skip_init_checks`, `url`.

## Licence

Apache-2.0
