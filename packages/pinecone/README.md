# datalic-pinecone

Vector search, index/namespace discovery, and governed reads.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_pinecone import PineconeConnector

db = PineconeConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `pinecone`.

## Settings

The settings the code reads: `api_key`, `describe_sample_size`, `source_tag`.

## Licence

Apache-2.0
