# datalic-chroma

Vector similarity search and metadata reads over Chroma collections.

**It only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_chroma import ChromaConnector

db = ChromaConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `chroma`.

## Settings

The settings the code reads: `api_key`, `database`, `headers`, `host`, `mode`, `path`, `port`, `ssl`, `tenant`, `url`.

## Licence

Apache-2.0
