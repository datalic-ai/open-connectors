# datalic-arangodb

Read-only AQL connector: collections, graphs, sampling, column profiles.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_arangodb import ArangoDBConnector

db = ArangoDBConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `arangodb`.

## Settings

The settings the code reads: `database`, `endpoint`, `host`, `jwt`, `password`, `port`, `sample_size`, `ssl`, `timeout_seconds`, `tls`, `token`, `url`, `user`, `username`, `verify_ssl`.

## Licence

Apache-2.0
