# datalic-couchdb

Read-only CouchDB connector: Mango finds, view reads, stats and column profiling.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_couchdb import CouchDBConnector

db = CouchDBConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `couchdb`.

## Settings

The settings the code reads: `analyze_max_docs`, `database`, `databases`, `host`, `password`, `port`, `sample_size`, `server_name`, `ssl`, `timeout`, `url`, `user`, `username`, `verify_ssl`.

## Licence

Apache-2.0
