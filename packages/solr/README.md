# datalic-solr

Read-only search, JSON facets and dense-vector kNN.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_solr import SolrConnector

db = SolrConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `solr`.

## Settings

The settings the code reads: `collections`, `host`, `password`, `port`, `scheme`, `timeout`, `token`, `unique_key`, `url`, `username`, `vector_field`, `verify_tls`.

## Licence

Apache-2.0
