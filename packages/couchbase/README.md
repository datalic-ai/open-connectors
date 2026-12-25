# datalic-couchbase

Read-only SQL++ (N1QL) connector over the Couchbase query and management REST APIs.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_couchbase import CouchbaseConnector

db = CouchbaseConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `couchbase`.

## Settings

The settings the code reads: `bucket`, `host`, `mgmt_port`, `mgmt_url`, `password`, `query_port`, `query_url`, `sample_size`, `scan_consistency`, `scope`, `timeout_seconds`, `tls`, `user`, `username`, `verify_tls`.

## Licence

Apache-2.0
