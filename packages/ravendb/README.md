# datalic-ravendb

Read-only RavenDB connector: RQL reads, stats and column profiling.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_ravendb import RavenDBConnector

db = RavenDBConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `ravendb`.

## Settings

The settings the code reads: `analyze_max_docs`, `ca_path`, `certificate_path`, `database`, `host`, `key_path`, `port`, `sample_size`, `timeout`, `url`, `verify_ssl`.

## Licence

Apache-2.0
