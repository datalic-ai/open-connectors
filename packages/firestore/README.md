# datalic-firestore

Read-only Google Cloud Firestore connector with structured queries, aggregations, and sampled schema inference.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_firestore import FirestoreConnector

db = FirestoreConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `firestore`.

## Settings

The settings the code reads: `access_token`, `analyze_scan_limit`, `credentials_json`, `credentials_path`, `database`, `emulator_host`, `project`, `project_id`, `sample_size`.

## Licence

Apache-2.0
