# datalic-spanner

Read-only Google Cloud Spanner connector (GoogleSQL and PostgreSQL-interface databases).

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_spanner import SpannerConnector

db = SpannerConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `spanner`.

## Settings

The settings the code reads: `access_token`, `database`, `database_role`, `emulator_host`, `instance`, `project`, `service_account_file`, `service_account_info`.

## Licence

Apache-2.0
