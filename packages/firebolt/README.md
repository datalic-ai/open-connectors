# datalic-firebolt

Read-only Firebolt cloud data warehouse connector: databases, schemas, tables, profiling.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_firebolt import FireboltConnector

db = FireboltConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `firebolt`.

## Settings

The settings the code reads: `account_name`, `api_endpoint`, `client_id`, `client_secret`, `database`, `engine_name`, `schema`, `timeout_seconds`.

## Licence

Apache-2.0
