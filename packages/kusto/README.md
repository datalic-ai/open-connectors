# datalic-kusto

Read-only KQL queries.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_kusto import KustoConnector

db = KustoConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `kusto`.

## Settings

The settings the code reads: `access_token`, `auth`, `client_id`, `client_secret`, `cluster`, `database`, `host`, `tenant_id`, `timeout`, `url`.

## Licence

Apache-2.0
