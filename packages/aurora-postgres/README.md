# datalic-aurora-postgres

Aurora PostgreSQL connector, a thin package over the shared datalic-postgresql driver.

Its code and settings are in [`datalic-postgresql`](../postgresql); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_aurora_postgres import AuroraPostgresConnector

db = AuroraPostgresConnector({...})  # settings: see datalic-postgresql
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `aurora-postgres`.


## Licence

Apache-2.0
