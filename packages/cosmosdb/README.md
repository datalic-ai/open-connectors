# datalic-cosmosdb

Read-only Azure Cosmos DB for NoSQL connector with a strict Cosmos SQL read guard.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_cosmosdb import CosmosDBConnector

db = CosmosDBConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `cosmosdb`.

## Settings

The settings the code reads: `analyze_scan_limit`, `connection_string`, `container`, `database`, `endpoint`, `endpoint_discovery`, `key`, `sample_size`, `verify_tls`.

## Licence

Apache-2.0
