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

## Connection fields

| Key | Type | Default | Required | Secret | Meaning |
|-----|------|---------|----------|--------|---------|
| `endpoint` | str | — | yes (or `connection_string`) | no | `https://<account>.documents.azure.com:443/` |
| `key` | str | — | yes (or `connection_string`) | **yes** | account key — use a **read-only key** |
| `connection_string` | str | unset | alternative | **yes** | `AccountEndpoint=...;AccountKey=...;` |
| `database` | str | — | yes | no | database id |
| `container` | str | unset | no | no | default container for plain-string queries |
| `verify_tls` | bool | `true` | no | no | TLS certificate verification (off only for local emulators) |
| `endpoint_discovery` | bool | `true` | no | no | `false` pins every request to `endpoint` (emulators, private endpoints) |
| `sample_size` | int | `100` | no | no | items sampled by `describe_table` |
| `analyze_scan_limit` | int | `10000` | no | no | max values read when `analyze_column` must fall back to a scan |

## Query shape (what the model writes)

```json
{"container": "<container>",
 "query": "SELECT TOP 50 c.id, c.<field> FROM c WHERE c.<field> = @v ORDER BY c.<numeric_field> DESC",
 "parameters": [{"name": "@v", "value": "<value>"}],
 "partition_key": "<optional: target one partition>"}
```

A plain string is accepted when the connection config names a default
`container`. `SELECT VALUE` scalars come back as rows `{"value": ...}`.
System properties `_rid/_self/_etag/_attachments/_lsn` are dropped; `_ts` kept.

## Limitations

- NoSQL API only (not MongoDB / Cassandra / Gremlin / Table APIs).
- No `count_query`: wrapping arbitrary `VALUE`/`TOP`/`GROUP BY` queries in a count is not reliable in Cosmos SQL.
- db-core currently classifies `cosmosdb` as SQL; until it gets its own query-language token the engine receives the generic SQL authoring note instead of this package's.

## Licence

Apache-2.0
