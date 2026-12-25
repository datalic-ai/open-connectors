# datalic-azuretable

Read-only entity reads (point get, partition, OData-filtered query) over Azure Table Storage.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_azuretable import AzureTableConnector

db = AzureTableConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `azuretable`.

## Connection fields

Give **one** of these credential forms:

| Field | Meaning |
|---|---|
| `connection_string` | A storage connection string (`DefaultEndpointsProtocol=…;AccountName=…;AccountKey=…` or `…;SharedAccessSignature=…`) |
| `account_name` + `sas_token` | Account name and a SAS token (preferred for read-only) |
| `account_name` + `account_key` | Account name and key (full access — avoid) |
| `account_url` | Optional endpoint override (`https://<acct>.table.core.windows.net`, Cosmos DB `https://<acct>.table.cosmos.azure.com`) |

## Read-only credentials

Best: a **SAS token limited to read + list/query** on the Table service:

```bash
az storage account generate-sas --account-name <acct> --services t \
  --resource-types sco --permissions rl --expiry 2027-01-01T00:00Z --https-only
```

Or, with Microsoft Entra ID, assign **Storage Table Data Reader** to the
identity Datalic uses. Both deny inserts, updates, deletes and table
creation server-side. The connector's read guard is a second layer: it
refuses entity writes, transactions and table admin, and lexes the OData
filter, refusing function calls, `@`parameters, `$`options and any unknown
character.

## Query shape (`execute`)

```json
{"table": "carts", "partition_key": "denver", "row_key": "cust-0003"}
{"table": "carts", "partition_key": "denver"}
{"table": "carts", "filter": "Items ge 4 and Status ne 'abandoned'", "select": ["Items", "Status"]}
{"table": "carts", "filter": "Opened ge datetime'2026-11-03T00:00:00Z'"}
{"table": "inventory", "partition_key": "TENT-4P", "filter": "Qty gt 16"}
{"table": "sessions", "limit": 20}
```

Rows are `PartitionKey`, `RowKey`, `Timestamp`, then the other properties.
Refusals raise `AzureTableWriteRefused` (a `ValueError`).

## Other methods

`list_tables`, `describe_table` (system properties + properties seen in a
200-entity sample), `sample`, `read_rows` (PartitionKey/RowKey order, sliced
from the first 10 000 entities), `analyze_column(table, column,
where_clause=None, top_n=10, schema=None)` (profiles one property over up to
2 000 entities; `where_clause` is an OData filter), `introspect_scope`,
`authoring_guidance`.

## Licence

Apache-2.0
