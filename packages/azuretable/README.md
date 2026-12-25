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

## Settings

The settings the code reads: `account_key`, `account_name`, `account_url`, `connection_string`, `sas_token`.

## Licence

Apache-2.0
