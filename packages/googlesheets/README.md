# datalic-googlesheets

Read-only DuckDB SQL over a typed snapshot of spreadsheets (Sheets API, readonly scope).

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_googlesheets import GoogleSheetsConnector

db = GoogleSheetsConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `googlesheets`.

## Settings

The settings the code reads: `access_token`, `client_id`, `client_secret`, `discover`, `header_row`, `max_cells`, `max_spreadsheets`, `memory_limit`, `name`, `refresh_token`, `service_account_file`, `service_account_info`, `spreadsheet_ids`, `threads`, `token`.

## Licence

Apache-2.0
