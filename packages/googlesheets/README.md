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

## Connection fields

| Key | Type | Default | Required | Secret | Meaning |
|-----|------|---------|----------|--------|---------|
| `spreadsheet_ids` | list | unset | unless `discover` is on | no | spreadsheet ids (from the sheet URL `/d/<id>/`) — a list, one id per entry |
| `discover` | bool | `false` | no | no | also list every spreadsheet the credentials can see (adds the Drive metadata read-only scope) |
| `access_token` | str | unset | one credential is required | **yes** | user OAuth access token ("Sign in with Google"); the host refreshes it (`token` is accepted too) |
| `refresh_token` | str | unset | no | **yes** | lets the connector refresh the access token itself (with `client_id` + `client_secret`) |
| `client_id` | str | unset | no | no | OAuth client id, only with `refresh_token` |
| `client_secret` | str | unset | no | **yes** | OAuth client secret, only with `refresh_token` |
| `service_account_info` | dict | unset | | **yes** | service-account key JSON (share each sheet with it as Viewer) |
| `service_account_file` | str | unset | | no (a path; the file it names is the secret) | path to a service-account key file |
| `header_row` | str | `auto` | no | no | `auto` (detect), `none`, or a 1-based row number |
| `max_spreadsheets` | int | `50` | no | no | cap on spreadsheets per connection |
| `max_cells` | int | `2000000` | no | no | sheets larger than this are skipped |

Table names: the sheet title (sanitised) for one spreadsheet,
`<spreadsheet>__<sheet>` when several are connected. Chart / object sheets
are skipped; sheets above `max_cells` (default 2,000,000) are skipped.

## Licence

Apache-2.0
