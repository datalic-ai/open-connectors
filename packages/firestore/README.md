# datalic-firestore

Read-only Google Cloud Firestore connector with structured queries, aggregations, and sampled schema inference.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_firestore import FirestoreConnector

db = FirestoreConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `firestore`.

## Connection fields

| Key | Type | Default | Required | Secret | Meaning |
|-----|------|---------|----------|--------|---------|
| `project_id` | str | from credentials / ADC | yes (unless in the credentials) | no | GCP project id |
| `database` | str | `(default)` | no | no | Firestore database id |
| `credentials_json` | str / dict | unset | one of these or ADC | **yes** | service-account key JSON |
| `credentials_path` | str | unset | | no (a path; the file it names is the secret) | path to a service-account key file |
| `access_token` | str | unset | | **yes** | user OAuth access token ("Sign in with Google", scope `datastore` or `cloud-platform`); needs `project_id`; the host refreshes it |
| `emulator_host` | str | unset | no | no | `host:port` of a Firestore emulator; routes only this client (no process-wide env change) |
| `sample_size` | int | `100` | no | no | documents sampled by `describe_table` |
| `analyze_scan_limit` | int | `5000` | no | no | max values read by `analyze_column` for distinct / top-N / stddev |

With no credentials fields, Application Default Credentials are used.

## Query shape (what the model writes)

```json
{"collection": "<collection path>",
 "collection_group": false,
 "where": [["<field>", "==", "<value>"], ["<numeric_field>", ">=", 10]],
 "order_by": [["<numeric_field>", "desc"]],
 "limit": 50, "offset": 0,
 "select": ["<field>", "<map_field>.<key>"]}
```

- `where`: a list (all must match) or a composite `{"or": [...]}` / `{"and": [...]}`.
  Operators: `== != < <= > >= array-contains array-contains-any in not-in`.
- `aggregate` instead of rows: `{"<alias>": {"count": null}, "<alias2>": {"sum": "<field>"}, "<alias3>": {"avg": "<field>"}}`
  (≤ 5; runs over the whole filtered query — `max_rows` never caps it).
- Subcollections: `"collection": "<collection>/<doc id>/<sub>"`; all subcollections
  with one id: `"collection": "<sub>", "collection_group": true` (rows carry `_path`).
- Result rows carry the document id in `_id`. Timestamps → ISO-8601, bytes → base64,
  references → path, geopoints → `{latitude, longitude}`.

## Limitations

- Native mode only (Datastore mode has a different API).
- No GROUP BY / JOIN in Firestore: breakdowns are one aggregate query per value, or rows grouped by the caller.
- Inequality filters across fields and some sorts need composite indexes; the service error is surfaced as-is.

## Licence

Apache-2.0
