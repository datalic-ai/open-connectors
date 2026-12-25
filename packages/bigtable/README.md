# datalic-bigtable

Read-only row-key reads (get, prefix, range scans) over Google Cloud Bigtable.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_bigtable import BigtableConnector

db = BigtableConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `bigtable`.

## Connection fields

| Field | Required | Meaning |
|---|---|---|
| `project` | yes | GCP project id |
| `instance` | yes | Bigtable instance id |
| `credentials_json` | no | Service-account key (JSON string or dict). Omit to use Application Default Credentials |
| `emulator_host` | no | `host:port` of a Bigtable emulator (tests / local dev) |

## Read-only credentials

Create a service account with **only** `roles/bigtable.reader` on the instance
(it can list tables and read rows; it cannot mutate rows or change tables):

```bash
gcloud iam service-accounts create datalic-reader
gcloud bigtable instances add-iam-policy-binding <instance> \
  --member=serviceAccount:datalic-reader@<project>.iam.gserviceaccount.com \
  --role=roles/bigtable.reader
gcloud iam service-accounts keys create key.json --iam-account=datalic-reader@<project>.iam.gserviceaccount.com
```

The connector's read guard is a second layer: it refuses mutation, delete and
admin requests before they reach the client.

## Query shape (`execute`)

One JSON object (dict or JSON string):

```json
{"table": "carts", "row_key": "store#denver#cust#0003"}
{"table": "carts", "row_keys": ["store#denver#cust#0003", "store#boulder#cust#0001"]}
{"table": "carts", "prefix": "store#denver#", "columns": ["cart:status", "cart:total"]}
{"table": "inventory", "start": "sku#TENT", "end": "sku#TENU", "limit": 50}
{"table": "sessions", "limit": 20}
```

`start` is inclusive, `end` exclusive. Each result row is `row_key` plus one
`family:qualifier` field with the latest cell value (UTF-8 text stays text,
8-byte non-text values are read as big-endian int64 counters, other bytes come
back as `0x…` hex). Anything else — `set_cell`, `delete_from_row`,
`check_and_mutate`, `read_modify_write`, admin/IAM keys, unknown keys,
nested objects — is refused (`BigtableWriteRefused`, a `ValueError`).

## Other methods

`list_tables`, `describe_table` (row key + qualifiers seen in a 200-row sample;
families without sampled cells show as `family:*`), `sample`, `read_rows`
(row-key order; no offset, pages are sliced from the first 10 000 rows),
`analyze_column(table, column, where_clause=None, top_n=10, schema=None)`
(profiles one `family:qualifier` over up to 2 000 rows; `where_clause` is a
row-key prefix or `{"prefix"|"start"|"end"}` JSON), `introspect_scope`,
`authoring_guidance`.

## Licence

Apache-2.0
