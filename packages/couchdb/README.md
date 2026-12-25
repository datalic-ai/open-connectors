# datalic-couchdb

Read-only CouchDB connector: Mango finds, view reads, stats and column profiling.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_couchdb import CouchDBConnector

db = CouchDBConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `couchdb`.

## Connection fields

| Key | Type | Default | Required | Secret | Meaning |
|---|---|---|---|---|---|
| `url` | str | — | one of url/host | no | Base URL, e.g. `https://couch.example.com:6984` |
| `host` | str | `localhost` | — | no | Used when `url` is absent |
| `port` | int | `5984` | — | no | Used when `url` is absent |
| `ssl` | bool | `false` | — | no | `https` when building from host/port |
| `username` | str | — | no | no | Basic-auth user |
| `password` | str | — | no | **yes** | Basic-auth password |
| `database` | str | — | no | no | Default database when a request omits `"database"` |
| `databases` | list[str] | — | no | no | Databases to expose. Required for non-admin users: CouchDB 3 restricts `/_all_dbs` to server admins |
| `verify_ssl` | bool \| str | `true` | no | no | TLS verification, or a CA-bundle path |
| `timeout` | float | `30` | no | no | Seconds per HTTP call |
| `sample_size` | int | `100` | no | no | Documents sampled by `describe_table` |
| `analyze_max_docs` | int | `10000` | no | no | Cap on documents read by `analyze_column` |

## Limitations

- No `count_query`: Mango cannot count, and a count view would have to be saved.
- `sample()` returns the first documents in `_id` order (no random sampling).
- No editable grid, write-back or vector search (read-only connector).

## Licence

Apache-2.0
