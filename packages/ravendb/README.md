# datalic-ravendb

Read-only RavenDB connector: RQL reads, stats and column profiling.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_ravendb import RavenDBConnector

db = RavenDBConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `ravendb`.

## Connection fields

| Key | Type | Default | Required | Secret | Meaning |
|---|---|---|---|---|---|
| `url` | str | — | one of url/host | no | Node URL, e.g. `https://a.example.ravendb.cloud` |
| `host` | str | `localhost` | — | no | Used when `url` is absent |
| `port` | int | `8080` | — | no | Used when `url` is absent |
| `database` | str | — | **yes** | no | Database to read |
| `certificate_path` | str | — | for secured servers | **yes** (file) | Client certificate (PEM) |
| `key_path` | str | — | if the key is separate | **yes** (file) | Private key (PEM) |
| `ca_path` | str | — | no | no | CA bundle to verify the server |
| `verify_ssl` | bool | `true` | no | no | TLS verification when no `ca_path` |
| `timeout` | float | `30` | no | no | Seconds per HTTP call |
| `sample_size` | int | `100` | no | no | Documents sampled by `describe_table` |
| `analyze_max_docs` | int | `10000` | no | no | Cap for filtered `analyze_column` scans |

## Limitations

- JavaScript projections and `declare function` are refused even though
  RavenDB runs them read-only — the guard does not vouch for JavaScript.
- No explain, index listing, editable grid, write-back or vector search.

## Licence

Apache-2.0
