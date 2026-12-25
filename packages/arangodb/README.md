# datalic-arangodb

Read-only AQL connector: collections, graphs, sampling, column profiles.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_arangodb import ArangoDBConnector

db = ArangoDBConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `arangodb`.

## Connection fields

| Key | Type | Default | Required | Secret | Meaning |
|---|---|---|---|---|---|
| `url` | str | — | one of url/host | no | Base URL, e.g. `https://arango.example.com:8529` |
| `host` | str | `localhost` | one of url/host | no | Used when `url` is absent |
| `port` | int | `8529` | no | no | |
| `ssl` | bool | `false` | no | no | `https` when building from host/port |
| `database` | str | `_system` | yes (in practice) | no | Database to read |
| `username` | str | — | no | no | Basic auth user |
| `password` | str | — | no | yes | Basic auth password |
| `token` | str | — | no | yes | JWT; wins over username/password |
| `verify_ssl` | bool | `true` | no | no | TLS certificate verification |
| `timeout_seconds` | float | `30` | no | no | HTTP timeout |
| `sample_size` | int | `100` | no | no | Documents sampled by `describe_table` |

## Limitations

- No writes (by design). No running-query / slow-query listing.
- Paging by `order_by`/`offset` wraps the query in a subquery; a query that
  already returns huge intermediate arrays pays for them.

## Licence

Apache-2.0
