# datalic-couchbase

Read-only SQL++ (N1QL) connector over the Couchbase query and management REST APIs.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_couchbase import CouchbaseConnector

db = CouchbaseConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `couchbase`.

## Connection fields

| Key | Type | Default | Required | Secret | Meaning |
|---|---|---|---|---|---|
| `host` | str | `localhost` | yes (unless URLs given) | no | Cluster node / Capella endpoint host |
| `tls` | bool | `false` | no | no | `https` + TLS ports 18093 / 18091 |
| `query_port` | int | `8093` (`18093` TLS) | no | no | Query Service port |
| `mgmt_port` | int | `8091` (`18091` TLS) | no | no | Cluster management port |
| `query_url` / `mgmt_url` | str | — | no | no | Full base URLs; override host/port/tls |
| `username` | str | — | yes | no | RBAC user |
| `password` | str | — | yes | yes | RBAC password |
| `bucket` | str | — | no | no | Limit listing to one bucket; default bucket for bare names |
| `scope` | str | `_default` | no | no | Default scope for bare collection names |
| `sample_size` | int | `100` | no | no | Documents sampled by `describe_table` |
| `scan_consistency` | str | `not_bounded` | no | no | `not_bounded` or `request_plus` |
| `timeout_seconds` | int | `30` | no | no | Query timeout (sent as the request `timeout`) |
| `verify_tls` | bool | `true` | no | no | Verify the server certificate |

## Limitations

- SQL++ has no random sampling clause; `sample()` returns the first documents.
- `describe_table` / `sample` need an index the scan can use (a primary index
  is simplest) on servers older than 7.6.
- Per-collection disk size is not exposed by the REST API; `get_table_stats`
  reports the exact document count only.

## Licence

Apache-2.0
