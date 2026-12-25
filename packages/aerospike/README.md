# datalic-aerospike

Read-only record reads (get, batch get, secondary-index query, scan).

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_aerospike import AerospikeConnector

db = AerospikeConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `aerospike`.

## Connection fields

| Field | Required | Meaning |
|---|---|---|
| `hosts` / `host` | yes | Seed node(s): `"10.0.0.1,10.0.0.2:3100"` or a list |
| `port` | no | Default port for hosts without one (default `3000`) |
| `namespace` | no | Default namespace; without it, sets are listed as `namespace.set` |
| `username` / `password` | no | Enterprise Edition security credentials |
| `tls_name` | no | Enables TLS with this TLS name |
| `timeout` | no | Read timeout in seconds (default 10) |

## Read-only credentials

Aerospike **Enterprise Edition** with security enabled:

```
asadm -e "enable; manage acl create user datalic password <pw> roles read"
```

(`read` can read every namespace; use a custom role with
`read.<namespace>` or `read.<namespace>.<set>` to narrow it). The built-in
`read` role cannot write, truncate, run UDFs or manage users.

**Community Edition has no access control** — every client can write. Use a
network-restricted read replica / XDR destination for Datalic, and rely on the
connector's read guard, which refuses put, remove, operate, UDF apply,
background queries, info commands, truncate, user admin and filter
expressions before they reach the client. Info commands are only ever composed
by the connector from a fixed allowlist (`namespaces`, `sets/<ns>`, `build`,
`sindex-list:ns=<ns>`).

## Query shape (`execute`)

```json
{"set": "carts", "key": "cust-0001"}
{"set": "carts", "keys": ["cust-0001", "cust-0002"]}
{"set": "carts", "where": {"bin": "store", "equals": "denver"}, "bins": ["status", "total"]}
{"set": "carts", "where": {"bin": "items", "between": [4, 5]}}
{"namespace": "test", "set": "inventory", "limit": 50}
```

`where` needs a secondary index on the bin (`describe_table` shows which
bins have one). Rows are `key` (the stored user key, or `digest:<hex>`) plus
one field per bin. Refusals raise `AerospikeWriteRefused` (a `ValueError`).

## Other methods

`list_tables` (sets with object counts), `describe_table` (bins seen in a
200-record sample + secondary indexes), `sample`, `read_rows` (scan order,
sliced from the first 10 000 records; no sort), `analyze_column(table, column,
where_clause=None, top_n=10, schema=None)` (profiles one bin over up to 2 000
records; `where_clause` is a JSON `where` predicate; `schema` is the
namespace), `get_version`, `introspect_scope`, `authoring_guidance`.

## Licence

Apache-2.0
