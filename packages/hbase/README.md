# datalic-hbase

Read-only row-key reads (get, prefix, range scans) over Apache HBase via its Thrift gateway.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_hbase import HBaseConnector

db = HBaseConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `hbase`.

## Connection fields

| Field | Required | Meaning |
|---|---|---|
| `host` | yes | Thrift gateway host (default `127.0.0.1`) |
| `port` | no | Thrift port (default `9090`) |
| `namespace` | no | Default namespace for `list_tables` / unqualified names |
| `transport` | no | `buffered` (default) or `framed` — must match the Thrift server |
| `protocol` | no | `binary` (default) or `compact` — must match the Thrift server |
| `timeout` | no | Seconds (default 30) |

## Read-only credentials

Thrift v1 carries no per-user credentials of its own, so make the gateway
itself read-only and restrict its HBase identity:

1. Start a dedicated Thrift gateway for Datalic in read-only mode:
   `hbase thrift start -ro` (or `hbase.thrift.readonly=true` in its
   `hbase-site.xml`). Every mutation RPC is then rejected server-side.
2. With HBase security on, run that gateway as a principal that has only
   read access: `grant 'datalic', 'R', '@<namespace>'` (or per table).
3. Expose the gateway only on a private network / tunnel.

The connector's read guard is a further layer: it refuses puts, deletes,
counters, admin calls and any filter not on its read-only allowlist.

## Query shape (`execute`)

```json
{"table": "carts", "row_key": "store#denver#cust#0003"}
{"table": "carts", "row_keys": ["store#denver#cust#0003", "store#boulder#cust#0001"]}
{"table": "carts", "prefix": "store#seattle#",
 "filter": "SingleColumnValueFilter('cart', 'status', =, 'binary:abandoned', true, true)"}
{"table": "inventory", "start": "sku#TENT", "end": "sku#TENU", "columns": ["stock:qty"]}
{"table": "retail:sessions", "limit": 20}
```

Allowed filters: KeyOnlyFilter, FirstKeyOnlyFilter, PrefixFilter,
ColumnPrefixFilter, MultipleColumnPrefixFilter, ColumnCountGetFilter,
PageFilter, ColumnPaginationFilter, InclusiveStopFilter, TimestampsFilter,
RowFilter, FamilyFilter, QualifierFilter, ValueFilter, DependentColumnFilter,
SingleColumnValueFilter, SingleColumnValueExcludeFilter, ColumnRangeFilter,
combined with AND / OR / SKIP / WHILE. Filters apply to scans only.

Result rows are `row_key` plus `family:qualifier` fields (same decoding as the
Bigtable connector). Refusals raise `HBaseWriteRefused` (a `ValueError`).

## Other methods

`list_tables(schema=<namespace>)`, `describe_table`, `sample`, `read_rows`
(row-key order, sliced from the first 10 000 rows), `analyze_column(table,
column, where_clause=None, top_n=10, schema=None)` (profiles one
`family:qualifier` over up to 2 000 rows; `where_clause` is a row-key prefix or
`{"prefix"|"start"|"end"|"filter"}` JSON; `schema` is the namespace),
`introspect_scope`, `authoring_guidance`.

## Licence

Apache-2.0
