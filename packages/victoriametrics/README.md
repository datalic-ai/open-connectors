# datalic-victoriametrics

Read-only MetricsQL: metrics, labels, instant and range queries.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_victoriametrics import VictoriaMetricsConnector

db = VictoriaMetricsConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `victoriametrics`.

## Connection fields

| Field | Required | Default | Meaning |
|---|---|---|---|
| `url` | yes | `http://localhost:8428` | Single-node URL, or `http://vmselect:8481` for a cluster (or a vmauth proxy) |
| `tenant` | cluster only | — | `<accountID>` or `<accountID>:<projectID>`; paths become `/select/<tenant>/prometheus/api/v1/...` |
| `username` / `password` | no | — | HTTP basic auth (for a proxy / `--web.config.file` basic auth) |
| `bearer_token` | no | — | Sent as `Authorization: Bearer …` (takes precedence over basic auth) |
| `lookback` | no | `1h` | Window used to find metric names and series for the catalog |
| `timeout` | no | `30` | Seconds per HTTP request |
| `verify_tls` | no | `true` | Verify the server certificate |

## Read-only credentials

MetricsQL cannot write, but the same port serves `/api/v1/import*`,
`/api/v1/write`, `/api/v1/admin/tsdb/delete_series`, `/snapshot/*` and
`/internal/*`. The connector
only ever calls a fixed list of GET paths (`/api/v1/query`, `query_range`,
`series`, `labels`, `label/<name>/values`, `metadata`, `status/buildinfo`);
caller input never chooses the path. On the server side:

1. Front VictoriaMetrics with **vmauth** and give Datalic a user whose
   `url_map` routes only the read paths, e.g.
   ```yaml
   users:
     - username: datalic_ro
       password: "<secret>"
       url_map:
         - src_paths: ["/api/v1/query", "/api/v1/query_range", "/api/v1/series",
                       "/api/v1/labels", "/api/v1/label/.+/values", "/api/v1/metadata",
                       "/api/v1/status/buildinfo"]
           url_prefix: "http://victoriametrics:8428"
   ```
   In a cluster, point `url_prefix` at `vmselect` only (never `vminsert`).
2. Set `-deleteAuthKey` / `-snapshotAuthKey` / `-forceMergeAuthKey` on the
   server so the admin endpoints need a key Datalic does not have.

## Query shapes (`execute`)

| Shape | Meaning |
|---|---|
| `"sum(rate(x[5m])) by (job)"` | Instant query at the server's now |
| `{"query": "<metricsql>", "time": "<unix s or RFC 3339>"}` | Instant query at a time |
| `{"query": "<metricsql>", "start": "…", "end": "…", "step": "1m"}` | Range query |

Rows carry series labels as columns plus `timestamp` (RFC 3339) and `value`
(float; NaN/Inf become null). Any other request key (`path`, `endpoint`,
`method`, …) is refused, and the expression is lexed (MetricsQL characters only,
balanced brackets, closed strings, ≤ 8000 chars) before anything is sent.

## Catalog mapping

| Datalic | VictoriaMetrics |
|---|---|
| table | metric name |
| columns | label names + `timestamp` + `value` |
| rows (`read_rows`, `sample`) | the metric's current series |
| `count_rows` | number of current series |
| `analyze_column(metric, label)` | series per label value (`count by (label)`) |
| `analyze_column(metric, "value")` | min / max / avg / stddev / distinct / top values of the current samples |

`analyze_column`'s `where_clause` is a label-matcher list: `job="api", zone=~"c.*"`.

## Licence

Apache-2.0
