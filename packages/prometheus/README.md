# datalic-prometheus

Read-only PromQL: metrics, labels, instant and range queries.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_prometheus import PrometheusConnector

db = PrometheusConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `prometheus`.

## Connection fields

| Field | Required | Default | Meaning |
|---|---|---|---|
| `url` | yes | `http://localhost:9090` | Prometheus base URL (or a reverse proxy in front of it) |
| `username` / `password` | no | — | HTTP basic auth (for a proxy / `--web.config.file` basic auth) |
| `bearer_token` | no | — | Sent as `Authorization: Bearer …` (takes precedence over basic auth) |
| `path_prefix` | no | `""` | Extra path in front of `/api/v1/...` (e.g. `--web.route-prefix`) |
| `lookback` | no | `1h` | Window used to find metric names and series for the catalog |
| `timeout` | no | `30` | Seconds per HTTP request |
| `verify_tls` | no | `true` | Verify the server certificate |

## Read-only credentials

PromQL cannot write, but the same port can serve admin endpoints. The connector
only ever calls a fixed list of GET paths (`/api/v1/query`, `query_range`,
`series`, `labels`, `label/<name>/values`, `metadata`, `status/buildinfo`);
caller input never chooses the path. On the server side:

1. Do **not** start Prometheus with `--web.enable-admin-api`,
   `--web.enable-lifecycle` or `--web.enable-remote-write-receiver` on the
   endpoint Datalic uses.
2. Put basic auth (`--web.config.file` with `basic_auth_users`) or a reverse
   proxy in front, and give Datalic a dedicated user. A proxy can further allow
   only `GET /api/v1/(query|query_range|series|labels|label/.*/values|metadata|status/buildinfo)`.

## Query shapes (`execute`)

| Shape | Meaning |
|---|---|
| `"sum by (job) (up)"` | Instant query at the server's now |
| `{"query": "<promql>", "time": "<unix s or RFC 3339>"}` | Instant query at a time |
| `{"query": "<promql>", "start": "…", "end": "…", "step": "1m"}` | Range query |

Rows carry series labels as columns plus `timestamp` (RFC 3339) and `value`
(float; NaN/Inf become null). Any other request key (`path`, `endpoint`,
`method`, …) is refused, and the expression is lexed (PromQL characters only,
balanced brackets, closed strings, ≤ 8000 chars) before anything is sent.

## Catalog mapping

| Datalic | Prometheus |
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
