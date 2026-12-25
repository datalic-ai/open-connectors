# datalic-weaviate

Vector, keyword (BM25), and hybrid search over Weaviate collections.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_weaviate import WeaviateConnector

db = WeaviateConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `weaviate`.

## Connection config

```python
from datalic_weaviate import WeaviateConnector

conn = WeaviateConnector({
    "host": "localhost",     # local / docker
    "port": 18080,
    "grpc_port": 50051,
})
await conn.connect()
```

| Key | Type | Default | Meaning |
|---|---|---|---|
| `url` | str | — | Convenience spelling: `http(s)://host:port`, decomposed into the host/port keys below (explicit `host`/`http_host`/`cluster_url` win) |
| `host` | str | `"localhost"` | HTTP + gRPC host (local mode) |
| `port` | int | `8080` | HTTP/REST port (local mode) |
| `grpc_port` | int | `50051` | gRPC port (all modes) |
| `cluster_url` | str | — | Weaviate Cloud (WCD) URL. When set, cloud mode is used and `host`/`port` are ignored |
| `http_host` / `grpc_host` | str | — | Split endpoints (proxies, k8s). Setting either switches to custom mode |
| `http_port` | int | `port` or `8080` | HTTP port in custom mode |
| `http_secure` / `grpc_secure` | bool | `False` | TLS per channel in custom mode |
| `api_key` | str | — | API-key auth (local, cloud, and custom modes) |
| `headers` | dict | — | Extra headers sent with every request (e.g. third-party module keys) |
| `skip_init_checks` | bool | `False` | Skip the client's startup version/ready checks |
| `allow_writes` | bool | `False` | Recognized write ops stop raising `ReadOnlyViolationError` — but writes are still `NotImplementedError` in v1 |

## Query shapes `execute()` accepts

Every query is a dict (or JSON string) with `"op"` and `"collection"`.
A multi-tenant collection also needs `"tenant"` — a missing tenant is an
error that lists the available tenants.

**near_vector** — vector similarity with a caller-supplied vector:

```json
{"op": "near_vector", "collection": "Articles",
 "vector": [0.85, 0.15, 0.05, 0.0], "limit": 3,
 "filters": {"path": "lang", "op": "eq", "value": "en"}}
```

Optional: `offset`, `target_vector` (named vectors), `distance` /
`certainty` (thresholds), `return_properties`, `include_vector`.
Rows: `id` (uuid), `score` (raw distance), `score_kind: "distance"`,
then declared properties.

**bm25** — keyword search:

```json
{"op": "bm25", "collection": "Articles", "query": "hybrid search",
 "query_properties": ["title^2", "body"], "limit": 10}
```

Rows carry `score_kind: "similarity"`.

**hybrid** — the differentiator: BM25 and vector ranking fused with an
alpha weight (0 = pure keyword, 1 = pure vector):

```json
{"op": "hybrid", "collection": "Articles", "query": "vector search",
 "vector": [0.85, 0.15, 0.05, 0.0], "alpha": 0.5, "limit": 4,
 "filters": {"path": "views", "op": "gte", "value": 100}}
```

`vector` is required when `alpha > 0` (the driver never embeds; with
`alpha: 0` the query is pure keyword and needs no vector). Rows carry
`score_kind: "hybrid"`.

**fetch** — metadata read, pages by offset (no vector involved):

```json
{"op": "fetch", "collection": "Articles",
 "filters": {"path": "lang", "op": "eq", "value": "vi"},
 "limit": 100, "offset": 200,
 "sort": {"path": "views", "ascending": false}}
```

**aggregate** — real server-side aggregation, normalized to flat rows:

```json
{"op": "aggregate", "collection": "Articles", "group_by": "lang",
 "metrics": [{"property": "views", "type": "integer",
              "metrics": ["count", "mean", "sum"]}]}
```

Metric names: `count`, `mean`, `sum`, `min`, `max`, `median`, `mode`
(`type: "text"` supports `count` only; `type` defaults to `"number"`).
Ungrouped → one row (`total_count` + `<property>_<metric>` columns).
Grouped → one row per group, keyed by the group property's value.
`group_by` also takes `{"prop": "lang", "limit": 5}`.

### The filter shape

Filters are structured JSON, compiled to v4 `Filter` objects inside this
repo. A **leaf**:

```json
{"path": "views", "op": "gte", "value": 100}
```

Ops: `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `like` (`*` wildcards),
`contains_any` / `contains_all` (list values), `is_null` (boolean value).
Path `"_id"` filters on the object uuid (`eq` / `ne` / `contains_any`).
**Composites**:

```json
{"all": [ ...filters... ]}   // AND
{"any": [ ...filters... ]}   // OR
```

Anything outside this shape is refused with an error saying why — a
dropped filter clause would silently widen the result set.

## Examples

`examples/` contains a real, runnable flow (no mocks):

```bash
docker compose -p p7-v5 -f examples/docker-compose.yml up -d
.venv/bin/python examples/seed.py         # creates Articles + TenantDocs
.venv/bin/python examples/basic_usage.py  # full connector tour
docker compose -p p7-v5 -f examples/docker-compose.yml down -v
```

### Example output

Real output from running the flow above against
`semitechnologies/weaviate` in docker (`seed.py` printed
`Seeded localhost:18080: Articles: 6 objects / TenantDocs: tenants
['acme', 'globex']`):

```
connected: Weaviate 1.37.11

-- list_tables --
  Articles
  TenantDocs  tenants=['acme', 'globex']

-- describe_table('Articles') (declared, typed schema) --
  objects: 6
  id         string   uuid
  default    array    vector(4, cosine)
  title      string   text
  lang       string   text
  views      integer  int

-- fetch with offset paging (2 per page, sorted by views) --
  offset 0: views=[500, 340]
  offset 2: views=[210, 120]
  offset 4: views=[78, 45]

-- near_vector: caller-supplied vector + filter (lang=en) --
  score=0.0037 (distance) 'Intro to vector search' views=120
  score=0.0044 (distance) 'Weaviate hybrid search in production' views=340
  score=0.7481 (distance) 'Scaling similarity search' views=500

-- bm25: keyword search --
  score=0.9029 (similarity) 'Weaviate hybrid search in production'
  score=0.3458 (similarity) 'Scaling similarity search'
  score=0.3096 (similarity) 'Intro to vector search'

-- hybrid: BM25 + vector fused (alpha=0.5) with filter --
  score=1.0000 (hybrid) 'Intro to vector search' views=120
  score=0.4996 (hybrid) 'Weaviate hybrid search in production' views=340
  score=0.1626 (hybrid) 'Scaling similarity search' views=500
  score=0.0000 (hybrid) 'Filter deep dive' views=210

-- aggregate: group_by lang, count/mean/sum of views --
  {'lang': 'en', 'total_count': 4, 'views_count': 4, 'views_mean': 292.5, 'views_sum': 1170}
  {'lang': 'vi', 'total_count': 2, 'views_count': 2, 'views_mean': 61.5, 'views_sum': 123}

-- typed vector_search() --
  score=0.0014 (distance) 'Cach dung vector database'
  score=0.6419 (distance) 'Weaviate hybrid search in production'

-- multi-tenancy: query without tenant errors loudly --
  refused: collection 'TenantDocs' has multi-tenancy enabled — every query must name a tenant. Pass "tenant": one of ['acme', 'globex'] as a top-level key in the query dict.
  tenant=acme rows: ['acme quarterly notes']

-- policy-scoped read (only lang=vi, views masked) --
  {'id': '4701c06e-b26b-4612-829a-f2e63af6e616', 'lang': 'vi', 'title': 'Cach dung vector database'}
  {'id': '3ba10a74-0439-4718-8dff-9de492ad8591', 'lang': 'vi', 'title': 'Tim kiem ngu nghia'}

-- read-only guard --
  refused: ReadOnlyViolationError: This connection is read-only. Switch the connection to read-write in Settings → Connections to enable this operation.

-- embed_text guard (driver never embeds) --
  refused: query contains an unresolved 'embed_text' key. The driver never calls an embeddi...

-- get_database_stats --
  Weaviate 1.37.11: 2 collections, 6 objects (multi-tenant: ['TenantDocs'])
```

## Licence

Apache-2.0
