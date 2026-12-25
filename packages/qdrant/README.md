# datalic-qdrant

Vector similarity search, metadata paging, and payload filtering.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_qdrant import QdrantConnector

db = QdrantConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `qdrant`.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `url` | str | — | Full endpoint, e.g. `http://localhost:6333` or a Qdrant Cloud URL (`https://<cluster>.<region>.cloud.qdrant.io:6333`). When set, `host`/`port`/`https` are ignored. |
| `host` | str | `"localhost"` | Host, used when `url` is not set. |
| `port` | int | `6333` | HTTP/REST port. |
| `https` | bool | client default | Force TLS when connecting by host/port. |
| `api_key` | str | — | API key (Qdrant Cloud or a secured self-hosted node). |
| `prefer_grpc` | bool | `False` | Use gRPC for data operations. |
| `grpc_port` | int | `6334` | gRPC port. |
| `prefix` | str | — | URL path prefix if Qdrant sits behind a reverse proxy. |
| `timeout` | int (seconds) | `120` | Request timeout. |
| `allow_writes` | bool | `False` | Leave off: the connector is read-only in v1. Even when on, write ops raise `NotImplementedError` instead of `ReadOnlyViolationError`. |

## Query shapes `execute()` accepts

The query is a dict (or a JSON string encoding one) with an `"op"` key and a
`"collection"` key (`"collection_name"` is accepted as an alias). One example
per op:

**search** — vector similarity via `query_points`:

```json
{"op": "search", "collection": "articles",
 "vector": [0.85, 0.15, 0.05, 0.0],
 "limit": 3,
 "filter": {"must": [{"key": "lang", "match": {"value": "en"}}]},
 "with_payload": true,
 "using": "text",
 "score_threshold": 0.5}
```

- `vector` is required and must be a list of numbers (the driver never
  embeds text).
- `using` picks the named vector on multi-vector collections. Searching a
  multi-vector collection without `using` raises before the server call.
- `with_payload` is `true` (default), `false`, or a projection list of field
  names.
- Rows: `id`, `score`, `score_kind`, then flattened payload fields. A payload
  field named `id`/`score`/`score_kind` comes back prefixed `payload_`.
- Vectors are excluded from rows unless the query sets `"with_vectors": true`.

**scroll** — metadata paging, no vector involved. This is the cursor mode of
the base contract: the result's `next_cursor` (the JSON-encoded next point
id) is fed back as `execute(..., cursor=...)` to fetch the next page; `null`
means the collection is exhausted:

```json
{"op": "scroll", "collection": "articles", "limit": 100,
 "filter": {"must": [{"key": "views", "range": {"gte": 100}}]}}
```

**count** — exact by default:

```json
{"op": "count", "collection": "articles",
 "filter": {"must": [{"key": "lang", "match": {"value": "en"}}]},
 "exact": true}
```

**retrieve** — fetch by explicit point ids:

```json
{"op": "retrieve", "collection": "articles", "ids": [1, 3]}
```

Filters are structured, never strings: `{"must": [...], "should": [...],
"must_not": [...]}` where each condition is a Qdrant condition such as
`{"key": "<payload field>", "match": {"value": ...}}`,
`{"key": "<field>", "range": {"gte": 10, "lte": 100}}`, or
`{"has_id": [...]}`. `must` = AND, `should` = at least one, `must_not` = NOT.
An invalid filter shape raises with the validation reason.

Anything else raises: an unknown op is a `ValueError` (never a silent
fallback), and a missing `op` or `collection` gets a message that shows the
expected shape.

## Licence

Apache-2.0
