# datalic-pinecone

Vector search, index/namespace discovery, and governed reads.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_pinecone import PineconeConnector

db = PineconeConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `pinecone`.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `api_key` | str | required | Pinecone API key (from app.pinecone.io). `connect()` raises without it. |
| `source_tag` | str | none | Optional integration tag passed to the SDK client. |
| `describe_sample_size` | int | `20` | How many records `describe_table` samples to discover metadata fields. |

No host/port: the SDK resolves each index's data-plane host from the control
plane.

## Query shapes (`execute`)

The query is a dict (or JSON string) dispatched on `"op"`. Every op requires
`"index"`; namespaces address as `"index": "idx/ns"` or a separate
`"namespace"` key.

### `query` — vector similarity search

```json
{"op": "query", "index": "products", "vector": [0.1, 0.2, 0.3, 0.4],
 "top_k": 10, "filter": {"brand": {"$eq": "acme"}},
 "include_metadata": true, "include_values": false}
```

Rows: `id`, `score`, `score_kind`, flattened metadata. Raw vectors come back
only with `"include_values": true`. A metadata field named like a driver key
(`id`, `score`, `score_kind`, `values`) is re-keyed to `metadata.<name>`.

`score_kind` labels what the score means, per the index metric:
cosine/dotproduct → `"similarity"` (higher = closer), euclidean →
`"distance"` (lower = closer). Never compare scores across indexes or
metrics.

### `fetch` — records by id

```json
{"op": "fetch", "index": "products", "ids": ["prod-1", "prod-3"]}
```

Rows: `id` + flattened metadata (vectors only with `include_values`), in the
caller's id order.

### `list` — id paging (serverless indexes only)

```json
{"op": "list", "index": "products", "limit": 100, "prefix": "doc1#"}
```

Rows: `id` only. Pages by opaque cursor: the response's `next_cursor` carries
Pinecone's pagination token; echo it back via `execute(..., cursor=...)` (or
a `"pagination_token"` key) for the next page. **Pod-based indexes cannot
enumerate ids** — the connector refuses before hitting the API.

### `describe_stats` — per-namespace vector counts

```json
{"op": "describe_stats", "index": "products"}
```

Rows: `namespace`, `vector_count`; `total_row_count` carries the index total.
An optional `"filter"` is passed through (pod-based indexes only, per
Pinecone's API).

## Examples

Pinecone is cloud-only, so the examples use a real project instead of a
docker-compose:

```bash
export PINECONE_API_KEY=...        # from https://app.pinecone.io (free tier works)
python examples/seed.py            # creates index 'datalic-demo' + sample records
python examples/basic_usage.py     # connector walkthrough: list/describe/query/fetch/list
```

Without the key both scripts exit with a clear message telling you how to
get one.

### Example output

Without `PINECONE_API_KEY` set (verified — this is the actual output):

```text
$ python examples/basic_usage.py
ERROR: PINECONE_API_KEY is not set.
Pinecone is a managed cloud service with no local docker — this
example needs a real API key. Create one (free tier works) at
https://app.pinecone.io, then:

    export PINECONE_API_KEY=...
    python examples/seed.py         # one-time demo data
    python examples/basic_usage.py
```

A live run against a seeded project has not been captured yet — no API key
was available in the build environment. With a key, `basic_usage.py` prints
the index/namespace listing, the described schema (with sampled metadata
columns), and rows for each op.

## Licence

Apache-2.0
