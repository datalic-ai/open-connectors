# datalic-chroma

Vector similarity search and metadata reads over Chroma collections.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_chroma import ChromaConnector

db = ChromaConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `chroma`.

## Changing data

These run only when you call or set them. They do not ask first:

- `execute` runs writes too when you set `read_only` to `False`. The default is `True`.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `mode` | `"http"` \| `"persistent"` | `"http"` (or `"persistent"` when `path` is set) | HTTP server vs embedded/persistent store |
| `url` | str | — | Convenience spelling: `http(s)://host:port`, decomposed into `host`/`port`/`ssl` (an explicit `host` wins) |
| `host` | str | `"localhost"` | HTTP mode: server host |
| `port` | int | `8000` | HTTP mode: server port |
| `ssl` | bool | `false` | HTTP mode: use HTTPS |
| `headers` | dict | `{}` | HTTP mode: extra request headers (e.g. auth) |
| `api_key` | str | — | HTTP mode shortcut: sets `Authorization: Bearer <key>` unless `headers` already carries one |
| `path` | str | — | Persistent mode: directory of the embedded store (required in that mode) |
| `tenant` | str | `"default_tenant"` | Chroma tenant |
| `database` | str | `"default_database"` | Chroma database |
| `read_only` | bool | `true` | When true (the default), write ops are refused |

## Query shapes `execute()` accepts

`execute()` takes an op dict (or a JSON string encoding one). Every op names
its collection. One example per op:

```jsonc
// query — vector similarity search. The vector is already an embedding;
// this driver never embeds text. Rows: id, score (a DISTANCE — lower =
// closer), flattened metadata fields, document.
{"collection": "articles", "op": "query",
 "query_embeddings": [[0.1, -0.4, 0.7, 0.2]], "n_results": 5,
 "where": {"year": {"$gte": 2024}},
 "where_document": {"$contains": "index"}}
// (a single vector may also be passed as "vector": [0.1, -0.4, 0.7, 0.2])

// get — metadata read, no vector involved.
{"collection": "articles", "op": "get",
 "where": {"topic": {"$eq": "storage"}}, "limit": 100, "offset": 0}
// (also accepts "ids": ["a1", "a2"])

// count — number of records in the collection.
{"collection": "articles", "op": "count"}

// peek — first-N sample (embeddings stripped unless include asks).
{"collection": "articles", "op": "peek", "limit": 5}

// writes — only on a connection with read_only: false.
{"collection": "articles", "op": "add", "ids": ["a7"],
 "embeddings": [[0.0, 0.0, 1.0, 0.0]],
 "metadatas": [{"topic": "caching"}], "documents": ["Cache notes."]}
// "update" / "upsert" take the same shape; "delete" needs "ids" or
// "where" — an unfiltered delete-everything is refused.
```

`where` supports Chroma's operators (`$eq`, `$ne`, `$gt`, `$gte`, `$lt`,
`$lte`, `$in`, `$nin`, combined with `$and` / `$or`); `where_document`
supports `$contains` / `$not_contains`. `include` (on `query` / `get` /
`peek`) controls which parts come back — add `"embeddings"` only when the
raw vectors are truly needed.

An unknown `op` raises `ValueError` listing the valid ops. A missing
`collection` raises with the expected dict shape in the message.

## Example

`examples/` contains a complete, real flow — no mocks:

```bash
docker compose -p p7-v2 -f examples/docker-compose.yml up -d --wait
.venv/bin/python examples/seed.py         # writes 6 records via the raw chromadb client
.venv/bin/python examples/basic_usage.py  # reads them through the connector
docker compose -p p7-v2 -f examples/docker-compose.yml down -v
```

The seed data uses handcrafted 4-dimensional vectors, so no embedding model
is needed anywhere — the driver only ever *receives* vectors.

### Example output

Actual output of `examples/basic_usage.py` against the compose server
(chromadb client 1.5.9, `chromadb/chroma` image, server API 1.0.0):

```text
version: Chroma 1.0.0

-- list_tables --
{'name': 'articles', 'schema': None, 'fully_qualified': 'articles'}

-- describe_table('articles') --
table_type=COLLECTION row_count=6
  id: string [id]
  embedding: array [vector(4)]  (embedding vector — dimension 4, distance metric 'cosine'. Excluded from result rows unless the op's include parameter asks for it.)
  featured: boolean [metadata.featured]
  topic: string [metadata.topic]
  year: integer [metadata.year]
  document: string [document]

-- op=get: storage articles since 2025 --
{'id': 'a3', 'year': 2026, 'topic': 'storage', 'featured': False, 'document': 'Compaction strategies compared.'}

-- op=query: vector search near [1, 0, 0, 0] --
score_kind: distance (lower = closer)
{'id': 'a1', 'score': 0.0, 'topic': 'storage', 'year': 2024, 'featured': True, 'document': 'How write-ahead logs keep data safe.'}
{'id': 'a3', 'score': 0.0061, 'topic': 'storage', 'featured': False, 'year': 2026, 'document': 'Compaction strategies compared.'}
{'id': 'a4', 'score': 0.8896, 'topic': 'indexing', 'featured': True, 'year': 2026, 'document': 'Covering indexes and when they backfire.'}

-- vector_search('articles', [0,1,0,0], top_k=2, filter featured) --
{'id': 'a4', 'score': 0.0061, 'topic': 'indexing', 'year': 2026, 'featured': True, 'document': 'Covering indexes and when they backfire.'}
{'id': 'a6', 'score': 0.9446, 'featured': True, 'topic': 'caching', 'year': 2024, 'document': 'Eviction policies in practice.'}

-- op=count --
[{'count': 6}]

-- read-only guard --
delete refused: This connection is read-only. Switch the connection to read-write in Settings → Connections to enable this operation.
```

## Licence

Apache-2.0
