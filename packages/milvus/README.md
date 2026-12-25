# datalic-milvus

Vector similarity search and scalar reads over Milvus collections (also covers Zilliz Cloud).

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_milvus import MilvusConnector

db = MilvusConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `milvus`.

## Changing data

These run only when you call or set them. They do not ask first:

- `execute` runs writes too when you set `read_only` to `False`. The default is `True`.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `uri` | str | — | Full endpoint, e.g. `http://localhost:19530` or a Zilliz Cloud cluster endpoint. Wins over host/port |
| `host` | str | `localhost` | Used only when `uri` is absent |
| `port` | int | `19530` | Used only when `uri` is absent |
| `scheme` | str | `http` | Used only when `uri` is absent |
| `token` | str | — | Auth token: a Zilliz Cloud API key, or `user:password` |
| `username` / `user` | str | — | Combined with `password` into a token when `token` is absent |
| `password` | str | — | See above |
| `db_name` | str | `default` | Milvus database to scope the connection to |
| `timeout` | float | driver default | Client timeout in seconds |
| `read_only` | bool | `true` | When true (the default), `insert` / `upsert` / `delete` are refused |

## Example

```bash
docker compose -p p7-v6 -f examples/docker-compose.yml up -d   # wait for healthy
.venv/bin/python examples/seed.py
.venv/bin/python examples/basic_usage.py
docker compose -p p7-v6 -f examples/docker-compose.yml down -v
```

`seed.py` creates an `articles` collection (declared schema, COSINE
AUTOINDEX, an extra `archive` partition) through the raw pymilvus client —
seeding is the harness's job, the connector stays read-only — and leaves a
second collection `drafts` deliberately unloaded to demonstrate the
load-state error.

### Example output

Real output, captured against Milvus v2.6.16 running from
`examples/docker-compose.yml`:

```text
$ .venv/bin/python examples/seed.py
server: 2.6.16
seeded collection 'articles' with 6 records (COSINE index, partitions: _default + archive, loaded)
created collection 'drafts' and left it UNLOADED on purpose

$ .venv/bin/python examples/basic_usage.py
version: Milvus 2.6.16

-- list_tables --
{'name': 'articles', 'schema': None, 'fully_qualified': 'articles', 'partitions': ['_default', 'archive']}
{'name': 'drafts', 'schema': None, 'fully_qualified': 'drafts', 'partitions': ['_default']}

-- describe_table('articles') --
table_type=COLLECTION row_count=6 load_state=Loaded partitions=['_default', 'archive']
  article_id: integer [INT64] PK
  title: string [VARCHAR(256)]
  topic: string [VARCHAR(64)]
  year: integer [INT64]
  featured: boolean [BOOL]
  embedding: array [FLOAT_VECTOR(4)]  (vector field — dimension 4, metric COSINE (score_kind: similarity), excluded from result rows unless output_fields names it explicitly)

-- op=query: storage articles since 2025, paged --
{'featured': False, 'article_id': 3, 'title': 'Compaction strategies compared.', 'topic': 'storage', 'year': 2026}

-- op=search: vector search near [1, 0, 0, 0] --
score_kind: similarity (COSINE — higher = closer)
{'id': 1, 'score': 1.0, 'featured': True, 'title': 'How write-ahead logs keep data safe.', 'topic': 'storage', 'year': 2024}
{'id': 3, 'score': 0.9939, 'featured': False, 'title': 'Compaction strategies compared.', 'topic': 'storage', 'year': 2026}
{'id': 4, 'score': 0.1104, 'featured': True, 'title': 'Covering indexes and when they backfire.', 'topic': 'indexing', 'year': 2026}

-- vector_search('articles', [0,1,0,0], top_k=2, structured filter) --
{'id': 4, 'score': 0.9939, 'title': 'Covering indexes and when they backfire.', 'topic': 'indexing', 'year': 2026, 'featured': True}
{'id': 6, 'score': 0.0554, 'title': 'Eviction policies in practice.', 'topic': 'caching', 'year': 2024, 'featured': True}

-- structured filter with an injection attempt --
rows matched by topic == 'nosuch" or year >= 0': 0 (the quote stayed inside the literal)

-- op=count --
[{'count': 6}]

-- unloaded collection --
count on 'drafts' refused: collection not loaded: 'drafts' (load state: NotLoad). Milvus only serves search/query from a collection loaded into memory. This connector does not auto-load — loading pins the collection into cluster memory, a cost that should be a deliberate choice. Load it with the Milvus client or console (load_collection), then retry.

-- read-only guard --
delete refused: This connection is read-only. Switch the connection to read-write in Settings → Connections to enable this operation.
```

## Licence

Apache-2.0
