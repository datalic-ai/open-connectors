# datalic-localfiles

Read-only DuckDB SQL over folders of CSV / TSV / JSON / JSONL / Parquet / Excel files.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_localfiles import LocalFilesConnector

db = LocalFilesConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `files`.

## Example and settings

```python
from datalic_localfiles import LocalFilesConnector

conn = LocalFilesConnector({"roots": ["/data/exports"], "query_timeout_seconds": 60})
await conn.connect()
await conn.list_tables()          # products, orders, planning__stores, ...
await conn.execute("SELECT region, sum(amount) FROM orders GROUP BY 1")
await conn.list_files()           # native listing: path, size, mtime, format
```

| Config | Meaning |
|---|---|
| `roots` / `path` | Absolute folder(s) the connection may read. `/` is refused. |
| `recursive` | Walk sub-folders (default `true`). |
| `max_files` | Listing cap per root (default 5000). |
| `exact_row_counts` | `describe_table` counts CSV/JSON by scanning (default off; Parquet is always counted from metadata). |
| `query_timeout_seconds`, `memory_limit`, `threads` | DuckDB limits. |
| `extension_directory` | Pre-installed DuckDB extensions for air-gapped hosts (`excel`). |

## Licence

Apache-2.0
