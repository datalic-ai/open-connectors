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

## Settings

The settings the code reads: `extension_directory`, `max_files`, `memory_limit`, `path`, `recursive`, `roots`, `threads`.

## Licence

Apache-2.0
