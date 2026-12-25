# datalic-iceberg

Read-only DuckDB SQL over Iceberg tables from REST / Glue / Hive / SQL catalogs.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_iceberg import IcebergConnector

db = IcebergConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `iceberg`.

## Example and settings

```python
from datalic_iceberg import IcebergConnector

conn = IcebergConnector({
    "catalog": {"name": "prod", "type": "rest", "uri": "https://catalog.example.com",
                "warehouse": "s3://lake/warehouse", "token": "..."},
    "namespaces": ["retail"],            # optional allowlist
    "storage": {"access_key_id": "...", "secret_access_key": "...", "region": "eu-west-1"},
})
await conn.list_tables()                  # orders, products
await conn.list_snapshots("orders")       # id, parent, time, operation, total_records
await conn.read_snapshot("orders", 7722962554459688155)   # time travel
await conn.get_partition_spec("orders")
```

`catalog` is passed to `pyiceberg.load_catalog` (`name` defaults to
`default`; SQL catalogs key their rows by it). `storage` uses the
`datalic-objectstore` provider format (S3 / GCS / Azure); when omitted it is
derived from the catalog's `s3.*` properties. Table stats (rows, files,
bytes, snapshot) come from the snapshot summary — no scan.

## Licence

Apache-2.0
