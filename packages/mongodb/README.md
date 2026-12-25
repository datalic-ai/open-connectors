# Datalic connector for MongoDB

Reads MongoDB with `motor`: finds, aggregations, collections and their fields, indexes, running operations, column statistics and vector search. It also has a class for Amazon DocumentDB.

**`execute` only reads.** Pipeline stages that write (`$out`, `$merge`) and server-side JavaScript are refused, at any depth. Also connect with a database user that has read-only rights: that is the protection that
does not depend on this code.

## Example

```python
import asyncio

from datalic_mongodb import MongoDBConnector


async def main():
    db = MongoDBConnector({"uri": "mongodb://127.0.0.1:27018", "database": "shop"})
    await db.connect()
    try:
        for collection in await db.list_tables():
            print(collection["name"])
        found = await db.execute({"collection": "orders", "filter": {"customer": "Ana"}})
        print(found.row_count)
        totals = await db.execute({"collection": "orders", "pipeline": [
            {"$group": {"_id": "$customer", "total": {"$sum": "$amount"}}}, {"$sort": {"total": -1}},
        ]})
        print(totals.rows)
    finally:
        await db.disconnect()


asyncio.run(main())
```

`docker compose up -d` and `python tests/live/seed.py` at the root of this repository start and fill the database that
the example uses.

## Settings

| Setting | Meaning |
|---|---|
| `uri` | Connection string |
| `host`, `port`, `user`, `password`, `auth_source` | Used when there is no `uri` |
| `database` | Database to read |
| `sample_size` | Documents read to work out a collection's fields |
| `tls`, `tls_ca_file` | TLS settings |

## Changing data

These run only when you call or set them. They do not ask first:

- `preview_row_edit` shows the statement for one changed row; `apply_row_edit` runs it.
- `write_new`, `write_replace` and `write_in_place` write a table; the last two keep a backup.
- `prep_copy`, `prep_execute`, `prep_diff` and `prep_commit` clean a copy of a table, then swap it in.

## Amazon DocumentDB

The same package ships a second connector key, `documentdb`, for Amazon
DocumentDB (MongoDB-compatible). It subclasses `MongoDBConnector` and adds:

- **TLS preset.** DocumentDB clusters enforce TLS and need the AWS CA
  bundle. `retryWrites` is always off (DocumentDB rejects it).
- **Stage guard.** DocumentDB 5.0 rejects several aggregation stages plain
  MongoDB supports (`$facet`, `$bucket`, `$sortByCount`, `$unionWith`,
  `$graphLookup`, ...). Pipelines are scanned before execution and an
  unsupported stage raises `ValueError` naming the stage and version,
  instead of an opaque server error. The full set is
  `datalic_mongodb.connector.UNSUPPORTED_STAGES`.
- **Version string.** `get_version()` reads `buildInfo` and reports
  `DocumentDB <x> (MongoDB <y> compatible)`.

Config keys on top of the MongoDB ones:

| Key | Type | Default | Meaning |
|-----|------|---------|---------|
| `tls` | bool | `True` | TLS on. Only turn off for local wire-compatible test rigs. |
| `tls_ca_file` | str | unset | Path to the AWS `global-bundle.pem` CA bundle. |
| `direct_connection` | bool | unset | Forwarded as `directConnection` when present (single-instance endpoints / SSH tunnels). |

```python
from datalic_mongodb import DocumentDBConnector

conn = DocumentDBConnector({
    "uri": "mongodb://user:pass@mycluster.cluster-xxxx.us-east-1.docdb.amazonaws.com:27017",
    "database": "mydb",
    "tls_ca_file": "/etc/ssl/global-bundle.pem",
})
await conn.connect()
print(await conn.get_version())  # DocumentDB 5.0 (MongoDB 5.0.0 compatible)
```

DocumentDB is VPC-only: run the connector inside the customer network, or
through an SSH tunnel / VPN into it.

## Access-Policy Scoped Execution

Two ports enforce an `AccessPolicy` natively:

- `apply_access_policy(obj, policy, available_columns, subject=None)`
  returns a scope pipeline — an optional `$match` (AND-ed row filters)
  followed by an inclusion `$project` (column mask). A denied read raises
  `AccessDenied` instead of emitting a pipeline.
- `execute_scoped(query, scopes, *, max_rows=1000)` runs an arbitrary
  read payload (the same shapes `execute()` accepts) with every read of a
  scoped collection resolved through its scope pipeline. `scopes` maps a
  collection's listed name (qualified `<database>.<collection>` or bare)
  to the pipeline `apply_access_policy` composed.

```python
scope = conn.apply_access_policy(obj, policy, available_columns)
result = await conn.execute_scoped(
    {"collection": "orders", "pipeline": [{"$group": {"_id": "$status", "n": {"$sum": 1}}}]},
    scopes={"analytics.orders": scope},
)
```

The scope pipeline is prepended to the user's stages (`scope + pipeline`;
a find-shaped payload is converted to an aggregation first), so the mask
and row filter apply before any user stage runs — a masked field never
leaves the driver. Fail-closed refusals (`ValueError`): a scoped
collection referenced anywhere other than as the main target
(`$lookup.from`, `$graphLookup.from`, `$unionWith`, `$out`, `$merge` —
sub-pipeline reads cannot be scoped, so they never run unscoped), a bare
pipeline list without a collection, and any payload shape that cannot be
classified.

### Subject-templated row filters

A row filter may be a *template*: the string value `":subject"` marks
where the per-request tenant value (the "subject", taken from the verified
caller identity — never from model input) is bound:

```python
policy = AccessPolicy(objects={
    ObjectRef(database="analytics", name="orders"): ObjectPolicy(
        permission=Permission.READ,
        row_filters=('{"tenant_id": ":subject"}',),
    )
})

scope = conn.apply_access_policy(obj, policy, available_columns, subject="acme-42")
# $match stage: {"tenant_id": "acme-42"}
```

Binding is structural, on the parsed filter document — every string
*value* exactly equal to `":subject"` is replaced, at any nesting depth
(`{"$or": [{"tenant_id": ":subject"}, ...]}` binds everywhere). Keys are
never substituted, and the JSON text is never string-mangled, so a
subject value cannot change the filter's shape or escape its position as
a literal. Fail-closed: a templated filter with no subject, or a subject
outside the strict value allow-list, raises `AccessDenied`. The subject
binds as a **string** — a collection with numeric tenant ids needs a
filter written around that (e.g. `$expr` with a conversion) or
string-typed ids.

**Native alternative:** MongoDB can enforce the same scope engine-side
with a read-only view — `db.createView("orders_acme", "orders",
[{"$match": {"tenant_id": "acme-42"}}, {"$project": ...}])` bakes the
filter and mask into the view — combined with a policy that allows only
the view and denies the base collection. That puts enforcement in the
engine itself; Datalic's pipeline scoping then acts as
defense-in-depth on top.

## Licence

Apache-2.0
