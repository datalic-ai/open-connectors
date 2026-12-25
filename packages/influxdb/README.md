# datalic-influxdb

Flux query connector with bucket management.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_influxdb import InfluxDBConnector

db = InfluxDBConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `influxdb`.

## Settings

The settings the code reads: `bucket`, `org`, `timeout`, `token`, `url`.

## Changing data

These run only when you call or set them. They do not ask first:

- `write_new`, `write_replace` and `write_in_place` write a table; the last two keep a backup.

## Access policies (governed reads)

The connector implements the two `datalic-db-core` access-policy seams, so a
host can enforce per-measurement column masks and row filters natively —
prepend, don't parse.

### `apply_access_policy(obj, policy, available_columns, action=READ, subject=None)`

Returns the native Flux scope for one measurement:

```python
{
    # The measurement the scope constrains; execute_scoped pins the
    # stream to it before any user stage runs.
    "measurement": "cpu",
    # Flux boolean predicates AND-ed into one |> filter(...) stage:
    # row-filter predicates first, then the field gate that masks fields.
    "filters": ['r["tenant_id"] == "t-42"',
                'contains(value: r._field, set: ["usage_user", "region"])'],
    # Columns for the |> keep(columns: [...]) stage — the tag arm of the
    # mask plus the structural columns Flux streams need.
    "keep": ["_start", "_stop", "_field", "_time", "_value",
             "_measurement", "usage_user", "region"],
}
```

The column mask has two arms because of InfluxDB's unpivoted stream shape: a
FIELD's values ride in `_value` (with the name in `_field`), so `keep` cannot
mask a field — the `contains(value: r._field, set: [...])` gate does. Tags
are real stream columns, so `keep` masks them. `_time` / `_value` /
`_measurement` are the carriers of every field's data: an allow-list that
does not name them keeps them anyway; only an explicit `deny_columns` entry
drops them.

**Canonical row-filter form** — a JSON object, validated strictly:

```json
{"tag": "tenant_id", "equals": ":subject"}
```

The driver composes the predicate itself (`r["tenant_id"] == "<subject>"`);
free-form Flux text in a policy is refused (`AccessDenied`) — it would be an
injection surface, and dropping it would widen access. `":subject"` binds
the verified per-request subject (via `datalic_db_core.resolve_subject`);
literal values must fit a strict charset (no `"`, `\`, control bytes).

Fail-closed (`AccessDenied`): denied read, fully-masked measurement,
non-canonical row filter, templated filter with no (or an unsafe) subject,
or any name that cannot be safely embedded in a quoted Flux literal.

### `execute_scoped(query, scopes, *, max_rows=1000)`

Runs a Flux pipeline with the scoped measurement's policy enforced. `scopes`
maps a listed name (`<bucket>.<measurement>` or the bare name) to the scope
above. The scope stages are injected immediately after the source, before
any user stage:

```text
from(bucket: "metrics") |> range(start: -1h)
  |> filter(fn: (r) => r._measurement == "cpu")          // pin
  |> filter(fn: (r) => (<scope predicates AND-ed>))
  |> keep(columns: [...])
  <user stages, verbatim>
```

The pin is the conservative v1 stance: `from(bucket:...)` reads every
measurement in the bucket, and a stream-wide mask would be wrong for other
measurements' rows — so a governed read is always confined to its scoped
measurement. Empty user stages after the source are valid. The composed
pipeline runs through `execute()`, so the read-only guard and `max_rows`
behave like an unscoped read.

Refused (fail closed):

- write/DDL payloads — `to()`, bucket/task DDL (`ReadOnlyViolationError`);
- queries mentioning two or more scoped measurements (`ValueError`) — one
  stream cannot carry two masks;
- no scoped measurement mentioned and more than one scope given (ambiguous
  target);
- pipelines that do not start with `from(bucket: "...") |> range(...)`, or
  with more than one `from(` source — unclassifiable payloads are refused,
  not guessed at;
- any `_measurement` reference that is not a plain `== "<scoped name>"`
  comparison (`!=`, `=~`, another name, computed uses);
- malformed scopes and non-string payloads.

### Native alternative

The idiomatic InfluxDB tenancy pattern is **bucket-per-tenant with scoped
API tokens**: each tenant gets a bucket, and a token authorized to read only
that bucket — enforcement then happens in the database itself, with no
driver composition. Tag-based tenancy (what these seams govern) requires
that every point is written with the tenant tag (e.g. `tenant_id`) and that
writers cannot omit or forge it; the driver-side scope is the enforcement
layer for hosts that cannot re-shard existing data into per-tenant buckets.

## Licence

Apache-2.0
