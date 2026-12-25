# datalic-dynamodb

Amazon DynamoDB connector with scan, query, and PartiQL support.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_dynamodb import DynamoDBConnector

db = DynamoDBConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `dynamodb`.

## Settings

The settings the code reads: `access_key`, `aws_access_key_id`, `aws_secret_access_key`, `endpoint_url`, `region`, `secret_key`.

## Changing data

These run only when you call or set them. They do not ask first:

- `preview_row_edit` shows the statement for one changed row; `apply_row_edit` runs it.
- `write_new`, `write_replace` and `write_in_place` write a table; the last two keep a backup.

## Access-policy enforcement (partition-key tenancy)

The connector implements the `SupportsAccessPolicy` port from
`datalic-db-core`: `apply_access_policy(...)` turns an `AccessPolicy` into a
scope descriptor, and `execute_scoped(query, scopes, max_rows=...)` enforces
it on every read. DynamoDB has no `WHERE` clause to AND a predicate into —
tenancy lives in the **partition key**, so the scope pins the partition key
of every read and refuses any read shape that cannot be partition-key
bounded.

### Canonical row-filter forms

A policy row filter for a DynamoDB table must be a JSON object in exactly
one of two forms:

```json
{"partition_key_equals": ":subject"}
```

The tenant **is** the partition key value (the value may also be a literal
string for a fixed tenant). Every read must pin the partition key to exactly
that value.

```json
{"partition_key_prefix": ["TENANT", ":subject"]}
```

Single-table designs where the partition key embeds the tenant
(`TENANT#42#USER#7`). Segments are joined with `#` and a trailing `#` is
appended: subject `42` binds the prefix `TENANT#42#`. The list form avoids
delimiter ambiguity, and the trailing delimiter stops tenant `42` from
matching `TENANT#421#...`. Every read must pin the partition key to a value
starting with that prefix.

`":subject"` is the per-request tenant value from the verified caller
identity (validated by `datalic-db-core`'s `resolve_subject` gate — a
templated filter with no or an unsafe subject refuses the read). Any other
filter shape — non-JSON, unknown keys, both forms at once, non-string
segments, more than one filter — refuses with `AccessDenied` rather than
being dropped. The partition key **attribute** comes from the table's
described key schema (`DescribeTable`), never guessed.

### What runs, what refuses

| Read shape on a scoped table | Behavior |
|---|---|
| Query pinning the partition key to the bound value / a value inside the bound prefix | Runs |
| Query pinning the partition key to another value/prefix | **Refused** |
| Query with no partition-key condition (equals form) | The bound pin is injected: `#dlc_pk = :dlc_tenant AND (<your condition>)` — the tenant value rides as an `ExpressionAttributeValue`, never spliced into the expression text |
| Query with no partition-key condition (prefix form) | **Refused** — DynamoDB only allows equality on the partition key in a `KeyConditionExpression` (`begins_with` applies to the sort key), so a prefix cannot be injected; supply the exact key value |
| Query applying `begins_with` / range / `BETWEEN` to the partition key | **Refused** — none of those pins a single tenant value |
| GetItem / BatchGetItem with keys inside the bound | Runs |
| GetItem / BatchGetItem with any key outside the bound | **Refused** |
| **Scan** | **Refused** — a `FilterExpression` filters *after* the read, so other tenants' items are still read (and billed) before being dropped; one mistake leaks them |
| PartiQL statement referencing the scoped table | **Refused** — the partition bound cannot be composed structurally into an opaque statement string |
| LSI read | Runs (an LSI always shares the table partition key) |
| GSI partitioned on another attribute (or an undescribed index) | **Refused** — the tenant bound on the table key does not bound it |
| Write payloads | **Refused** by the same read-only guard as the plain path |
| Non-string partition key values in a scoped comparison | **Refused** — the subject binds as a string and cannot be verified against a number |

Column masks become an inclusion `ProjectionExpression` listing only the
policy-visible attributes, every one aliased via `ExpressionAttributeNames`
(`#dlc_c0`, ...) so reserved words like `name` or `status` can never break
the projection — a denied attribute is never named. A caller-supplied
projection is intersected with the mask (a projection of only masked
attributes refuses). When the policy does not constrain columns, no
projection is forced: DynamoDB's schema is sparse and an unconstrained read
must not drop attributes the sampled schema missed. Reads on unscoped tables
pass through unchanged.

### The native alternative

The gold standard for DynamoDB tenancy is **per-tenant IAM roles with a
`dynamodb:LeadingKeys` condition** — DynamoDB itself then refuses
cross-tenant reads at the API layer. This seam is the driver-level
equivalent for a single shared credential. Delegating per-request via STS
assume-role (one role per tenant) is a natural follow-up; it is not built
here.

## Licence

Apache-2.0
