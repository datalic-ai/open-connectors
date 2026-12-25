# datalic-opensearch

Search, aggregations, cluster health, and AWS managed support.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_opensearch import OpenSearchConnector

db = OpenSearchConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `opensearch`.

## Settings

The settings the code reads: `aws_region`, `aws_service`, `host`, `password`, `port`, `timeout`, `use_ssl`, `user`, `username`, `verify_certs`.

## Changing data

These run only when you call or set them. They do not ask first:

- `preview_row_edit` shows the statement for one changed row; `apply_row_edit` runs it.
- `write_new`, `write_replace` and `write_in_place` write a table; the last two keep a backup.
- `prep_copy`, `prep_execute`, `prep_diff` and `prep_commit` clean a copy of a table, then swap it in.

## Access-Policy Scoped Execution

Two ports enforce an `AccessPolicy` natively:

- `apply_access_policy(obj, policy, available_columns, subject=None)`
  returns the scope for one index:
  `{"filter": [<Query DSL clause>, ...], "source_includes": [<field>, ...]}`
  — the policy's row filters parsed into AND-ed query clauses plus the
  `_source` inclusion mask. A denied read raises `AccessDenied` instead
  of emitting a scope.
- `execute_scoped(query, scopes, *, max_rows=1000)` runs a search payload
  (the same shape `execute()` accepts) with the target index's scope
  folded in. `scopes` maps an index's listed name (the bare index name)
  to the scope `apply_access_policy` composed.

```python
scope = conn.apply_access_policy(obj, policy, available_columns)
result = await conn.execute_scoped(
    {"index": "orders", "query": {"match": {"status": "done"}},
     "aggs": {"by_status": {"terms": {"field": "status"}}}},
    scopes={"orders": scope},
)
```

The user's query is **wrapped, never parsed**: it becomes
`{"bool": {"must": [<user query or match_all>], "filter": [<scope
clauses>]}}`, and `_source` is forced to the visible fields (overriding
any user `_source`), so every row filter applies before anything sees a
document and a masked field never leaves the cluster. Aggregations pass
through and inherit the filtered context. An absent user query is valid
(`match_all` + filter). `size` is capped at `max_rows`.

Fail-closed refusals:

- `AccessDenied` from `apply_access_policy`: a denied read, a fully
  masked index, a non-JSON (or non-object) row filter, a
  `":subject"`-templated filter with no (safe) subject, a mask that
  denies `_id` (hit metadata escapes `_source` filtering), or a masked
  field nested under a visible parent path (including the parent object
  would return the denied child).
- `ValueError` from `execute_scoped`: a multi-index / wildcard / `_all`
  target that could touch a scoped index (one wrapped body cannot apply
  per-index scopes); a `terms` lookup reading a scoped index anywhere in
  the body (a sub-read the wrap cannot reach — found by a structural
  walk, never a regex); mask-bypassing body features (`script_fields`,
  `stored_fields`, `fields`, `docvalue_fields`, `highlight`, `pit`);
  and any payload or scope entry that cannot be classified.

### Subject-templated row filters

A row filter may be a *template*: the string value `":subject"` marks
where the per-request tenant value (the "subject", taken from the
verified caller identity — never from model input) is bound:

```python
policy = AccessPolicy(objects={
    ObjectRef(database="cluster", name="orders"): ObjectPolicy(
        permission=Permission.READ,
        row_filters=('{"term": {"tenant_id": ":subject"}}',),
    )
})

scope = conn.apply_access_policy(obj, policy, available_columns, subject="acme-42")
# scope["filter"]: [{"term": {"tenant_id": "acme-42"}}]
```

Binding is structural, on the parsed clause — every string *value*
exactly equal to `":subject"` is replaced, at any nesting depth. Keys
are never substituted, and the JSON text is never string-mangled, so a
subject value cannot change the clause's shape or escape its position
as a literal. Fail-closed: a templated filter with no subject, or a
subject outside the strict value allow-list, raises `AccessDenied`. The
subject binds as a **string** — an index with numeric tenant ids needs
string-typed ids (e.g. a `keyword` sub-field) or a filter written
around that.

**Native alternatives:** the OpenSearch security plugin enforces the
same scope engine-side — document-level security (a query per role),
field-level security (include/exclude field lists), and field masking
(hash instead of hide). Filtered aliases
(`POST /_aliases` with a `filter` on the alias) bake a row filter into
the name clients query, and index-per-tenant sidesteps row filtering
entirely. Those put enforcement in the cluster itself; Datalic's scoped
execution then acts as defense-in-depth on top.

## Licence

Apache-2.0
