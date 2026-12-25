"""execute_scoped() — run a payload with policy-scoped tables enforced.

No live DB: an in-memory fake client (repo test style) records the Query /
GetItem / BatchGetItem / Scan / DescribeTable calls. The guarantees pinned:

- a Query on a scoped table must pin the partition key to the bound value
  (equals form) or to a value starting with the bound prefix (prefix form);
  a mismatched pin is refused;
- a Query with no partition-key condition gets the equals bound INJECTED as
  expression fragments (attribute-name/value placeholders — the subject is
  never spliced into the expression text); the prefix form refuses instead,
  because DynamoDB only allows equality on the partition key;
- GetItem / BatchGetItem keys outside the bound are refused;
- Scan on a scoped table is refused (a FilterExpression filters AFTER the
  read — other tenants' items would still be read);
- PartiQL referencing a scoped table is refused;
- a GSI partitioned on another attribute is refused; an LSI (same partition
  key) is allowed;
- the column mask becomes an inclusion ProjectionExpression with every
  attribute aliased (reserved words like "name" can never break it) and a
  denied attribute never named;
- write payloads are refused by the read-only guard;
- max_rows becomes the operation Limit, matching execute().
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core import AccessDenied
from datalic_dynamodb.connector import DynamoDBConnector


# Key schema the fake DescribeTable returns: partition key "pk", sort key
# "sk", one LSI sharing "pk", one GSI partitioned on "customer".
_DESCRIBE = {
    "Table": {
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        "LocalSecondaryIndexes": [
            {
                "IndexName": "by-total",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "total", "KeyType": "RANGE"},
                ],
            }
        ],
        "GlobalSecondaryIndexes": [
            {
                "IndexName": "by-customer",
                "KeySchema": [
                    {"AttributeName": "customer", "KeyType": "HASH"},
                ],
            }
        ],
    }
}


class _FakeClient:
    """Records calls; returns canned responses (repo fake-client style)."""

    def __init__(self):
        self.query_calls: list[dict] = []
        self.get_calls: list[dict] = []
        self.batch_calls: list[dict] = []
        self.scan_calls: list[dict] = []
        self.stmt_calls: list[dict] = []
        self.describe_calls: list[str] = []

    async def describe_table(self, TableName):
        self.describe_calls.append(TableName)
        return _DESCRIBE

    async def query(self, **kw):
        self.query_calls.append(kw)
        return {"Items": [{"pk": {"S": "42"}, "total": {"N": "7"}}]}

    async def get_item(self, **kw):
        self.get_calls.append(kw)
        return {"Item": {"pk": {"S": "42"}}}

    async def batch_get_item(self, **kw):
        self.batch_calls.append(kw)
        return {"Responses": {"orders": [{"pk": {"S": "42"}}]}}

    async def scan(self, **kw):
        self.scan_calls.append(kw)
        return {"Items": []}

    async def execute_statement(self, **kw):
        self.stmt_calls.append(kw)
        return {"Items": []}


def _conn() -> DynamoDBConnector:
    c = DynamoDBConnector.__new__(DynamoDBConnector)
    c._client = _FakeClient()
    return c


EQUALS_SCOPE = {
    "table": "orders",
    "key_scope": {"form": "equals", "value": "42"},
    "visible": ["pk", "sk", "customer", "total"],
    "mask_columns": False,
}
PREFIX_SCOPE = {
    "table": "orders",
    "key_scope": {"form": "prefix", "value": "TENANT#42#"},
    "visible": ["pk", "sk", "customer", "total"],
    "mask_columns": False,
}
MASKED_SCOPE = {
    "table": "orders",
    "key_scope": {"form": "equals", "value": "42"},
    # "ssn" and reserved-word attributes denied; "name" (a DynamoDB reserved
    # word) is visible and must survive via aliasing.
    "visible": ["pk", "name", "total"],
    "mask_columns": True,
}


def _run(conn, query, scopes, max_rows: int = 1000):
    return asyncio.run(conn.execute_scoped(query, scopes, max_rows=max_rows))


# ── Query: partition-key pin verified ───────────────────────────────────


def test_query_pinned_to_bound_value_runs():
    conn = _conn()
    resp = _run(
        conn,
        {
            "TableName": "orders",
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "42"}},
        },
        {"orders": EQUALS_SCOPE},
        max_rows=25,
    )
    call = conn._client.query_calls[0]
    assert call["KeyConditionExpression"] == "pk = :p"
    assert call["Limit"] == 25  # max_rows -> Limit, matching execute()
    assert resp.rows == [{"pk": "42", "total": 7}]


def test_query_pinned_via_name_alias_is_resolved():
    conn = _conn()
    _run(
        conn,
        {
            "TableName": "orders",
            "KeyConditionExpression": "#k = :p",
            "ExpressionAttributeNames": {"#k": "pk"},
            "ExpressionAttributeValues": {":p": {"S": "42"}},
        },
        {"orders": EQUALS_SCOPE},
    )
    assert conn._client.query_calls  # ran — alias resolved to the bound pin


def test_query_pinned_to_other_tenant_is_refused():
    conn = _conn()
    with pytest.raises(AccessDenied, match="outside the tenant"):
        _run(
            conn,
            {
                "TableName": "orders",
                "KeyConditionExpression": "pk = :p",
                "ExpressionAttributeValues": {":p": {"S": "43"}},
            },
            {"orders": EQUALS_SCOPE},
        )
    assert conn._client.query_calls == []  # nothing reached the database


def test_query_without_pk_condition_gets_the_bound_injected():
    conn = _conn()
    _run(
        conn,
        {
            "TableName": "orders",
            "KeyConditionExpression": "sk > :s",
            "ExpressionAttributeValues": {":s": {"S": "2026-01-01"}},
        },
        {"orders": EQUALS_SCOPE},
    )
    call = conn._client.query_calls[0]
    # Injected pin first, caller's condition preserved and AND-ed.
    assert call["KeyConditionExpression"] == "#dlc_pk = :dlc_tenant AND (sk > :s)"
    assert call["ExpressionAttributeNames"]["#dlc_pk"] == "pk"
    # The subject rides as an ExpressionAttributeValue — never spliced into
    # the expression text.
    assert call["ExpressionAttributeValues"][":dlc_tenant"] == {"S": "42"}
    assert call["ExpressionAttributeValues"][":s"] == {"S": "2026-01-01"}
    assert ":dlc_tenant" not in "sk > :s"


def test_injected_placeholder_renames_on_collision():
    conn = _conn()
    _run(
        conn,
        {
            "TableName": "orders",
            "KeyConditionExpression": "sk > :dlc_tenant",
            "ExpressionAttributeValues": {":dlc_tenant": {"S": "x"}},
        },
        {"orders": EQUALS_SCOPE},
    )
    call = conn._client.query_calls[0]
    assert call["ExpressionAttributeValues"][":dlc_tenant_"] == {"S": "42"}
    assert call["KeyConditionExpression"].startswith("#dlc_pk = :dlc_tenant_ AND")


def test_query_pk_under_begins_with_is_refused():
    # DynamoDB itself only allows equality on the partition key; any other
    # operator cannot pin a single tenant value.
    conn = _conn()
    with pytest.raises(AccessDenied, match="non-equality"):
        _run(
            conn,
            {
                "TableName": "orders",
                "KeyConditionExpression": "begins_with(pk, :p)",
                "ExpressionAttributeValues": {":p": {"S": "42"}},
            },
            {"orders": EQUALS_SCOPE},
        )


def test_query_pk_pinned_to_non_string_value_is_refused():
    conn = _conn()
    with pytest.raises(AccessDenied, match="non-string"):
        _run(
            conn,
            {
                "TableName": "orders",
                "KeyConditionExpression": "pk = :p",
                "ExpressionAttributeValues": {":p": {"N": "42"}},
            },
            {"orders": EQUALS_SCOPE},
        )


# ── Query: prefix form ──────────────────────────────────────────────────


def test_prefix_form_allows_pk_value_inside_the_prefix():
    conn = _conn()
    _run(
        conn,
        {
            "TableName": "orders",
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "TENANT#42#USER#7"}},
        },
        {"orders": PREFIX_SCOPE},
    )
    assert conn._client.query_calls


def test_prefix_form_refuses_pk_value_outside_the_prefix():
    conn = _conn()
    with pytest.raises(AccessDenied, match="outside the tenant"):
        _run(
            conn,
            {
                "TableName": "orders",
                "KeyConditionExpression": "pk = :p",
                # Trailing-delimiter check: 421 is not tenant 42.
                "ExpressionAttributeValues": {":p": {"S": "TENANT#421#USER#7"}},
            },
            {"orders": PREFIX_SCOPE},
        )


def test_prefix_form_without_pk_condition_is_refused_not_injected():
    # A prefix is not expressible as a partition-key condition (equality
    # only) — refusing beats injecting a query DynamoDB would reject.
    conn = _conn()
    with pytest.raises(AccessDenied, match="PREFIX"):
        _run(
            conn,
            {
                "TableName": "orders",
                "KeyConditionExpression": "sk > :s",
                "ExpressionAttributeValues": {":s": {"S": "a"}},
            },
            {"orders": PREFIX_SCOPE},
        )


# ── GetItem / BatchGetItem ──────────────────────────────────────────────


def test_get_item_inside_the_bound_runs():
    conn = _conn()
    resp = _run(
        conn,
        {"TableName": "orders", "Key": {"pk": {"S": "42"}, "sk": {"S": "a"}}},
        {"orders": EQUALS_SCOPE},
    )
    assert conn._client.get_calls[0]["Key"]["pk"] == {"S": "42"}
    assert resp.row_count == 1


def test_get_item_outside_the_bound_is_refused():
    conn = _conn()
    with pytest.raises(AccessDenied, match="outside the tenant"):
        _run(
            conn,
            {"TableName": "orders", "Key": {"pk": {"S": "43"}}},
            {"orders": EQUALS_SCOPE},
        )
    assert conn._client.get_calls == []


def test_get_item_without_partition_key_is_refused():
    conn = _conn()
    with pytest.raises(AccessDenied, match="does not carry the partition key"):
        _run(
            conn,
            {"TableName": "orders", "Key": {"sk": {"S": "a"}}},
            {"orders": EQUALS_SCOPE},
        )


def test_batch_get_refuses_when_any_key_is_out_of_scope():
    conn = _conn()
    with pytest.raises(AccessDenied, match="outside the tenant"):
        _run(
            conn,
            {
                "RequestItems": {
                    "orders": {
                        "Keys": [{"pk": {"S": "42"}}, {"pk": {"S": "43"}}]
                    }
                }
            },
            {"orders": EQUALS_SCOPE},
        )
    assert conn._client.batch_calls == []


def test_batch_get_inside_the_bound_runs():
    conn = _conn()
    resp = _run(
        conn,
        {"RequestItems": {"orders": {"Keys": [{"pk": {"S": "42"}}]}}},
        {"orders": EQUALS_SCOPE},
    )
    assert conn._client.batch_calls
    assert resp.row_count == 1


# ── Scan / PartiQL refusals ─────────────────────────────────────────────


def test_scan_on_scoped_table_is_refused():
    conn = _conn()
    with pytest.raises(AccessDenied, match="Scan"):
        _run(conn, {"TableName": "orders"}, {"orders": EQUALS_SCOPE})
    assert conn._client.scan_calls == []


def test_scan_on_unscoped_table_delegates_to_execute():
    conn = _conn()
    _run(conn, {"TableName": "customers"}, {"orders": EQUALS_SCOPE})
    assert conn._client.scan_calls[0]["TableName"] == "customers"


def test_partiql_referencing_scoped_table_is_refused():
    conn = _conn()
    with pytest.raises(AccessDenied, match="PartiQL"):
        _run(conn, 'SELECT * FROM "orders"', {"orders": EQUALS_SCOPE})
    assert conn._client.stmt_calls == []


def test_partiql_on_unscoped_table_delegates_to_execute():
    conn = _conn()
    _run(conn, 'SELECT * FROM "customers"', {"orders": EQUALS_SCOPE})
    assert conn._client.stmt_calls


# ── Indexes ─────────────────────────────────────────────────────────────


def test_gsi_partitioned_on_another_attribute_is_refused():
    conn = _conn()
    with pytest.raises(AccessDenied, match="by-customer"):
        _run(
            conn,
            {
                "TableName": "orders",
                "IndexName": "by-customer",
                "KeyConditionExpression": "customer = :c",
                "ExpressionAttributeValues": {":c": {"S": "alice"}},
            },
            {"orders": EQUALS_SCOPE},
        )


def test_lsi_sharing_the_partition_key_is_allowed():
    conn = _conn()
    _run(
        conn,
        {
            "TableName": "orders",
            "IndexName": "by-total",
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "42"}},
        },
        {"orders": EQUALS_SCOPE},
    )
    assert conn._client.query_calls[0]["IndexName"] == "by-total"


def test_unknown_index_is_refused():
    conn = _conn()
    with pytest.raises(AccessDenied, match="not in the table's described"):
        _run(
            conn,
            {
                "TableName": "orders",
                "IndexName": "ghost",
                "KeyConditionExpression": "pk = :p",
                "ExpressionAttributeValues": {":p": {"S": "42"}},
            },
            {"orders": EQUALS_SCOPE},
        )


# ── Column mask → ProjectionExpression ──────────────────────────────────


def test_mask_projects_only_visible_attributes_with_aliases():
    conn = _conn()
    _run(
        conn,
        {
            "TableName": "orders",
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "42"}},
        },
        {"orders": MASKED_SCOPE},
    )
    call = conn._client.query_calls[0]
    names = call["ExpressionAttributeNames"]
    projected = [names[a.strip()] for a in call["ProjectionExpression"].split(",")]
    # The denied attribute is never named; the reserved word "name" survives
    # because every attribute is aliased.
    assert projected == ["pk", "name", "total"]
    assert "ssn" not in call["ProjectionExpression"]
    assert "ssn" not in names.values()
    # No raw attribute names in the expression — aliases only.
    assert all(a.strip().startswith("#dlc_c") for a in call["ProjectionExpression"].split(","))


def test_mask_applies_to_get_item_too():
    conn = _conn()
    _run(
        conn,
        {"TableName": "orders", "Key": {"pk": {"S": "42"}}},
        {"orders": MASKED_SCOPE},
    )
    call = conn._client.get_calls[0]
    assert "ssn" not in call["ProjectionExpression"]
    assert set(call["ExpressionAttributeNames"].values()) == {"pk", "name", "total"}


def test_caller_projection_is_intersected_with_the_mask():
    conn = _conn()
    _run(
        conn,
        {
            "TableName": "orders",
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "42"}},
            "ProjectionExpression": "pk, ssn, total",
        },
        {"orders": MASKED_SCOPE},
    )
    call = conn._client.query_calls[0]
    projected = {
        call["ExpressionAttributeNames"][a.strip()]
        for a in call["ProjectionExpression"].split(",")
    }
    # The denied "ssn" is dropped; the caller's surviving attributes remain.
    assert projected == {"pk", "total"}


def test_caller_projection_of_only_masked_attributes_is_refused():
    conn = _conn()
    with pytest.raises(AccessDenied, match="projection"):
        _run(
            conn,
            {
                "TableName": "orders",
                "KeyConditionExpression": "pk = :p",
                "ExpressionAttributeValues": {":p": {"S": "42"}},
                "ProjectionExpression": "ssn",
            },
            {"orders": MASKED_SCOPE},
        )


# ── Read-only guard / shapes ────────────────────────────────────────────


def test_write_method_payload_is_refused():
    conn = _conn()
    with pytest.raises(ReadOnlyViolationError):
        _run(
            conn,
            {"method": "PutItem", "TableName": "orders", "Item": {}},
            {"orders": EQUALS_SCOPE},
        )


def test_destructive_partiql_is_refused():
    conn = _conn()
    with pytest.raises(ReadOnlyViolationError):
        _run(conn, 'DELETE FROM "customers" WHERE id = 1', {"orders": EQUALS_SCOPE})


def test_unclassifiable_payload_shape_is_refused():
    conn = _conn()
    with pytest.raises(ValueError):
        _run(conn, 42, {"orders": EQUALS_SCOPE})


def test_missing_table_name_is_refused():
    conn = _conn()
    with pytest.raises(ValueError, match="table"):
        _run(conn, {"KeyConditionExpression": "pk = :p"}, {"orders": EQUALS_SCOPE})


def test_key_schema_is_described_once_and_cached():
    conn = _conn()
    q = {
        "TableName": "orders",
        "KeyConditionExpression": "pk = :p",
        "ExpressionAttributeValues": {":p": {"S": "42"}},
    }
    _run(conn, q, {"orders": EQUALS_SCOPE})
    _run(conn, q, {"orders": EQUALS_SCOPE})
    assert conn._client.describe_calls == ["orders"]
