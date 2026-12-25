"""Bypass corpus for the Aerospike read guard: writes, UDFs, info and admin calls are refused."""
from __future__ import annotations

import json

import pytest

from datalic_aerospike.read_guard import AerospikeWriteRefused, validate_read

READS = [
    ({"set": "carts", "key": "cust-0001"}, "get"),
    ({"set": "carts", "key": 42}, "get"),
    ({"set": "carts", "keys": ["a", 2]}, "batch_get"),
    ({"set": "carts", "where": {"bin": "store", "equals": "denver"}}, "query"),
    ({"set": "carts", "where": {"bin": "items", "between": [1, 3]}}, "query"),
    ({"set": "carts"}, "scan"),
    ({"namespace": "retail", "set": "carts", "bins": ["status", "total"], "limit": 10}, "scan"),
    ({"op": "scan", "set": "carts", "limit": 1}, "scan"),
    ('{"set": "carts", "key": "x"}', "get"),
]


@pytest.mark.parametrize("req,op", READS)
def test_reads_pass(req, op) -> None:
    assert validate_read(req, default_namespace="test").op == op


REFUSED = [
    "",
    "AQL: SELECT * FROM test.carts",
    "[]",
    {"set": "carts", "key": "k", "put": {"status": "x"}},
    {"set": "carts", "remove": "k"},
    {"set": "carts", "key": "k", "operations": [{"op": "write"}]},
    {"set": "carts", "operate": [{"op": 1}]},
    {"set": "carts", "apply": {"module": "m", "function": "f"}},
    {"set": "carts", "udf": "m.f"},
    {"set": "carts", "where": {"bin": "store", "equals": "x"}, "execute_background": True},
    {"set": "carts", "query_apply": ["m", "f"]},
    {"set": "carts", "truncate": True},
    {"set": "carts", "info": "truncate-namespace:namespace=test"},
    {"set": "carts", "info_all": "sindex-delete:ns=test;indexname=i"},
    {"set": "carts", "create_user": "u"},
    {"set": "carts", "grant_roles": ["read-write"]},
    {"set": "carts", "index_create": "x"},
    {"set": "carts", "expressions": "base64program"},
    {"set": "carts", "policy": {"exists": "replace"}},
    {"set": "carts", "ttl": -1},
    {"set": "carts", "touch": True},
    {"set": "carts", "increment": {"bin": "n", "by": 1}},
    {"op": "put", "set": "carts", "key": "k"},
    {"op": "remove", "set": "carts", "key": "k"},
    {"op": "scan", "set": "carts", "key": "k"},
    {"set": "carts", "key": True},
    {"set": "carts", "key": 1.5},
    {"set": "carts", "key": {"$ne": 1}},
    {"set": "carts", "key": ""},
    {"set": "carts", "keys": []},
    {"set": "carts", "keys": "abc"},
    {"set": "carts", "key": "a", "keys": ["b"]},
    {"set": "carts", "where": {"bin": "x"}},
    {"set": "carts", "where": {"bin": "x", "equals": 1, "between": [1, 2]}},
    {"set": "carts", "where": {"bin": "x", "between": [3, 1]}},
    {"set": "carts", "where": {"bin": "x", "between": ["a", "b"]}},
    {"set": "carts", "where": {"bin": "x", "contains": 1}},
    {"set": "carts", "where": {"bin": "a_bin_name_that_is_too_long", "equals": 1}},
    {"set": "carts", "where": "store = 'x'"},
    {"set": "carts", "bins": "status"},
    {"set": "carts", "bins": ["bad bin!"]},
    {"set": "carts", "limit": 0},
    {"set": "carts", "limit": False},
    {"set": "carts; truncate"},
    {"namespace": "", "set": "carts"},
    {"key": "k"},
    {"set": "carts", "deep": {"a": {"b": {"c": {"d": {"e": {}}}}}}},
    {"set": "carts", "where": {"bin": "x", "equals": 1, "Remove": True}},
    json.dumps({"set": "carts", "batch_write": []}),
]


@pytest.mark.parametrize("req", REFUSED)
def test_writes_and_malformed_requests_are_refused(req) -> None:
    with pytest.raises(AerospikeWriteRefused):
        validate_read(req, default_namespace="test")


def test_namespace_required_without_default() -> None:
    with pytest.raises(AerospikeWriteRefused, match="namespace"):
        validate_read({"set": "carts"})


def test_write_word_message() -> None:
    with pytest.raises(AerospikeWriteRefused, match="write, UDF, info or admin"):
        validate_read({"set": "carts", "bins": ["a"], "limit": 1, "extra": [{"udf_put": "x"}]}, default_namespace="t")
