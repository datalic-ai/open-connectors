"""Bypass corpus for the Bigtable read guard: every write/admin shape is refused, reads pass."""
from __future__ import annotations

import json

import pytest

from datalic_bigtable.read_guard import BigtableWriteRefused, validate_read

READS = [
    ({"table": "carts", "row_key": "cust#0001"}, "get"),
    ({"table": "carts", "row_keys": ["cust#0001", "cust#0002"]}, "multi_get"),
    ({"table": "carts", "prefix": "cust#00"}, "prefix"),
    ({"table": "carts", "start": "a", "end": "b"}, "range"),
    ({"table": "carts", "start": "a"}, "range"),
    ({"table": "carts", "end": "m"}, "range"),
    ({"table": "carts", "limit": 5}, "scan"),
    ({"table": "carts", "prefix": "x", "columns": ["cart", "cart:total"], "limit": 10}, "prefix"),
    ({"op": "get", "table": "carts", "row_key": "k"}, "get"),
    ('{"table": "carts", "row_key": "k"}', "get"),
]


@pytest.mark.parametrize("req,op", READS)
def test_reads_pass(req, op) -> None:
    assert validate_read(req).op == op


REFUSED = [
    "",
    "not json",
    "[]",
    '[{"table": "carts", "row_key": "k"}]',
    json.dumps({"table": "carts", "row_key": "k", "mutations": [{"set_cell": {}}]}),
    {"table": "carts", "set_cell": {"family": "f", "value": "x"}},
    {"table": "carts", "row_key": "k", "delete": True},
    {"table": "carts", "delete_from_row": True},
    {"table": "carts", "drop_row_range": {"prefix": ""}},
    {"table": "carts", "check_and_mutate": {}},
    {"table": "carts", "read_modify_write": {}},
    {"table": "carts", "increment": 1},
    {"table": "carts", "append": "x"},
    {"table": "carts", "truncate": True},
    {"op": "mutate", "table": "carts", "row_key": "k"},
    {"op": "delete", "table": "carts", "row_key": "k"},
    {"op": "DROP", "table": "carts"},
    {"op": "scan", "table": "carts", "row_key": "k"},
    {"table": "carts", "create_table": "x"},
    {"table": "carts", "set_iam_policy": {}},
    {"table": "carts", "backup": "b1"},
    {"table": "carts", "sql": "DELETE FROM carts"},
    {"table": "carts", "row_key": {"$ne": ""}},
    {"table": "carts", "row_key": ["a"]},
    {"table": "carts", "row_key": ""},
    {"table": "carts", "row_key": "a\x00b"},
    {"table": "carts", "row_keys": []},
    {"table": "carts", "row_keys": "abc"},
    {"table": "carts", "row_keys": [1, 2]},
    {"table": "carts", "prefix": "a", "row_key": "b"},
    {"table": "carts", "prefix": "a", "start": "b"},
    {"table": "carts", "start": "z", "end": "a"},
    {"table": "carts", "limit": 0},
    {"table": "carts", "limit": True},
    {"table": "carts", "limit": 10**9},
    {"table": "carts", "columns": "cart"},
    {"table": "carts", "columns": ["bad family!:q"]},
    {"table": "carts; drop", "row_key": "k"},
    {"table": "../admin", "row_key": "k"},
    {"table": "", "row_key": "k"},
    {"row_key": "k"},
    {"table": "carts", "filter": {"value_regex": ".*"}},
    {"table": "carts", "nested": {"a": {"b": {"c": {"d": {"e": 1}}}}}},
    {"table": "carts", "meta": {"Delete": 1}},
    {"table": "carts", "row_key": "k", "x": [{"MUTATE_ROWS": 1}]},
    {1: "carts"},
]


@pytest.mark.parametrize("req", REFUSED)
def test_writes_and_malformed_requests_are_refused(req) -> None:
    with pytest.raises(BigtableWriteRefused):
        validate_read(req)


def test_write_word_nested_anywhere_names_the_reason() -> None:
    with pytest.raises(BigtableWriteRefused, match="write or admin"):
        validate_read({"table": "t", "columns": ["f"], "limit": 1, "op": "scan", "extra": [{"check_and_mutate_row": {}}]})


def test_refusal_is_a_value_error() -> None:
    assert issubclass(BigtableWriteRefused, ValueError)
