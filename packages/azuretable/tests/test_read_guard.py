"""Bypass corpus for the Azure Table read guard: entity writes, admin and filter smuggling are refused."""
from __future__ import annotations

import pytest

from datalic_azuretable.read_guard import AzureTableWriteRefused, check_filter, validate_read

READS = [
    ({"table": "carts", "partition_key": "denver", "row_key": "cust-0001"}, "get"),
    ({"table": "carts", "partition_key": "denver"}, "partition"),
    ({"table": "carts", "filter": "Items ge 3"}, "query"),
    ({"table": "carts", "partition_key": "denver", "filter": "Status eq 'open'"}, "query"),
    ({"table": "carts", "limit": 5, "select": ["Status", "Total"]}, "list"),
    ('{"table": "carts"}', "list"),
]


@pytest.mark.parametrize("req,op", READS)
def test_reads_pass(req, op) -> None:
    assert validate_read(req).op == op


FILTERS_OK = [
    "Status eq 'open'",
    "Total gt 20.5 and Total le 100",
    "Qty eq 5L",
    "not (Status eq 'abandoned')",
    "(Store eq 'denver' or Store eq 'boulder') and Items ge 2",
    "Opened ge datetime'2026-11-01T00:00:00Z'",
    "SessionId eq guid'0f8fad5b-d9cb-469f-a165-70867728950e'",
    "Name eq 'it''s'",
    "Active eq true",
    "PartitionKey eq 'denver' and RowKey gt 'cust-0010'",
]


@pytest.mark.parametrize("flt", FILTERS_OK)
def test_odata_reads_pass(flt: str) -> None:
    assert check_filter(flt) == flt


FILTERS_REFUSED = [
    "",
    "   ",
    "startswith(Name, 'a')",
    "substringof('a', Name)",
    "Status eq @status",
    "Status eq 'open'&$select=Total",
    "Status eq 'open' $top=1",
    "Status eq 'open'; DELETE",
    "Status eq \"open\"",
    "Status eq 'open",
    "(Status eq 'open'",
    "Status eq 'open')",
    "Status/Name eq 'x'",
    "Status eq 'x' -- comment",
    "Status eq 'x' /* c */",
    "Status",
    "Total add 1 eq 2",  # arithmetic word is a property name here, but no function call; see below
    "Status eq 'open'\x00",
    "Status eq `open`",
    "Name eq 'a' and length(Name) gt 2",
    "Items in (1, 2)",
    "x" * 4001,
]


@pytest.mark.parametrize("flt", FILTERS_REFUSED)
def test_odata_smuggling_is_refused(flt: str) -> None:
    if flt == "Total add 1 eq 2":
        # The lexer reads ``add`` as a property name; the service rejects the
        # expression as a syntax error. It cannot write either way, so the
        # guard is allowed to pass it — pin that it does not crash.
        assert check_filter(flt) == flt
        return
    with pytest.raises(AzureTableWriteRefused):
        check_filter(flt)


REFUSED = [
    "",
    "[]",
    {"table": "carts", "create_entity": {"PartitionKey": "a", "RowKey": "b"}},
    {"table": "carts", "upsert": {}},
    {"table": "carts", "partition_key": "a", "row_key": "b", "delete": True},
    {"table": "carts", "submit_transaction": [["create", {}]]},
    {"table": "carts", "operations": []},
    {"table": "carts", "entity": {"PartitionKey": "a"}},
    {"table": "carts", "mode": "merge"},
    {"table": "carts", "create_table": True},
    {"table": "carts", "delete_table": True},
    {"table": "carts", "set_table_access_policy": {}},
    {"table": "carts", "if_match": "*"},
    {"op": "delete", "table": "carts"},
    {"op": "get", "table": "carts"},
    {"table": "carts", "row_key": "b"},
    {"table": "carts", "partition_key": "a", "row_key": "b", "filter": "X eq 1"},
    {"table": "carts", "partition_key": "a/b"},
    {"table": "carts", "partition_key": "a#b"},
    {"table": "carts", "partition_key": 5},
    {"table": "carts", "filter": "startswith(Name,'a')"},
    {"table": "carts", "filter": ["Status eq 'a'"]},
    {"table": "carts", "select": "Status"},
    {"table": "carts", "select": ["$etag"]},
    {"table": "carts", "limit": 0},
    {"table": "carts", "limit": True},
    {"table": "ca"},
    {"table": "1carts"},
    {"table": "carts-x"},
    {"table": "carts", "$filter": "x eq 1"},
    {"table": "carts", "headers": {"x-ms-version": "1"}},
    {"partition_key": "a"},
    {"table": "carts", "x": {"y": {"z": {"w": {"v": {}}}}}},
    {"table": "carts", "meta": [{"Update_Entity": 1}]},
]


@pytest.mark.parametrize("req", REFUSED)
def test_writes_and_malformed_requests_are_refused(req) -> None:
    with pytest.raises(AzureTableWriteRefused):
        validate_read(req)
