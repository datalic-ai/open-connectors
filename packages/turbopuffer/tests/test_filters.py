"""Structured filter dict -> turbopuffer filter tree (accepted by the guard)."""

from __future__ import annotations

import pytest

from datalic_turbopuffer.filters import compile_filter
from datalic_turbopuffer.read_guard import check_filters


def test_single_and_combined():
    assert compile_filter({"brand": "A"}) == ["brand", "Eq", "A"]
    out = compile_filter({"price": {"$gte": 10, "$lt": 200}, "in_stock": True,
                          "tags": ["down", "winter"], "rating": {"$exists": True}})
    assert out == ["And", [["price", "Gte", 10], ["price", "Lt", 200], ["in_stock", "Eq", True],
                           ["tags", "In", ["down", "winter"]], ["rating", "NotEq", None]]]
    check_filters(out)


def test_or_not():
    out = compile_filter({"$or": [{"a": 1}, {"$not": {"b": {"$nin": ["x"]}}}]})
    assert out == ["Or", [["a", "Eq", 1], ["Not", ["b", "NotIn", ["x"]]]]]
    check_filters(out)
    assert compile_filter(None) is None


@pytest.mark.parametrize("bad", [{"a": {"$regex": "x"}}, {"$xor": []}, {"a": {"$in": []}},
                                 {"a": object()}, ["a", "Eq", 1]])
def test_bad_shapes_raise(bad):
    with pytest.raises(ValueError):
        compile_filter(bad)
