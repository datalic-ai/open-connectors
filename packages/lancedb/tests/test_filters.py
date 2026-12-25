"""Structured filter dict -> LanceDB where predicate (and the guard accepts it)."""

from __future__ import annotations

import pytest

from datalic_lancedb.filters import compile_filter
from datalic_lancedb.read_guard import check_where


def test_compiles_and_passes_the_guard():
    out = compile_filter({"brand": "O'Neil", "price": {"$gte": 10, "$lt": 200},
                          "in_stock": True, "category": ["tents", "packs"],
                          "rating": {"$exists": True}})
    assert out == ("brand = 'O''Neil' AND price >= 10 AND price < 200 AND in_stock = TRUE "
                   "AND category IN ('tents', 'packs') AND rating IS NOT NULL")
    check_where(out)


def test_or_not_nin():
    out = compile_filter({"$or": [{"a": 1}, {"$not": {"b": {"$nin": ["x"]}}}]})
    assert out == "((a = 1) OR (NOT (b NOT IN ('x'))))"
    check_where(out)


@pytest.mark.parametrize("bad", [{"a": {"$regex": "x"}}, {"$xor": []}, {"a b": 1},
                                 {"a": {"$in": []}}, {"a": object()}, "a = 1"])
def test_bad_shapes_raise(bad):
    with pytest.raises(ValueError):
        compile_filter(bad)
