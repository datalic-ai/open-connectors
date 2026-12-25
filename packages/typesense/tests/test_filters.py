"""Structured filter dict -> Typesense filter_by."""

from __future__ import annotations

import pytest

from datalic_typesense.filters import compile_filter


def test_equality_range_and_bool():
    assert compile_filter({"brand": "Lumen Co", "price": {"$gte": 10, "$lt": 200},
                           "in_stock": True}) == (
        "brand:=`Lumen Co` && price:>=10 && price:<200 && in_stock:=true"
    )


def test_in_nin_or():
    assert compile_filter({"$or": [{"tags": ["down", "winter"]},
                                   {"category": {"$nin": ["tents"]}}]}) == (
        "((tags:=[`down`, `winter`]) || (category:!=[`tents`]))"
    )


def test_none():
    assert compile_filter(None) is None


@pytest.mark.parametrize("bad", [
    {"a": {"$exists": True}}, {"$not": {"a": 1}}, {"a": {"$regex": "x"}},
    {"a b": 1}, {"a": "x`y"}, {"a": {"$in": []}}, "price:>1",
])
def test_inexpressible_or_bad_shapes_raise(bad):
    with pytest.raises(ValueError):
        compile_filter(bad)
