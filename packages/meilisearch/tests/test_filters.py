"""Structured filter dict -> Meilisearch filter expression."""

from __future__ import annotations

import pytest

from datalic_meilisearch.filters import compile_filter


def test_equality_and_range():
    assert compile_filter({"brand": "Ridgeline", "price": {"$lt": 200}}) == (
        'brand = "Ridgeline" AND price < 200'
    )


def test_in_list_and_bool():
    assert compile_filter({"tags": ["down", "winter"], "in_stock": True}) == (
        'tags IN ["down", "winter"] AND in_stock = true'
    )


def test_or_not_exists():
    out = compile_filter({"$or": [{"brand": "A"}, {"$not": {"rating": {"$gte": 4}}}],
                          "category": {"$exists": True}})
    assert out == '((brand = "A") OR (NOT (rating >= 4))) AND category EXISTS'


def test_quotes_are_escaped():
    assert compile_filter({"name": 'say "hi"'}) == 'name = "say \\"hi\\""'


def test_empty_and_none():
    assert compile_filter(None) is None
    assert compile_filter({}) is None


@pytest.mark.parametrize("bad", [
    {"price": {"$regex": "x"}}, {"$xor": []}, {"bad field": 1}, {"a": {"$in": []}},
    {"a": object()}, "price > 1",
])
def test_unknown_or_bad_shapes_raise(bad):
    with pytest.raises(ValueError):
        compile_filter(bad)
