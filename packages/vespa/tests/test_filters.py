"""Structured filter dict -> YQL boolean expression."""

from __future__ import annotations

import pytest

from datalic_vespa.filters import compile_filter


def test_scalars_and_ranges():
    assert compile_filter({"brand": "Lumen Co", "price": {"$gte": 10, "$lt": 200},
                           "in_stock": True}) == (
        'brand contains "Lumen Co" and price >= 10 and price < 200 and in_stock = true')


def test_lists_not_or():
    assert compile_filter({"tags": ["down", "winter"]}) == (
        '(tags contains "down" or tags contains "winter")')
    assert compile_filter({"$or": [{"a": 1}, {"$not": {"b": "x"}}]}) == (
        '((a = 1) or (!(b contains "x")))')
    assert compile_filter({"c": {"$nin": [1, 2]}}) == "!(c = 1 or c = 2)"


def test_quotes_are_escaped():
    assert compile_filter({"name": 'say "hi"'}) == 'name contains "say \\"hi\\""'


@pytest.mark.parametrize("bad", [{"a": {"$exists": True}}, {"a": {"$gt": "x"}},
                                 {"$xor": []}, {"a b": 1}, "a = 1"])
def test_bad_shapes_raise(bad):
    with pytest.raises(ValueError):
        compile_filter(bad)
