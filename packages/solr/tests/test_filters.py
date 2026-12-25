"""Structured filter dict -> Solr fq strings."""

from __future__ import annotations

import pytest

from datalic_solr.filters import compile_filter
from datalic_solr.read_guard import check_local_params


def test_scalars_ranges_lists():
    assert compile_filter({"brand": "Lumen Co", "price": {"$gte": 10, "$lt": 200},
                           "in_stock": True, "tags": ["down", "winter"]}) == [
        'brand:"Lumen Co"', "(price:[10 TO *]) AND (price:[* TO 200})", "in_stock:true",
        'tags:("down" OR "winter")']


def test_negations_exists_or():
    assert compile_filter({"brand": {"$ne": "x"}}) == ['(*:* -brand:"x")']
    assert compile_filter({"rating": {"$exists": False}}) == ["(*:* -rating:[* TO *])"]
    assert compile_filter({"$or": [{"a": 1}, {"b": 2}]}) == ["(((a:1)) OR ((b:2)))"]
    assert compile_filter({"$not": {"a": 1}}) == ["(*:* -((a:1)))"]


def test_values_cannot_open_local_params():
    fq = compile_filter({"name": "{!xmlparser}<a/>"})
    assert fq == ['name:"{!xmlparser}<a/>"']
    # The guard still sees the text, and refuses it: the scan is deliberately
    # conservative and does not try to understand quoting.
    with pytest.raises(Exception):
        check_local_params(fq)


@pytest.mark.parametrize("bad", [{"a": {"$regex": "x"}}, {"$xor": []}, {"a b": 1},
                                 {"a": {"$in": []}}, "a:1"])
def test_bad_shapes_raise(bad):
    with pytest.raises(ValueError):
        compile_filter(bad)
