"""The JSON filter shape compiles to v4 Filter objects; anything outside
the shape refuses loudly (a dropped filter clause would widen the result
set — and on the policy path, widen access)."""

import pytest

from weaviate.classes.query import Filter

from datalic_weaviate.filters import compile_filter


def test_none_compiles_to_none():
    assert compile_filter(None) is None


@pytest.mark.parametrize("doc,expected", [
    ({"path": "lang", "op": "eq", "value": "en"},
     Filter.by_property("lang").equal("en")),
    ({"path": "lang", "op": "ne", "value": "en"},
     Filter.by_property("lang").not_equal("en")),
    ({"path": "views", "op": "gt", "value": 10},
     Filter.by_property("views").greater_than(10)),
    ({"path": "views", "op": "gte", "value": 10},
     Filter.by_property("views").greater_or_equal(10)),
    ({"path": "views", "op": "lt", "value": 10},
     Filter.by_property("views").less_than(10)),
    ({"path": "views", "op": "lte", "value": 10},
     Filter.by_property("views").less_or_equal(10)),
    ({"path": "title", "op": "like", "value": "*vector*"},
     Filter.by_property("title").like("*vector*")),
    ({"path": "lang", "op": "contains_any", "value": ["en", "vi"]},
     Filter.by_property("lang").contains_any(["en", "vi"])),
    ({"path": "tags", "op": "contains_all", "value": ["a", "b"]},
     Filter.by_property("tags").contains_all(["a", "b"])),
    ({"path": "title", "op": "is_null", "value": True},
     Filter.by_property("title").is_none(True)),
])
def test_leaf_ops_compile(doc, expected):
    assert compile_filter(doc) == expected


def test_id_path_compiles_to_by_id():
    compiled = compile_filter({"path": "_id", "op": "eq",
                               "value": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"})
    assert compiled == Filter.by_id().equal("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")


def test_id_path_rejects_range_ops():
    with pytest.raises(ValueError, match="_id"):
        compile_filter({"path": "_id", "op": "gt", "value": "x"})


def test_all_composite_compiles_to_all_of():
    compiled = compile_filter({"all": [
        {"path": "lang", "op": "eq", "value": "en"},
        {"path": "views", "op": "gte", "value": 100},
    ]})
    assert type(compiled).__name__ == "_FilterAnd"
    assert compiled.filters == [
        Filter.by_property("lang").equal("en"),
        Filter.by_property("views").greater_or_equal(100),
    ]


def test_any_composite_compiles_to_any_of_and_nests():
    compiled = compile_filter({"any": [
        {"path": "lang", "op": "eq", "value": "en"},
        {"all": [
            {"path": "lang", "op": "eq", "value": "vi"},
            {"path": "views", "op": "gt", "value": 50},
        ]},
    ]})
    assert type(compiled).__name__ == "_FilterOr"
    assert compiled.filters[0] == Filter.by_property("lang").equal("en")
    assert type(compiled.filters[1]).__name__ == "_FilterAnd"


@pytest.mark.parametrize("doc,message", [
    ("lang = 'en'", "must be a dict"),
    ({"path": "lang", "op": "regex", "value": "x"}, "unknown filter op"),
    ({"path": "lang", "op": "eq"}, "missing"),
    ({"path": "", "op": "eq", "value": 1}, "path"),
    ({"path": "lang", "op": "eq", "value": 1, "boost": 2}, "unknown filter leaf keys"),
    ({"all": []}, "non-empty list"),
    ({"any": "not-a-list"}, "non-empty list"),
    ({"must": [{"path": "a", "op": "eq", "value": 1}]}, "unrecognized filter shape"),
    ({"path": "title", "op": "is_null", "value": "yes"}, "boolean"),
    ({"path": "lang", "op": "contains_any", "value": "en"}, "non-empty list"),
])
def test_inexpressible_shapes_refuse(doc, message):
    with pytest.raises(ValueError, match=message):
        compile_filter(doc)
