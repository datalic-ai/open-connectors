"""Vespa grouping trees flatten into rows instead of vanishing."""

from __future__ import annotations

from datalic_vespa.grouping import columns_of, grouping_rows, hit_children


def _root(children):
    return {"id": "toplevel", "fields": {"totalCount": 24}, "children": children}


def test_single_level_groups():
    rows = grouping_rows(_root([{"id": "group:root:0", "children": [
        {"id": "grouplist:category", "label": "category", "children": [
            {"id": "group:string:tents", "value": "tents",
             "fields": {"count()": 3, "sum(price)": 997.0}},
            {"id": "group:string:packs", "value": "packs", "fields": {"count()": 3}}]}]}]))
    assert rows == [{"category": "tents", "count": 3, "sum(price)": 997.0},
                    {"category": "packs", "count": 3}]


def test_nested_groups_carry_ancestor_keys():
    rows = grouping_rows(_root([{"id": "group:root:0", "children": [
        {"id": "grouplist:category", "label": "category", "children": [
            {"id": "group:string:tents", "value": "tents", "fields": {"count()": 3},
             "children": [{"id": "grouplist:brand", "label": "brand", "children": [
                 {"id": "group:string:Ridgeline", "value": "Ridgeline",
                  "fields": {"count()": 2}}]}]}]}]}]))
    assert rows == [{"category": "tents", "category.count": 3, "brand": "Ridgeline", "count": 2}]


def test_root_outputs_and_group_count():
    rows = grouping_rows(_root([{"id": "group:root:0", "fields": {"count()": 24, "avg(price)": 190.0},
                                 "children": [{"id": "grouplist:brand", "label": "brand",
                                               "fields": {"count()": 6}, "children": [
                                                   {"id": "group:string:A", "value": "A",
                                                    "fields": {"count()": 5}}]}]}]))
    assert rows == [{"count": 24, "avg(price)": 190.0},
                    {"brand.count": 6, "brand": "A", "count": 5}]
    assert columns_of(rows) == ["count", "avg(price)", "brand.count", "brand"]


def test_hits_exclude_grouping():
    root = _root([{"id": "id:a:b::1"}, {"id": "group:root:0"}])
    assert hit_children(root) == [{"id": "id:a:b::1"}]
    assert grouping_rows(None) == []
